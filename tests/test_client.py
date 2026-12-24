"""Offline tests of the client against a session that acts like the measured services."""

import asyncio
import json
import sys
import time
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from trip import (
    AsyncTripClient,
    Hotel,
    Locale,
    Stay,
    TripBlockedError,
    TripError,
    TripRejectedError,
    contact,
    find_destination,
    hotels,
    params,
)

SEARCH = "/restapi/soa2/18416/getTripGlobalHotelSearch"
LIST = "/restapi/soa2/34951/fetchMetaList"
DETAIL = "/hotels/detail/"
REFUSED = "<!DOCTYPE HTML> <html> <head> <title>404, Page not found!</title>"
HEAD = {"platform": "PC", "group": "trip", "locale": "en-US", "currency": "USD"}


class FakeResponse:
    def __init__(self, status: int = 200, text: str = "") -> None:
        self.status_code, self.text = status, text

    def json(self) -> dict:
        return json.loads(self.text)


def flight_html(payload: dict) -> str:
    """A Next.js flight stream, split over two chunks like the real page."""
    text = json.dumps({"props": {"pageProps": payload}}, ensure_ascii=False)
    half = len(text) // 2
    chunks = "".join(
        f"<script>self.__next_f.push([1,{json.dumps(part)}])</script>" for part in (text[:half], text[half:])
    )
    return f"<html><body>{chunks}</body></html>"


class FakeSession:
    """Behaves like the measured services: required head fields, a page-size cap, blocks."""

    def __init__(self, hotels: dict[int, str], *, page_cap: int = 25, block_at: tuple[int, ...] = ()) -> None:
        self.hotels = hotels
        self.page_cap = page_cap
        self.block_at = set(block_at)  # call numbers answered with a block
        self.status_for: dict[str, int] = {}  # url suffix -> status for every call to it
        self.status_for_host: dict[str, int] = {}  # url part -> status for every call to it
        self.urls: list[str] = []
        self.calls = 0
        self.page_sizes: list[int] = []
        self.heads: list[dict] = []
        self.impersonates: list[object] = []
        self.proxies: list[object] = []

    async def request(self, method: str, url: str, **kwargs: object) -> FakeResponse:
        self.calls += 1
        self.impersonates.append(kwargs.get("impersonate"))
        self.proxies.append(kwargs.get("proxy"))
        url = str(url)
        self.urls.append(url)
        for part, status in self.status_for_host.items():
            if part in url:
                return FakeResponse(status, "whaleguard blockId: host-1" if status == 432 else REFUSED)
        for suffix, status in self.status_for.items():
            if url.endswith(suffix):
                return FakeResponse(status, "upstream trouble" if status >= 500 else REFUSED)
        if self.calls in self.block_at:
            return FakeResponse(432, "whaleguard blockId: 7f3e-1b2c")
        body = kwargs.get("json")
        head = body["head"] if isinstance(body, dict) else None  # type: ignore[index]
        if head is not None:
            self.heads.append(head)
            if head.get("platform") != "PC" or head.get("group") != "trip":
                return FakeResponse(400, REFUSED)
        if url.endswith(SEARCH):
            term = str(body["keyword"]).casefold()  # type: ignore[index]
            suggestions = [{"type": "City", "id": 1, "name": "USA-Nowhere", "countryId": 1},
                           {"type": "City", "id": 274, "name": "South Korea-Seoul", "countryId": 42}]
            if "palace" in term:
                suggestions = [{"type": "Hotel", "id": 9, "name": "Seoul Palace Hotel"}]
            return FakeResponse(200, json.dumps({"responseList": suggestions}))
        if url.endswith(LIST):
            index, size = body["paging"]["pageIndex"], body["paging"]["pageSize"]  # type: ignore[index]
            self.page_sizes.append(size)
            if size > self.page_cap:
                return FakeResponse(400, REFUSED)
            ids = sorted(self.hotels)
            start = (index - 1) * size
            # Without a locale in the head the service answers in Chinese (measured).
            items = [
                {"hotelInfo": {"summary": {"hotelId": str(i)},
                               "nameInfo": {"name": self.hotels[i] if head.get("locale") else f"酒店{i}"}}}
                for i in ids[start:start + size]
            ]
            extra = {"hotelTotalCount": len(ids), "isLastPage": start + size >= len(ids)}
            return FakeResponse(200, json.dumps({"data": {"hotelList": items, "hotelListAddtionInfo": extra}},
                                                ensure_ascii=False))
        if DETAIL in url:
            hotel_id = int(kwargs["params"]["hotelId"])  # type: ignore[index]
            if hotel_id not in self.hotels:
                return FakeResponse(200, "<html><body>gone</body></html>")
            info = {"tels": [{"show": "+82-2-710-0000", "hideRealTel": False}], "email": "stay@example.com"}
            return FakeResponse(200, flight_html({"hotelDetailResponse": {"hotelDescriptionInfo": info}}))
        return FakeResponse(404, REFUSED)


def make_client(session: FakeSession, **options: object) -> AsyncTripClient:
    options.setdefault("requests_per_hour", 1_000_000)  # the tests do not wait for an hour's budget
    return AsyncTripClient(session=session, concurrency=4, requests_per_minute=100000, **options)  # type: ignore[arg-type]


def run(coroutine: object) -> object:
    return asyncio.run(coroutine)  # type: ignore[arg-type]


class ClientTest(unittest.TestCase):
    def setUp(self):
        self.hotels = {1000 + i: f"Hotel {i}" for i in range(60)}
        self.session = FakeSession(self.hotels)
        self.client = make_client(self.session)
        self.seoul = run(self.client.find_destination("Seoul"))
        self.session.calls = 0  # what a test measures starts here

    def test_search_resolves_the_city_and_sends_only_the_required_head(self):
        self.assertEqual(
            (self.seoul.city_id, self.seoul.name, self.seoul.country_id), (274, "South Korea-Seoul", 42)
        )
        self.assertEqual(self.session.heads[0], HEAD)
        self.assertEqual(run(self.client.find_destination("sibiu")).city_id, 1)  # loosely matched

    def test_a_head_the_service_does_not_accept_is_rejected(self):
        self.client._head = {"platform": "PC"}
        with self.assertRaises(TripRejectedError) as caught:
            run(self.client.find_destination("Seoul"))
        self.assertEqual(caught.exception.status, 400)

    def test_learns_the_page_size_cap(self):
        size = run(self.client.max_page_size(self.seoul, Stay.ahead(14)))
        self.assertEqual(size, 25)
        self.assertEqual(self.session.page_sizes, [8, 16, 32, 24, 28, 26, 25])

    def test_a_different_cap_is_found_too(self):
        self.session.page_cap = 12
        self.assertEqual(run(self.client.max_page_size(self.seoul, Stay.ahead(14))), 12)

    def test_a_list_that_fits_one_page_is_not_probed_further(self):
        self.session.hotels = {7: "Only Inn"}
        self.assertEqual(run(self.client.max_page_size(self.seoul, Stay.ahead(14))), 8)
        self.assertEqual(self.session.page_sizes, [8])

    def test_names_follow_the_head_locale(self):
        async def names(head: dict[str, str]) -> list[str]:
            self.client._head = head
            pages = [hotel async for hotel in self.client.iter_hotels(self.seoul, Stay.ahead(14), max_pages=1)]
            return [hotel.name for hotel in pages]

        self.assertEqual(run(names(dict(HEAD)))[:2], ["Hotel 0", "Hotel 1"])
        self.assertEqual(run(names({"platform": "PC", "group": "trip"}))[:2], ["酒店1000", "酒店1001"])

    def test_reads_to_the_last_page(self):
        async def ids() -> list[int]:
            return [h.hotel_id async for h in self.client.iter_hotels(self.seoul, Stay.ahead(14))]

        self.assertEqual(run(ids()), sorted(self.hotels))

    def test_page_size_and_page_count_can_be_fixed(self):
        async def go() -> tuple[int, list[int], list[int]]:
            pages: list[int] = []
            found = [
                hotel async for hotel in self.client.iter_hotels(
                    self.seoul, Stay.ahead(14), max_pages=2, page_size=20, on_page=lambda page: pages.append(page.index)
                )
            ]
            return len(found), pages, self.session.page_sizes

        self.assertEqual(run(go()), (40, [1, 2], [20, 20]))

    def test_contact_comes_out_of_the_flight_stream(self):
        read = run(self.client.contact(Hotel(1000, "Hotel 0", 274)))
        self.assertEqual((read.phones, read.email), (("+82-2-710-0000",), "stay@example.com"))
        self.assertIsNone(run(self.client.contact(42)))  # a page without the hotel's data

    def test_block_keeps_its_id(self):
        self.session.block_at = {1}
        with self.assertRaises(TripBlockedError) as caught:
            run(self.client.find_destination("Seoul"))
        self.assertEqual((caught.exception.status, caught.exception.block_id), (432, "7f3e-1b2c"))
        self.assertIn("7f3e-1b2c", str(caught.exception))

    def test_other_failures_are_plain_errors(self):
        self.session.status_for = {LIST: 503}
        with self.assertRaises(TripError) as transient:
            run(self.client.list_page(self.seoul, Stay.ahead(14), 1, 5))
        self.assertNotIsInstance(transient.exception, TripRejectedError)
        self.session.status_for = {SEARCH: 404}
        with self.assertRaises(TripRejectedError) as rejected:
            run(self.client.find_destination("Seoul"))
        self.assertEqual(rejected.exception.status, 404)

    def test_rate_limit_holds_a_window(self):
        client = AsyncTripClient(session=self.session, concurrency=8, requests_per_minute=5, window_seconds=0.2,
                                 requests_per_hour=1_000_000)

        async def burst() -> list[None]:
            return list(await asyncio.gather(*(client.find_destination("Seoul") for _ in range(10))))

        started = time.monotonic()
        run(burst())
        self.assertGreaterEqual(time.monotonic() - started, 0.19)
        self.assertEqual(client.request_count, 10)

    def test_the_hour_budget_goes_at_an_even_pace(self):
        # Four at once, then two more over a fifth of a second: one every tenth of a second.
        client = AsyncTripClient(session=self.session, concurrency=8, requests_per_minute=4, window_seconds=0.01,
                                 requests_per_hour=6, hour_seconds=0.2)
        arrival: list[float] = []

        async def ten() -> None:
            async def one() -> None:
                await client.find_destination("Seoul")
                arrival.append(time.monotonic())

            await asyncio.gather(*(one() for _ in range(10)))

        started = time.monotonic()
        run(ten())
        at = sorted(t - started for t in arrival)
        self.assertLess(at[3], 0.09)  # the minute's four go at once
        self.assertGreaterEqual(at[4], 0.09)  # then one at a time
        self.assertGreaterEqual(at[9], 0.5)  # the tenth half a second after them
        self.assertEqual(client.requests_per_hour, 6)
        client.set_requests_per_hour(8)
        self.assertEqual(client.requests_per_hour, 8)
        with self.assertRaises(ValueError):
            client.set_requests_per_hour(4)  # nothing would be left to spread over the hour

    def test_a_task_held_by_a_budget_keeps_no_place_in_flight(self):
        client = AsyncTripClient(session=self.session, concurrency=1, requests_per_minute=2, window_seconds=0.01,
                                 requests_per_hour=3, hour_seconds=0.3)

        async def held_detail_then_list() -> None:
            await client.contact(1000)
            await client.contact(1001)  # the minute's two detail pages: straight through
            held = asyncio.ensure_future(client.contact(1002))  # the third: held for a third of a second
            await asyncio.sleep(0.05)  # it is waiting by now
            started = time.monotonic()
            await client.find_destination("Seoul")  # the other endpoint: must not wait behind it
            self.assertLess(time.monotonic() - started, 0.2)
            await held

        run(held_detail_then_list())
        self.assertEqual(client.request_count, 4)

    def test_each_request_goes_out_as_the_next_fingerprint(self):
        self.session.impersonates.clear()
        client = make_client(self.session, fingerprints=("chrome", "safari"))
        for _ in range(3):
            run(client.find_destination("Seoul"))
        self.assertEqual(self.session.impersonates, ["chrome", "safari", "chrome"])
        self.assertEqual(client.identity_count, 2)

    def test_proxies_are_rotated_too(self):
        self.session.proxies.clear()
        client = make_client(self.session, fingerprints=("chrome",), proxies=("http://a:1", "http://b:2"))
        for _ in range(3):
            run(client.find_destination("Seoul"))
        self.assertEqual(self.session.proxies, ["http://a:1", "http://b:2", "http://a:1"])
        self.assertEqual(client.identity_count, 2)  # one profile, two proxies

    def test_by_default_the_fingerprints_rotate(self):
        session = FakeSession(self.hotels)
        client = make_client(session)
        profiles = list(params.IMPERSONATE_PROFILES)
        for _ in range(len(profiles) + 1):
            run(client.find_destination("Seoul"))
        self.assertEqual(session.impersonates, profiles + profiles[:1])

    def test_detail_sites_are_taken_in_turn(self):
        self.session.urls.clear()
        client = make_client(self.session, fingerprints=("chrome",))
        for _ in range(3):
            run(client.contact(1000))
        detail_urls = [url for url in self.session.urls if DETAIL in url]
        self.assertEqual(detail_urls, [
            "https://www.trip.com/hotels/detail/", "https://hotels.ctrip.com/hotels/detail/",
            "https://www.trip.com/hotels/detail/",
        ])

    def test_a_refused_detail_site_hands_the_request_to_the_next(self):
        self.session.urls.clear()
        self.session.status_for_host = {"www.trip.com/hotels/detail": 432}
        client = make_client(self.session, fingerprints=("chrome",))
        found = run(client.contact(1000))
        self.assertEqual(found.email, "stay@example.com")  # type: ignore[union-attr]
        self.assertEqual([url for url in self.session.urls if DETAIL in url],
                         ["https://www.trip.com/hotels/detail/", "https://hotels.ctrip.com/hotels/detail/"])

    def test_when_every_detail_site_refuses_the_block_is_raised(self):
        self.session.status_for_host = {"trip.com/hotels/detail": 432}
        client = make_client(self.session, fingerprints=("chrome",))
        with self.assertRaises(TripBlockedError) as caught:
            run(client.contact(1000))
        self.assertEqual((caught.exception.status, caught.exception.block_id), (432, "host-1"))

    def test_the_budget_reaches_every_endpoint(self):
        self.assertEqual(self.client.requests_per_minute, 100000)
        self.client.set_requests_per_minute(150)
        self.client.set_requests_per_hour(300)
        self.assertEqual((self.client.requests_per_minute, self.client.requests_per_hour), (150, 300))


class SyncTest(unittest.TestCase):
    def test_sync_calls_share_the_asyncio_client(self):
        options = {"session": FakeSession({1000: "Hotel 0", 1001: "Hotel 1"}), "requests_per_minute": 100000,
                   "requests_per_hour": 1_000_000}
        seoul = find_destination("Seoul", **options)  # type: ignore[arg-type]
        listed = hotels(seoul, **options)  # type: ignore[arg-type]
        self.assertEqual(seoul.city_id, 274)
        self.assertEqual([hotel.name for hotel in listed], ["Hotel 0", "Hotel 1"])
        self.assertEqual(contact(listed[0], **options).email, "stay@example.com")  # type: ignore[arg-type, union-attr]


class HeadTest(unittest.TestCase):
    def test_every_locale_and_currency_value_goes_into_the_head(self):
        from trip.params import Currency, head

        self.assertEqual(head(Locale.KO_KR, Currency.KRW),
                         {"platform": "PC", "group": "trip", "locale": "ko-KR", "currency": "KRW"})


if __name__ == "__main__":
    unittest.main()
