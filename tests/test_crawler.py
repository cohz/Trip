"""Offline tests: ``python -m unittest discover -s tests``."""

import asyncio
import random
import sys
import unittest
from functools import partial
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from test_client import LIST, FakeSession, make_client, run

from trip import (
    Contact,
    CrawlConfig,
    CrawlerEvents,
    CrawlStopped,
    Destination,
    Hotel,
    HotelCrawler,
    HotelPage,
    HotelStore,
    Stay,
    StopReason,
    TripBlockedError,
    TripError,
    backoff_delay,
)
from trip.crawler import MAX_BACKOFF_S

CITY = 274
HIDDEN = 0.07  # share of a city that one list pass does not hand over
SHY_AGAIN = 0.4  # chance such a hotel does show up on a later pass


class FakeClient:
    """Behaves like the measured service: a list that hides a share of itself.

    Seoul came back 2,241 / 2,308 / 2,352 distinct hotels of 2,407 reported over
    three passes. Hiding 7% of a city on the first pass and each of those again
    with probability 0.6 on every later one gives 93% / 96% / 97.5%.
    """

    concurrency = 4
    identity_count = 1  # fingerprints and proxies the client rotates through; one here

    def __init__(self, hotels, fault=None, seed=1):
        self.hotels = hotels  # id -> name
        self.fault = fault or (lambda n: None)
        self.calls = 0
        self.passes = 0
        self.requests_per_minute = 300
        self.requests_per_hour = 1500
        self.rates = []  # the minute's budget after each time it was lowered
        self.hours = []  # the hour's, the same way
        self.empty = set()  # ids whose detail page carries no data
        self.bad = set()  # ids whose detail page always fails
        self._rng = random.Random(seed)
        ids = sorted(hotels)
        self._shy = set(self._rng.sample(ids, round(len(ids) * HIDDEN))) if ids else set()

    def set_requests_per_minute(self, rate):
        self.requests_per_minute = rate
        self.rates.append(rate)

    def set_requests_per_hour(self, rate):
        self.requests_per_hour = rate
        self.hours.append(rate)

    async def find_destination(self, keyword):
        self.calls += 1
        if error := self.fault(self.calls):
            raise error
        return Destination(CITY, f"Test-{keyword}")

    async def max_page_size(self, destination, stay, *, send=None):
        async def probe():  # one request, through the crawler's wrapper like every other
            self.calls += 1
            if error := self.fault(self.calls):
                raise error
            return 25

        return await (send or (lambda request: request()))(probe)

    async def iter_hotels(self, destination, stay, *, max_pages=None, page_size=None, send=None,
                          on_page=None):
        ids = sorted(self.hotels)
        pages = max(1, -(-len(ids) // page_size))
        if max_pages is not None:
            pages = min(pages, max_pages)
        self.passes += 1

        async def fetch(index):
            self.calls += 1
            if error := self.fault(self.calls):
                raise error
            start = (index - 1) * page_size
            shown = [
                i for i in ids[start:start + page_size]
                if i not in self._shy or (self.passes > 1 and self._rng.random() < SHY_AGAIN)
            ]
            hotels = tuple(Hotel(i, self.hotels[i], destination.city_id) for i in shown)
            return HotelPage(index, page_size, hotels, len(ids), index == pages)

        for index in range(1, pages + 1):
            page = await (send or (lambda request: request()))(partial(fetch, index))
            if on_page is not None:
                on_page(page)
            for hotel in page.hotels:
                yield hotel
            if page.is_last:
                return

    async def contact(self, hotel):
        self.calls += 1
        call = self.calls
        await asyncio.sleep(0)  # every request in flight is out before any of them is answered
        hotel_id = hotel.hotel_id if isinstance(hotel, Hotel) else hotel
        if hotel_id in self.bad:
            raise TripError("HTTP 500 for the detail page")
        if error := self.fault(call):
            raise error
        if hotel_id in self.empty:
            return None
        return Contact(("+82-2-000-0000",), f"h{hotel_id}@example.com")


def make_hotels(count=500, first=1000):
    return {first + i: f"Hotel {i}" for i in range(count)}


def config(**overrides):
    return CrawlConfig(**{"backoff_s": 0.001, "block_pause_s": 0.001, **overrides})


def crawl(client, store, city="Seoul", events=None, **overrides):
    return asyncio.run(HotelCrawler(client, store, config(**overrides), events).crawl(city))


def fetch_contacts(client, store, events=None, **overrides):
    limit = overrides.pop("limit", None)
    return asyncio.run(HotelCrawler(client, store, config(**overrides), events).fetch_contacts(limit=limit))


class Recorder(CrawlerEvents):
    """Keeps what the crawler reports."""

    def __init__(self):
        self.blocks = []  # (HTTP status, pause seconds, stopping)
        self.retries = []  # the error, once a retry
        self.hotels = []  # ids, once a pass
        self.contacts = []  # ids
        self.failures = []  # what failed, once each

    def on_block(self, error, pause_s, stopping):
        self.blocks.append((error.status, pause_s, stopping))

    def on_retry(self, error, wait_s):
        self.retries.append(error)

    def on_hotel(self, hotel):
        self.hotels.append(hotel.hotel_id)

    def on_contact(self, hotel, contact):
        self.contacts.append(hotel.hotel_id)

    def on_failure(self, what, error):
        self.failures.append(what)


class CrawlerTest(unittest.TestCase):
    def setUp(self):
        self.store = HotelStore(":memory:")
        self.addCleanup(self.store.close)
        self.hotels = make_hotels()

    def city(self):
        [stats] = self.store.stats()
        return stats

    def test_one_pass_leaves_a_gap_that_later_passes_close(self):
        client = FakeClient(self.hotels)
        report = crawl(client, self.store, passes=3)
        stats = self.city()
        self.assertEqual(report.reason, StopReason.COMPLETE)
        self.assertEqual((stats.passes, report.requests), (3, client.calls))
        self.assertEqual((stats.gap, report.gap), (len(self.hotels) - stats.hotels,) * 2)
        self.assertGreater(stats.hotels, 0.95 * len(self.hotels))  # about 97.5% after three passes

        single = HotelStore(":memory:")
        self.addCleanup(single.close)
        crawl(FakeClient(self.hotels), single, passes=1)
        self.assertLess(single.stats()[0].hotels, 0.95 * len(self.hotels))  # about 93% after one

    def test_finished_city_needs_no_requests(self):
        client = FakeClient(self.hotels)
        city = Destination(CITY, "Test-Seoul")
        crawl(client, self.store, city)
        client.calls = 0
        report = crawl(client, self.store, city)
        self.assertEqual((report.reason, report.requests, client.calls), (StopReason.COMPLETE, 0, 0))

    def test_rerunning_by_name_costs_one_lookup(self):
        client = FakeClient(self.hotels)
        crawl(client, self.store)
        client.calls = 0
        report = crawl(client, self.store)
        self.assertEqual((report.reason, report.requests), (StopReason.COMPLETE, 1))

    def test_resumes_after_request_limit(self):
        client = FakeClient(self.hotels)
        runs = 0
        while True:
            runs += 1
            report = crawl(client, self.store, max_requests=30)
            self.assertLessEqual(report.requests, 30)
            if report.reason is StopReason.COMPLETE:
                break
            self.assertEqual(report.reason, StopReason.REQUEST_LIMIT)
        self.assertGreater(runs, 1)
        self.assertEqual(self.city().passes, 3)
        self.assertEqual(crawl(client, self.store).requests, 1)  # from here on only the city lookup is left

    def test_recovers_from_scattered_errors_and_slows_down(self):
        rng = random.Random(2)

        def fault(n):
            roll = rng.random()
            if roll < 0.1:
                return TripBlockedError(432, "whaleguard blockId: test", "test")
            return TripError("timeout") if roll < 0.2 else None

        client = FakeClient(self.hotels, fault)
        report = crawl(client, self.store, retries=8)
        self.assertEqual(report.reason, StopReason.COMPLETE)
        self.assertGreater(self.city().hotels, 0.95 * len(self.hotels))
        self.assertLess(client.requests_per_minute, 300)  # every block halves the budget
        self.assertEqual(client.requests_per_minute, client.rates[-1])

    def test_stops_when_blocked_and_resumes(self):
        fault = lambda n: TripBlockedError(432, "whaleguard blockId: t", "t")
        client = FakeClient(self.hotels, fault)
        events = Recorder()
        report = crawl(client, self.store, events=events)
        self.assertEqual((report.reason, report.requests, client.calls), (StopReason.BLOCKED, 5, 5))
        self.assertEqual([stopping for _, _, stopping in events.blocks], [False] * 4 + [True])
        self.assertLess(events.blocks[0][1], events.blocks[1][1])  # every pause longer than the one before
        self.assertEqual(client.rates, [150])  # slowed down once a block, not once a refused request
        self.assertEqual(client.hours, [750])  # both budgets
        self.assertEqual(crawl(FakeClient(self.hotels), self.store).reason, StopReason.COMPLETE)

        crawl(FakeClient(self.hotels), self.store)
        client = FakeClient(self.hotels, fault)
        client.calls = 0
        events = Recorder()
        report = fetch_contacts(client, self.store, events=events)
        self.assertEqual(report.reason, StopReason.BLOCKED)
        self.assertEqual(len(events.blocks), 5)  # the four in flight count as one block, five times over
        self.assertEqual(report.requests, 4 * 5)
        self.assertEqual(self.city().contacts, 0)

    def test_the_rate_grows_back_while_no_block_returns(self):
        client = FakeClient(self.hotels, lambda n: TripBlockedError(432, "whaleguard", "t") if n == 2 else None)
        report = crawl(client, self.store, recover_after_s=0.0)
        self.assertEqual(report.reason, StopReason.COMPLETE)
        self.assertEqual(client.rates, [150, 188, 235, 294, 300])  # and no further than where it started
        self.assertEqual(client.hours, [750, 938, 1173, 1467, 1500])

        client = FakeClient(self.hotels, lambda n: TripBlockedError(432, "whaleguard", "t") if n == 2 else None)
        crawl(client, HotelStore(":memory:"), recover_after_s=600.0)
        self.assertEqual(client.rates, [150])  # not before the time is up

    def test_a_refusal_without_a_pause_puts_the_recovery_off_too(self):
        client = FakeClient(self.hotels)
        client.identity_count = 2
        crawler = HotelCrawler(client, config=CrawlConfig(recover_after_s=600.0))

        async def refuse():
            crawler._full_rate, crawler._recover_at = (300, 1500), 0.0  # slowed down, and due to recover
            crawler._blocked(TripBlockedError(432, "whaleguard", "t"), crawler._round)
            crawler._speed_up()

        asyncio.run(refuse())
        self.assertEqual(client.rates, [])

    def test_with_more_identities_a_block_moves_on_to_the_next_before_pausing(self):
        client = FakeClient(self.hotels, lambda n: TripBlockedError(432, "whaleguard blockId: t", "t"))
        client.identity_count = 3
        events = Recorder()
        report = crawl(client, self.store, events=events)
        self.assertEqual((report.reason, report.requests, client.calls), (StopReason.BLOCKED, 15, 15))
        pauses = [pause for _, pause, _ in events.blocks]
        self.assertEqual(pauses[:2], [0.0, 0.0])  # the next fingerprint or proxy, at once
        self.assertGreater(pauses[2], 0)  # all three refused: now the pause
        self.assertGreater(pauses[5], pauses[2])  # and it grows with each round after that
        self.assertGreater(pauses[8], pauses[5])
        self.assertEqual([stopping for _, _, stopping in events.blocks], [False] * 14 + [True])
        self.assertEqual((client.rates, client.hours), ([150], [750]))  # slowed down once

    def test_a_block_that_lifts_and_a_retry_are_reported_too(self):
        fault = lambda n: TripBlockedError(432, "whaleguard blockId: t", "t") if n <= 2 else None
        events = Recorder()
        report = crawl(FakeClient(self.hotels, fault), self.store, events=events)
        self.assertEqual(report.reason, StopReason.COMPLETE)
        self.assertEqual(len(events.blocks), 2)
        self.assertEqual(events.blocks[1][2], False)  # not stopping: the run goes on

        client = FakeClient(self.hotels, lambda n: TripError("no answer for 60 s") if n == 3 else None)
        fetch_contacts(client, self.store, events=events, retries=1)
        self.assertEqual(len(events.retries), 1)
        self.assertIn("no answer for 60 s", str(events.retries[0]))

    def test_reports_every_hotel_contact_and_failure(self):
        client = FakeClient(self.hotels)
        client.bad, client.empty = {1003}, {1005}
        events = Recorder()
        report = crawl(client, self.store, passes=1, events=events)
        self.assertEqual((len(events.hotels), len(set(events.hotels))), (report.hotels,) * 2)  # once a pass
        report = fetch_contacts(client, self.store, events=events)
        self.assertEqual(len(events.contacts), self.city().contacts)
        self.assertCountEqual(events.failures, ["the contact of Hotel 3", "the contact of Hotel 5"])  # once each
        self.assertEqual((report.reason, report.failed), (StopReason.INCOMPLETE, 2))

    def test_contacts_can_be_limited_to_a_number_a_run(self):
        crawl(FakeClient(self.hotels), self.store)
        client = FakeClient(self.hotels)
        report = fetch_contacts(client, self.store, limit=10)
        self.assertEqual((report.reason, report.requests, self.city().pending),
                         (StopReason.COMPLETE, 10, self.city().hotels - 10))
        report = fetch_contacts(client, self.store)
        self.assertEqual((report.reason, self.city().pending), (StopReason.COMPLETE, 0))

    def test_a_pipeline_of_its_own_sends_through_the_crawler(self):
        client = FakeClient(self.hotels, lambda n: TripBlockedError(432, "whaleguard blockId: t", "t") if n == 1 else None)
        events = Recorder()
        crawler = HotelCrawler(client, config=config(), events=events)  # no store: the pipeline keeps what it reads

        async def pipeline() -> int:
            city = await crawler.send(lambda: client.find_destination("Seoul"))  # blocked once, waited out
            read = 0
            async for hotel in client.iter_hotels(city, Stay.ahead(14), max_pages=1, page_size=25, send=crawler.send):
                await crawler.send(partial(client.contact, hotel))
                read += 1
            return read

        self.assertGreater(asyncio.run(pipeline()), 20)  # a page's worth of contacts
        self.assertEqual((len(events.blocks), client.rates), (1, [150]))

    def test_send_raises_crawl_stopped_when_the_waf_will_not_lift(self):
        client = FakeClient(self.hotels, lambda n: TripBlockedError(432, "whaleguard blockId: t", "t"))
        events = Recorder()
        crawler = HotelCrawler(client, config=config(), events=events)
        with self.assertRaises(CrawlStopped) as caught:
            asyncio.run(crawler.send(lambda: client.find_destination("Seoul")))
        self.assertEqual((caught.exception.reason, client.calls, len(events.blocks)), (StopReason.BLOCKED, 5, 5))
        self.assertIsInstance(caught.exception, TripError)
        with self.assertRaises(ValueError):  # there is nothing to store a crawl into
            asyncio.run(crawler.crawl("Seoul"))

    def test_stops_on_persistent_errors_and_retries(self):
        fault = lambda n: TripError("down") if n > 1 else None
        report = crawl(FakeClient(self.hotels, fault), self.store, retries=0, max_failures_in_a_row=1)
        self.assertEqual(report.reason, StopReason.ERRORS)
        self.assertIn("down", self.city().list_error)
        report = crawl(FakeClient(self.hotels), self.store)
        self.assertEqual((report.reason, self.city().list_error), (StopReason.COMPLETE, None))

    def test_unresolvable_city_raises(self):
        fault = lambda n: TripError("no city")
        with self.assertRaises(TripError):
            crawl(FakeClient(self.hotels, fault), self.store, retries=0)

    def test_contacts(self):
        crawl(FakeClient(self.hotels), self.store)
        client = FakeClient(self.hotels, lambda n: TripError("x") if n == 3 else None)
        report = fetch_contacts(client, self.store, retries=0)
        self.assertEqual((report.reason, report.failed), (StopReason.INCOMPLETE, 1))
        self.assertEqual(len(self.store.hotels_without_contact()), 1)
        self.assertEqual(fetch_contacts(FakeClient(self.hotels), self.store).reason, StopReason.COMPLETE)
        self.assertEqual(self.store.hotels_without_contact(), [])

    def test_contacts_need_no_request_once_read(self):
        crawl(FakeClient(self.hotels), self.store)
        client = FakeClient(self.hotels)
        fetch_contacts(client, self.store)
        client.calls = 0
        report = fetch_contacts(client, self.store)
        self.assertEqual((report.reason, report.requests, client.calls), (StopReason.COMPLETE, 0, 0))

    def test_failed_contact_is_retried_alone(self):
        crawl(FakeClient(self.hotels), self.store)
        client = FakeClient(self.hotels)
        client.bad = {1005}
        self.assertEqual(fetch_contacts(client, self.store).reason, StopReason.INCOMPLETE)
        self.assertEqual((self.city().failed, self.city().pending), (1, 0))
        client.calls = 0
        report = fetch_contacts(client, self.store, retries=0)
        self.assertEqual((report.reason, report.requests, client.calls), (StopReason.INCOMPLETE, 1, 1))

    def test_page_without_data_is_an_error(self):
        crawl(FakeClient(self.hotels), self.store)
        client = FakeClient(self.hotels)
        client.empty = {1007}
        report = fetch_contacts(client, self.store)
        self.assertEqual((report.reason, report.failed), (StopReason.INCOMPLETE, 1))
        self.assertEqual([h.hotel_id for h in self.store.hotels_without_contact()], [1007])

    def test_contacts_can_be_limited_to_one_city(self):
        crawl(FakeClient(self.hotels), self.store)
        jeju = {5000 + i: f"Jeju {i}" for i in range(20)}
        crawl(FakeClient(jeju), self.store, Destination(737, "Test-Jeju"))
        crawler = HotelCrawler(FakeClient(jeju), self.store, config())
        report = asyncio.run(crawler.fetch_contacts(city_id=737))
        seoul, jeju = self.store.stats()
        self.assertEqual(report.reason, StopReason.COMPLETE)
        self.assertGreater(jeju.hotels, 0)
        self.assertEqual(report.contacts, jeju.hotels)  # every listed hotel of that city
        self.assertEqual((seoul.contacts, seoul.pending), (0, seoul.hotels))  # and of no other


class WireTest(unittest.TestCase):
    """The crawler over the real client and a session that answers like the wire.

    ``FakeClient`` above hides the HTTP layer, so it cannot see what a request
    costs once the crawler's retry wrapper stands around the client.
    """

    def test_a_refused_page_size_is_an_answer_and_the_cap_is_looked_up_once(self):
        session = FakeSession(make_hotels(60))
        client = make_client(session)
        store = HotelStore(":memory:")
        self.addCleanup(store.close)
        seoul = run(client.find_destination("Seoul"))
        session.calls = 0

        report = asyncio.run(HotelCrawler(client, store, config(passes=2, max_pages=1)).crawl(seoul))

        # 8, 16 accepted, 32 refused, then 24, 28, 26, 25: seven probes whatever the retries say
        self.assertEqual((report.reason, report.requests, session.calls), (StopReason.COMPLETE, 9, 9))
        self.assertEqual(session.page_sizes, [8, 16, 32, 24, 28, 26, 25, 25, 25])

    def test_a_refused_page_is_not_sent_again(self):
        session = FakeSession(make_hotels(60))
        client = make_client(session)
        store = HotelStore(":memory:")
        self.addCleanup(store.close)
        session.status_for = {LIST: 400}

        report = asyncio.run(
            HotelCrawler(client, store, config(page_size=25)).crawl(Destination(CITY, "Test-Seoul"))
        )

        self.assertEqual((report.reason, report.requests), (StopReason.INCOMPLETE, 1))
        self.assertIn("HTTP 400", self.store_error(store))

    @staticmethod
    def store_error(store: HotelStore) -> str:
        [stats] = store.stats()
        return stats.list_error or ""


class BackoffTest(unittest.TestCase):
    def test_capped_and_jittered(self):
        for attempt in range(5):
            base = min(100 * 2**attempt, MAX_BACKOFF_S)
            self.assertTrue(0.74 * base <= backoff_delay(100, attempt) <= 1.26 * base)

    def test_block_pauses_grow_to_the_measured_block(self):
        self.assertLess(backoff_delay(60, 0), backoff_delay(60, 1))
        self.assertLessEqual(backoff_delay(60, 2), 240 * 1.26)  # 60 + 120 + 240 covers the block


if __name__ == "__main__":
    unittest.main()
