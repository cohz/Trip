"""Offline tests of the request shapes and parsers: ``python -m unittest discover -s tests``."""

import json
import sys
import unittest
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from trip import (
    Contact,
    Destination,
    HotelPage,
    Stay,
    TripError,
    params,
)
from trip.models import Operation, Outcome, Service

HEAD = {"platform": "PC", "group": "trip", "locale": "en-US", "currency": "USD"}
REFUSED = "<!DOCTYPE HTML> <html> <head> <title>404, Page not found!</title>"
STAY = Stay(date(2027, 1, 7), date(2027, 1, 8))


def flight_html(*chunks_of_text: str) -> str:
    """A Next.js flight stream carrying ``chunks_of_text``, as the real page does."""
    return "".join(f"<script>self.__next_f.push([1,{json.dumps(part)}])</script>" for part in chunks_of_text)


class RequestShapeTest(unittest.TestCase):
    def test_list_body_is_the_measured_minimum(self):
        body = params.list_in(274, STAY, 2, 25, params.head())
        self.assertEqual(set(body), {"date", "destination", "paging", "head"})
        self.assertEqual(body["date"], {"dateType": 1, "dateInfo": {"checkInDate": "20270107", "checkOutDate": "20270108"}})
        self.assertEqual(body["destination"], {"type": 1, "geo": {"cityId": 274}})
        self.assertEqual(body["paging"], {"pageIndex": 2, "pageSize": 25})

    def test_head_and_destination_body(self):
        self.assertEqual(params.head(), HEAD)
        self.assertEqual(params.destination_in("Seoul", HEAD), {"keyword": "Seoul", "head": HEAD})

    def test_endpoints(self):
        self.assertEqual(params.endpoint(Service.DESTINATION, Operation.GLOBAL_HOTEL_SEARCH),
                         "https://www.trip.com/restapi/soa2/18416/getTripGlobalHotelSearch")
        self.assertEqual(params.endpoint(Service.HOTEL, Operation.FETCH_META_LIST),
                         "https://www.trip.com/restapi/soa2/34951/fetchMetaList")
        self.assertEqual(params.detail_url(42), "https://www.trip.com/hotels/detail/?hotelId=42")


class OutcomeTest(unittest.TestCase):
    def test_statuses(self):
        table = [
            (200, '{"data":{}}', Outcome.OK),
            (432, "whaleguard blockId: de2c", Outcome.BLOCKED),
            (431, "", Outcome.BLOCKED),
            (430, "", Outcome.BLOCKED),
            (423, "", Outcome.BLOCKED),
            (429, "", Outcome.BLOCKED),
            (403, "", Outcome.BLOCKED),
            (503, "upstream trouble", Outcome.TRANSIENT),
            (400, REFUSED, Outcome.REJECTED),
            (404, "", Outcome.REJECTED),
        ]
        for status, text, expected in table:
            with self.subTest(status=status):
                self.assertIs(params.outcome_of(status, text), expected)

    def test_a_blocked_answer_is_recognised_by_its_body_alone(self):
        self.assertIs(params.outcome_of(200, "whaleguard blockId: 1"), Outcome.BLOCKED)

    def test_a_page_that_mentions_the_waf_deeper_down_is_fine(self):
        self.assertIs(params.outcome_of(200, " " * 300 + "whaleguard"), Outcome.OK)

    def test_block_id(self):
        text = "whaleguard blockId: de2c60e8-cbe0-4592-afb0-86ff18ae8ec4 "
        self.assertEqual(params.block_id_of(text), "de2c60e8-cbe0-4592-afb0-86ff18ae8ec4")
        self.assertIsNone(params.block_id_of("nothing here"))


class FlightTest(unittest.TestCase):
    def test_object_is_read_across_chunks(self):
        text = json.dumps({"props": {"pageProps": {"hotelDetailResponse": {"hotelDescriptionInfo": {"email": "a@b.c"}}}}})
        half = len(text) // 2
        html = flight_html(text[:half], text[half:], "< unrelated chunk with a [1, bracket")
        read = params.flight_object(html, "hotelDetailResponse")
        self.assertEqual(read, {"hotelDescriptionInfo": {"email": "a@b.c"}})

    def test_marker_without_an_object_is_skipped(self):
        html = flight_html(json.dumps({"x": '"hotelDetailResponse":1', "hotelDetailResponse": {"a": 1}}))
        self.assertEqual(params.flight_object(html, "hotelDetailResponse"), {"a": 1})

    def test_missing_marker(self):
        self.assertIsNone(params.flight_object(flight_html(json.dumps({"a": 1})), "hotelDetailResponse"))


class ModelTest(unittest.TestCase):
    def test_destination_is_matched_by_name_first(self):
        suggestions = {"responseList": [{"type": "City", "id": 1, "name": "USA-Nowhere", "countryId": 1},
                                        {"type": "City", "id": 274, "name": "South Korea-Seoul", "countryId": 42}]}
        city = Destination.from_api(suggestions, "seoul")
        self.assertEqual((city.city_id, city.matched), (274, True))
        city = Destination.from_api(suggestions, "sibiu")
        self.assertEqual((city.city_id, city.matched), (1, False))

    def test_destination_without_a_city_raises(self):
        with self.assertRaises(TripError) as caught:
            Destination.from_api({"responseList": [{"type": "Hotel", "id": 9}]}, "Nowhere")
        self.assertIn("Hotel", str(caught.exception))

    def test_stay(self):
        self.assertEqual(STAY.compact, ("20270107", "20270108"))
        with self.assertRaises(ValueError):
            Stay(date(2027, 1, 8), date(2027, 1, 8))
        today = datetime.now(UTC).date()
        self.assertEqual(Stay.ahead(14, 2), Stay(today + timedelta(days=14), today + timedelta(days=16)))

    def test_contact_round_trip(self):
        read = Contact.from_api({"hotelDescriptionInfo": {"tels": [{"show": "+82-2", "hideRealTel": False},
                                                                  {"hideRealTel": True}],
                                                         "email": "a@b.c"}})
        self.assertEqual(read, Contact(("+82-2",), "a@b.c"))
        self.assertEqual(Contact.from_json(read.as_json()), read)
        self.assertEqual(Contact.from_api({"hotelDescriptionInfo": {}}), Contact())

    def test_hotel_page(self):
        items = [{"hotelInfo": {"summary": {"hotelId": "124518009"}, "nameInfo": {"name": "New Blanc"}}},
                 {"hotelInfo": {"summary": {}}}]
        payload = {"data": {"hotelList": items, "hotelListAddtionInfo": {"hotelTotalCount": 2407, "isLastPage": False}}}
        page = HotelPage.from_api(1, 25, payload, 274)
        self.assertEqual([(h.hotel_id, h.name, h.city_id) for h in page.hotels], [(124518009, "New Blanc", 274)])
        self.assertEqual((page.total, page.is_last), (2407, False))


if __name__ == "__main__":
    unittest.main()
