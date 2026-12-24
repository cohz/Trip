"""Offline tests of the SQLite store: ``python -m unittest discover -s tests``."""

import csv
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from trip import Contact, Destination, Hotel, HotelStore

SEOUL = Destination(274, "South Korea-Seoul", 42)
JEJU = Destination(737, "South Korea-Jeju City", 42)
COLUMNS = ["hotel_id", "name", "phone", "email", "city", "url"]


def hotels(count=10, first=1000, city=274):
    return [Hotel(first + i, f"Hotel {i}", city) for i in range(count)]


class StoreTest(unittest.TestCase):
    def setUp(self):
        self.store = HotelStore(":memory:")
        self.addCleanup(self.store.close)
        self.store.upsert_city(SEOUL)

    def test_hotels_are_stored_once(self):
        self.assertEqual(self.store.save_hotels(274, hotels(5)), 5)
        self.assertEqual(self.store.save_hotels(274, hotels(5)[2:] + hotels(2, first=2000)), 2)
        self.assertEqual(self.store.count_hotels(), 7)

    def test_what_is_missing(self):
        self.store.note_total(274, 12)
        self.store.save_hotels(274, hotels(10))
        self.store.save_contact(1000, Contact(("02",), "a@b.c"))
        self.store.fail_contact(1001, "HTTP 500")
        [stats] = self.store.stats()
        self.assertEqual((stats.hotels, stats.contacts, stats.failed, stats.pending, stats.gap), (10, 1, 1, 8, 2))
        self.assertEqual(len(self.store.hotels_without_contact()), 9)  # never read and failed alike
        self.assertEqual(self.store.hotels_without_contact(limit=3)[0].hotel_id, 1001)
        self.assertEqual(len(self.store.hotels_without_contact(after=1004)), 5)

    def test_passes_and_list_errors(self):
        self.assertEqual(self.store.passes_done(274), 0)
        self.assertIsNone(self.store.reported_total(274))
        self.store.fail_city(274, "HTTP 502")
        self.store.finish_pass(274)
        self.store.note_total(274, 30)
        [stats] = self.store.stats()
        self.assertEqual((stats.passes, stats.list_error, stats.gap), (1, None, 30))  # the error is retried, then cleared

    def test_cities_are_kept_apart(self):
        self.store.save_hotels(274, hotels(3))
        self.store.upsert_city(JEJU)
        self.store.save_hotels(737, hotels(2, first=5000, city=737))
        self.assertEqual([s.hotels for s in self.store.stats()], [3, 2])
        self.assertEqual(self.store.count_hotels(737), 2)
        self.assertEqual(self.store.find_cities("jeju"), [737])
        self.assertEqual(self.store.find_cities("south korea"), [274, 737])
        self.assertEqual(self.store.find_cities("busan"), [])

    def test_export(self):
        self.store.save_hotels(274, hotels(3))
        self.store.save_contact(1000, Contact(("02-1", "02-2"), "a@b.c"))
        self.store.save_contact(1001, Contact())  # read, but the property publishes nothing
        self.assertEqual(len(list(self.store.rows())), 3)
        self.assertEqual(list(self.store.rows([])), [])  # no city selected: nothing
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "out.csv"
            self.assertEqual(self.store.export_csv(path), 3)
            self.assertTrue(path.read_bytes().startswith(b"\xef\xbb\xbf"))  # Excel needs the BOM
            with path.open(encoding="utf-8-sig", newline="") as handle:
                rows = list(csv.DictReader(handle))
        self.assertEqual(list(rows[0]), COLUMNS)
        self.assertEqual((rows[0]["phone"], rows[0]["email"], rows[0]["city"]),
                         ("02-1; 02-2", "a@b.c", "South Korea-Seoul"))
        self.assertEqual((rows[1]["phone"], rows[1]["email"]), ("", ""))
        self.assertEqual(rows[2]["url"], "https://www.trip.com/hotels/detail/?hotelId=1002")


class PersistTest(unittest.TestCase):
    def test_a_reopened_store_keeps_what_was_collected(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "trip.db"
            with HotelStore(path) as store:
                store.upsert_city(SEOUL)
                store.save_hotels(274, hotels(4))
                store.save_contact(1000, Contact((), "a@b.c"))
                store.finish_pass(274)
            with HotelStore(path) as store:
                [stats] = store.stats()
                self.assertEqual((stats.hotels, stats.contacts, stats.pending, stats.passes), (4, 1, 3, 1))


if __name__ == "__main__":
    unittest.main()
