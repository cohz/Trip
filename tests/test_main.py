"""Offline tests of the command line: ``python -m unittest discover -s tests``."""

import asyncio
import csv
import io
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from trip import Contact, Currency, Destination, Hotel, HotelStore, Locale
from trip.__main__ import parse_args, run

SEOUL = Destination(274, "South Korea-Seoul", 42)


class ParseArgsTest(unittest.TestCase):
    def test_defaults(self):
        args = parse_args([])
        self.assertEqual((args.city, args.db, args.export), ([], "trip.db", None))
        self.assertEqual((args.passes, args.requests_per_minute, args.requests_per_hour, args.concurrency),
                         (3, 300, 1500, 8))
        self.assertIs(args.locale, Locale.EN_US)
        self.assertIs(args.currency, Currency.USD)
        self.assertEqual((args.max_pages, args.page_size, args.max_requests, args.list_only), (None, None, None, False))

    def test_options(self):
        args = parse_args(["Seoul", "Busan", "--locale", "ko-KR", "--currency", "KRW", "--passes", "5",
                           "--max-pages", "2", "--check-in", "2027-03-01", "--nights", "2", "--list-only"])
        self.assertEqual(args.city, ["Seoul", "Busan"])
        self.assertIs(args.locale, Locale.KO_KR)
        self.assertIs(args.currency, Currency.KRW)
        self.assertEqual((args.passes, args.max_pages), (5, 2))
        self.assertEqual(args.check_in.isoformat(), "2027-03-01")
        self.assertTrue(args.list_only)

    def test_an_unknown_locale_is_refused(self):
        with self.assertRaises(SystemExit):
            parse_args(["--locale", "xx-XX"])


class ExportTest(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.addCleanup(self.folder.cleanup)
        self.db = str(Path(self.folder.name) / "trip.db")
        self.out = str(Path(self.folder.name) / "out.csv")
        with HotelStore(self.db) as store:
            store.upsert_city(SEOUL)
            store.save_hotels(274, [Hotel(1000 + i, f"Hotel {i}", 274) for i in range(3)])
            store.save_contact(1000, Contact(("02",), "a@b.c"))

    def test_export_writes_every_stored_hotel(self):
        stream = io.StringIO()
        self.assertEqual(asyncio.run(run(parse_args(["--db", self.db, "--export", self.out]), stream)), 0)
        with open(self.out, encoding="utf-8-sig", newline="") as handle:
            rows = list(csv.DictReader(handle))
        self.assertEqual([row["hotel_id"] for row in rows], ["1000", "1001", "1002"])
        self.assertEqual((rows[0]["email"], rows[1]["email"]), ("a@b.c", ""))
        self.assertIn("3 hotels written", stream.getvalue())

    def test_export_can_be_narrowed_to_a_city_by_name(self):
        stream = io.StringIO()
        args = ["--db", self.db, "--export", self.out, "seoul"]
        self.assertEqual(asyncio.run(run(parse_args(args), stream)), 0)
        args = ["--db", self.db, "--export", self.out, "busan"]
        self.assertEqual(asyncio.run(run(parse_args(args), stream)), 1)
        self.assertIn("no stored city matches", stream.getvalue())


class EmptyRunTest(unittest.TestCase):
    def test_no_city_given_shows_what_the_store_holds(self):
        with tempfile.TemporaryDirectory() as folder:
            db = str(Path(folder) / "trip.db")
            stream = io.StringIO()
            with HotelStore(db) as store:
                store.upsert_city(SEOUL)
                store.note_total(274, 12)
                store.save_hotels(274, [Hotel(1000 + i, f"Hotel {i}", 274) for i in range(7)])
            self.assertEqual(asyncio.run(run(parse_args(["--db", db]), stream)), 0)
        self.assertIn("South Korea-Seoul: hotels 7 of 12 reported, gap 5, passes 0", stream.getvalue())
        self.assertIn("contacts 0, pending 7, failed 0", stream.getvalue())


if __name__ == "__main__":
    unittest.main()
