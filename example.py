"""Example: list a city's hotels to the last page, then read a few contacts.

Run::

    python example.py                               # Seoul, the whole list, three contacts
    python example.py --city Jeju --contacts 10     # another city, ten contacts
    python example.py --contacts 0                  # the list alone
    python example.py --csv sample.csv              # keep what was read

Nothing is cut at the source: the list is read to its last page, and the slice
below takes what is shown. For every contact of a city, resumably, use
``python -m trip`` instead.
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import sys
from typing import TextIO

import trip
from trip import params


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--city", default="Seoul", help="city to search for (default: %(default)s)")
    parser.add_argument("--contacts", type=int, default=3, metavar="N",
                        help="contacts to read, counted from the top of the list; 0 for none "
                             "(default: %(default)s)")
    parser.add_argument("--csv", metavar="FILE", help="write the contacts read to a CSV file")
    args = parser.parse_args(argv)
    if args.contacts < 0:
        parser.error("--contacts must be >= 0")
    return args


def write_csv(path: str, rows: list[dict[str, str]]) -> None:
    with open(path, "w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=params.CSV_COLUMNS, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


async def run(args: argparse.Namespace, stream: TextIO) -> list[dict[str, str]]:
    """List the whole city, read ``args.contacts`` of them, and return one CSV row a contact."""
    async with trip.AsyncTripClient() as client:
        city = await client.find_destination(args.city)
        if not city.matched:
            print(f"warning: {args.city!r} was loosely matched to {city.name!r}", file=stream)
        print(f"{city.name}: city id {city.city_id}", file=stream)

        pages: list[trip.HotelPage] = []
        hotels = [
            hotel
            async for hotel in client.iter_hotels(
                city, trip.Stay.ahead(params.LEAD_DAYS), on_page=pages.append
            )
        ]
        reported = f"{pages[0].total:,}" if pages and pages[0].total is not None else "?"
        print(f"{len(hotels):,} distinct hotels on {len(pages)} page(s); the service reports {reported}",
              file=stream)
        if pages and pages[0].total and len(hotels) < pages[0].total:
            print("  one pass skips a few percent of a large city; python -m trip lists it again", file=stream)

        rows = []
        for hotel in hotels[: args.contacts]:  # the list is whole; this is where it is cut
            contact = await client.contact(hotel)
            phones = "; ".join(contact.phones) if contact else ""
            email = contact.email if contact else ""
            print(f"  {hotel.name}: {phones or '-'} | {email or '-'}", file=stream)
            rows.append({"hotel_id": hotel.hotel_id, "name": hotel.name, "phone": phones, "email": email,
                         "city": city.name, "url": params.detail_url(hotel.hotel_id)})
        print(f"{client.request_count} requests in all", file=stream)
    return rows


def main() -> int:
    for stream in (sys.stdout, sys.stderr):  # hotel names are not all in the console code page
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")
    args = parse_args()
    try:
        rows = asyncio.run(run(args, sys.stdout))
    except trip.TripError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130
    if args.csv:
        write_csv(args.csv, rows)
        print(f"{len(rows)} rows written to {args.csv}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
