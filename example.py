"""Example: list a city's hotels and read a few contacts.

Run::

    python example.py                                   # Seoul, two pages, five contacts
    python example.py --city Jeju --pages 1 --contacts 3
    python example.py --city Seoul --csv sample.csv     # keep what was read

Nothing about a city is hard-coded: the city id, the page size the service accepts and
the hotel count all come from the service at run time. For a whole city, with every
contact and resuming, use ``python -m trip`` instead.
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
    parser.add_argument("--pages", type=int, default=2, help="list pages to read (default: %(default)s)")
    parser.add_argument("--contacts", type=int, default=5,
                        help="contacts to read, 0 for none (default: %(default)s)")
    parser.add_argument("--csv", metavar="FILE", help="write the contacts read to a CSV file")
    return parser.parse_args(argv)


def show_page(page: trip.HotelPage, stream: TextIO) -> None:
    print(f"  page {page.index}: {len(page.hotels)} hotels, {page.total} reported, "
          f"page size {page.size}", file=stream)


def write_csv(path: str, rows: list[dict[str, str]]) -> None:
    with open(path, "w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=params.CSV_COLUMNS, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


async def run(args: argparse.Namespace, stream: TextIO) -> list[dict[str, str]]:
    """List, read the contacts, and return one CSV row a contact."""
    async with trip.AsyncTripClient() as client:
        city = await client.find_destination(args.city)
        if not city.matched:
            print(f"warning: {args.city!r} was loosely matched to {city.name!r}", file=stream)
        print(f"{city.name}: city id {city.city_id}", file=stream)

        hotels: list[trip.Hotel] = []
        async for hotel in client.iter_hotels(city, trip.Stay.ahead(params.LEAD_DAYS), max_pages=args.pages,
                                              on_page=lambda page: show_page(page, stream)):
            hotels.append(hotel)
        print(f"{len(hotels)} distinct hotels on {args.pages} page(s)", file=stream)

        rows = []
        for hotel in hotels[: args.contacts]:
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
