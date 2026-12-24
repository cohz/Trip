"""Example: list a city's hotels to the last page, each with its contact right below it.

Run::

    python example.py                               # Seoul: the whole list, every contact
    python example.py --city Jeju --contacts 20     # another city, twenty contacts
    python example.py --contacts 0                  # the list alone
    python example.py --csv sample.csv              # keep the contacts read
    python example.py --requests-per-hour 2000      # faster: the first 300 at once, then 28 a minute

Contacts are read while the list is still coming in, and printed in list order.
Nothing is cut at the source: the list is read to its last page, and only
``--contacts`` takes fewer of it. Every request goes through a ``HotelCrawler``,
so a block from the WAF is waited out, for about an hour if need be (``--max-blocks``),
and the run goes on at half the rate, which grows back while no block returns; and
every request goes out as the next of five TLS fingerprints (``--proxy`` adds
proxies to rotate through, one a request). The pages are paced to 300 a minute
and 1,500 an hour, as the WAF counts: a city of 2,400 takes about an hour and
three quarters. What is read stays in memory; ``python -m trip`` does the same
into one SQLite file, resumes after a stop and lists a city more than once.
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import sys
import time
from collections.abc import AsyncGenerator
from contextlib import aclosing
from functools import partial
from typing import TextIO

import trip
from trip import params
from trip.aio import Send

MAX_BLOCKS = 15  # tries in a row; the pauses between them add up to about an hour, and one block held 30 to 55 min


class Printer(trip.CrawlerEvents):
    """Prints what happens as it happens, and counts it for the summary."""

    def __init__(self, stream: TextIO) -> None:
        self.stream = stream
        self.pages = 0
        self.reported: int | None = None  # what the service says the city has
        self.hotels = 0  # distinct hotels listed
        self.contacts = 0
        self.emails = 0
        self.phones = 0
        self.failures = 0

    def _print(self, line: str) -> None:
        print(line, file=self.stream, flush=True)

    def header(self, line: str) -> None:
        self._print(f"\n{line}")

    def city(self, keyword: str, city: trip.Destination) -> None:
        if not city.matched:
            self._print(f"⚠️  {keyword!r} is not part of {city.name!r}: Trip.com matched it loosely")
        country = f"  🌍 country {city.country_id}" if city.country_id is not None else ""
        self._print(f"🔍 {keyword} → {city.name}  🆔 city {city.city_id}{country}")

    def page(self, page: trip.HotelPage) -> None:
        self.pages += 1
        self.reported = page.total
        reported = f"{page.total:,}" if page.total is not None else "?"
        self._print(f"   📄 page {page.index}  📥 {len(page.hotels)} hotels  📊 {reported} reported")

    def hotel(self, hotel: trip.Hotel) -> None:
        self.hotels += 1
        self._print(f"   🏨 {hotel.name}  🆔 {hotel.hotel_id}")

    def listed(self) -> None:
        self._print(f"   ✅ {self.hotels:,} distinct hotels on {self.pages} page(s)")
        if self.reported is not None and self.hotels < self.reported:
            self._print(f"   ⚠️  {self.reported - self.hotels:,} of the {self.reported:,} reported are not on "
                        "this pass: the list re-orders itself; python -m trip reads it again")

    def contact(self, contact: trip.Contact | None) -> None:
        self.contacts += 1
        if contact is None:
            self._print("      📇 ⚠️ no contact on the page")
            return
        self.emails += contact.email is not None
        self.phones += bool(contact.phones)
        self._print(f"      📇 ☎️ {'; '.join(contact.phones) or '-'}  ✉️ {contact.email or '-'}")

    def failure(self, error: Exception) -> None:
        self.failures += 1
        self._print(f"      ❌ {error}")

    def list_failure(self, error: Exception) -> None:
        self.failures += 1
        self._print(f"   ❌ the list broke off: {error}")

    def on_block(self, error: trip.TripBlockedError, pause_s: float, stopping: bool) -> None:
        block_id = f", blockId {error.block_id}" if error.block_id else ""
        if stopping:
            self._print(f"   🚫 the WAF still refuses every request (HTTP {error.status}{block_id}): "
                        "stopping here, run it again later")
        elif pause_s > 0:
            self._print(f"   🚫 the WAF refused a request (HTTP {error.status}{block_id}): "
                        f"⏸️  pausing {pause_s:.0f} s, then on at half the rate")
        else:
            self._print(f"   🚫 the WAF refused a request (HTTP {error.status}{block_id}): "
                        "🎭 the next request goes out as the next fingerprint or proxy")

    def on_retry(self, error: trip.TripError, wait_s: float) -> None:
        self._print(f"   🔄 {str(error)[:160]}; again in {wait_s:.0f} s")

    def on_recover(self, per_minute: int, per_hour: int) -> None:
        self._print(f"   🚀 no block for a while: up to {per_minute:,} requests a minute, {per_hour:,} an hour")

    def summary(self, requests: int, seconds: float, stopped_by_waf: bool) -> None:
        reported = f"{self.reported:,}" if self.reported is not None else "?"
        minutes, rest = divmod(int(seconds), 60)
        took = f"{minutes}m {rest:02d}s" if minutes else f"{seconds:.0f}s"
        self._print(f"\n{'=' * 70}\n📋 summary")
        self._print(f"  ⏱️  time {took}  │  📡 requests {requests:,} ({requests / seconds:.1f}/s)")
        self._print(f"  🏨 hotels {self.hotels:,} listed  │  📊 {reported} reported")
        self._print(f"  📇 contacts {self.contacts:,} read  │  ✉️ {self.emails:,} with an e-mail  │  "
                    f"☎️ {self.phones:,} with a phone")
        stopped = "  │  🚫 stopped by the WAF" if stopped_by_waf else ""
        self._print(f"  ❌ failed {self.failures}{stopped}")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--city", default="Seoul", help="city to search for (default: %(default)s)")
    parser.add_argument("--contacts", type=int, default=None, metavar="N",
                        help="contacts to read, counted from the top of the list "
                             "(default: every listed hotel; 0 for none)")
    parser.add_argument("--csv", metavar="FILE", help="write the contacts read to a CSV file")
    parser.add_argument("--requests-per-minute", type=int, default=params.DEFAULT_REQUESTS_PER_MINUTE,
                        metavar="N", help="per endpoint over a minute (default: %(default)s)")
    parser.add_argument("--requests-per-hour", type=int, default=params.DEFAULT_REQUESTS_PER_HOUR,
                        metavar="N",
                        help="per endpoint over an hour: the minute's requests go at once, the rest one by "
                             "one; the WAF blocked a larger count (default: %(default)s)")
    parser.add_argument("--max-blocks", type=int, default=MAX_BLOCKS, metavar="N",
                        help="give up when the WAF still blocks after this many tries in a row, with pauses of "
                             "two, four, then five minutes between them (default: %(default)s, about an hour)")
    parser.add_argument("--proxy", action="append", metavar="URL",
                        help="proxy to rotate through, one a request, e.g. http://user:pass@host:port "
                             "(repeatable; default: none)")
    args = parser.parse_args(argv)
    if args.contacts is not None and args.contacts < 0:
        parser.error("--contacts must be >= 0")
    if args.requests_per_minute < 1:
        parser.error("--requests-per-minute must be >= 1")
    if args.max_blocks < 1:
        parser.error("--max-blocks must be >= 1")
    if args.requests_per_hour <= args.requests_per_minute:
        parser.error("--requests-per-hour must be above --requests-per-minute")
    return args


def write_csv(path: str, rows: list[dict[str, str]]) -> None:
    with open(path, "w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=params.CSV_COLUMNS, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


async def hotels_with_contacts(
    client: trip.AsyncTripClient, city: trip.Destination, limit: int | None, out: Printer,
    send: Send,
) -> AsyncGenerator[tuple[trip.Hotel, asyncio.Task[trip.Contact | None] | None], None]:
    """Every hotel of the city in list order, each yielded as soon as its contact is in.

    The contact comes as a finished task, whose ``result()`` returns it or raises what went wrong; it is
    None past ``limit``. A few contacts are read ahead, so that the order costs little speed. An error of
    the list itself is raised once the hotels listed before it have been yielded. ``send`` wraps every
    request: it is what waits out a block from the WAF.
    """
    queue: asyncio.Queue[tuple[trip.Hotel, asyncio.Task[trip.Contact | None] | None] | None]
    queue = asyncio.Queue(maxsize=2 * client.concurrency)
    unread: set[asyncio.Task[trip.Contact | None]] = set()

    async def list_hotels() -> None:
        listed = 0
        stay = trip.Stay.ahead(params.LEAD_DAYS)
        try:
            async with aclosing(client.iter_hotels(city, stay, on_page=out.page, send=send)) as hotels:
                async for hotel in hotels:
                    task = None
                    if limit is None or listed < limit:
                        task = asyncio.create_task(send(partial(client.contact, hotel)))
                        unread.add(task)
                    listed += 1
                    await queue.put((hotel, task))
        except Exception:
            await queue.put(None)
            raise
        await queue.put(None)

    lister = asyncio.create_task(list_hotels())
    try:
        while (item := await queue.get()) is not None:
            hotel, task = item
            if task is not None:
                await asyncio.wait([task])
                unread.discard(task)
            yield hotel, task
        await lister
    finally:
        lister.cancel()
        await asyncio.gather(lister, return_exceptions=True)
        for task in unread:
            task.cancel()
        await asyncio.gather(*unread, return_exceptions=True)


async def run(args: argparse.Namespace, stream: TextIO) -> tuple[int, list[dict[str, str]]]:
    """List the whole city with the contacts asked for; returns the exit code and the CSV rows."""
    out = Printer(stream)
    started = time.monotonic()
    async with trip.AsyncTripClient(
        requests_per_minute=args.requests_per_minute, requests_per_hour=args.requests_per_hour,
        proxies=args.proxy,
    ) as client:
        # For its send: it waits out the WAF's blocks
        crawler = trip.HotelCrawler(client, config=trip.CrawlConfig(max_blocks_in_a_row=args.max_blocks), events=out)
        city = await crawler.send(lambda: client.find_destination(args.city))
        out.city(args.city, city)

        out.header("🏨 Hotels, each with its contact")
        read: list[tuple[trip.Hotel, trip.Contact | None]] = []
        stopped_by_waf = False
        try:
            pipeline = hotels_with_contacts(client, city, args.contacts, out, crawler.send)
            async with aclosing(pipeline) as hotels:
                async for hotel, task in hotels:
                    out.hotel(hotel)
                    if task is None:
                        continue
                    try:
                        contact = task.result()
                    except trip.CrawlStopped as exc:
                        stopped_by_waf = exc.reason is trip.StopReason.BLOCKED
                        break
                    except trip.TripError as exc:
                        out.failure(exc)
                    else:
                        read.append((hotel, contact))
                        out.contact(contact)
                else:
                    out.listed()
        except trip.CrawlStopped as exc:
            stopped_by_waf = exc.reason is trip.StopReason.BLOCKED
        except trip.TripError as exc:  # the list itself; the contacts read so far are kept
            out.list_failure(exc)
        requests = client.request_count
    out.summary(requests, time.monotonic() - started, stopped_by_waf)

    rows = [
        {"hotel_id": hotel.hotel_id, "name": hotel.name,
         "phone": "; ".join(contact.phones) if contact else "",
         "email": contact.email if contact else "",
         "city": city.name, "url": params.detail_url(hotel.hotel_id)}
        for hotel, contact in read
    ]
    done = not stopped_by_waf and not out.failures
    return (0 if done else 1), rows


def main() -> int:
    for stream in (sys.stdout, sys.stderr):  # hotel names are not all in the console code page
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")
    args = parse_args()
    try:
        code, rows = asyncio.run(run(args, sys.stdout))
    except trip.TripError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130
    if args.csv:
        write_csv(args.csv, rows)
        print(f"💾 {len(rows):,} rows written to {args.csv}")
    return code


if __name__ == "__main__":
    raise SystemExit(main())
