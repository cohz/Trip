"""Command line crawler: ``python -m trip --help``."""

from __future__ import annotations

import argparse
import asyncio
import sys
import time
from datetime import date, timedelta
from typing import TextIO

from . import params
from .aio import AsyncTripClient
from .crawler import CrawlConfig, CrawlerEvents, CrawlReport, HotelCrawler
from .errors import TripBlockedError, TripError
from .models import CityStats, Currency, Locale, Stay, StopReason
from .store import HotelStore


def _locale(value: str) -> Locale:
    return Locale(value)


def _currency(value: str) -> Currency:
    return Currency(value)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m trip", description="Collect a city's hotels and their contacts into SQLite."
    )
    parser.add_argument("city", nargs="*", help="city to search for, e.g. Seoul")
    parser.add_argument("--db", default="trip.db", help="output file (rerun to resume)")
    parser.add_argument(
        "--export", metavar="FILE",
        help="write the stored hotels of the given cities to a CSV instead of crawling (all cities when none are given)",
    )
    parser.add_argument("--passes", type=int, default=params.DEFAULT_PASSES, metavar="N",
                        help="list passes per city; one pass gets 93 to 98%% of a large city, three about 98%% "
                             "(default: %(default)s)")
    parser.add_argument("--max-pages", type=int, metavar="N", help="pages per pass (default: to the last page)")
    parser.add_argument("--page-size", type=int, metavar="N",
                        help="fixed page size (default: the largest one the service accepts)")
    parser.add_argument("--list-only", action="store_true", help="build the hotel list only, no contacts")
    parser.add_argument("--check-in", type=date.fromisoformat, metavar="YYYY-MM-DD",
                        help=f"default: {params.LEAD_DAYS} days ahead")
    parser.add_argument("--nights", type=int, default=1, help="stay length (default: %(default)s)")
    parser.add_argument("--max-requests", type=int, metavar="N", help="max requests per stage")
    parser.add_argument("--concurrency", type=int, default=params.DEFAULT_CONCURRENCY,
                        help="requests in flight (default: %(default)s)")
    parser.add_argument("--requests-per-minute", type=int, default=params.DEFAULT_REQUESTS_PER_MINUTE,
                        metavar="N", help="per endpoint over a minute (default: %(default)s)")
    parser.add_argument("--requests-per-hour", type=int, default=params.DEFAULT_REQUESTS_PER_HOUR,
                        metavar="N",
                        help="per endpoint over an hour: the minute's requests go at once, the rest one by one; "
                             "the WAF blocked a larger count (default: %(default)s)")
    parser.add_argument("--locale", type=_locale, choices=[l.value for l in Locale],
                        default=params.LOCALE, help="language of the hotel names (default: %(default)s)")
    parser.add_argument("--currency", type=_currency, choices=[c.value for c in Currency],
                        default=params.CURRENCY, help="default: %(default)s")
    parser.add_argument("--fingerprint", action="append", metavar="NAME",
                        help="TLS fingerprint to rotate through, one a request (repeatable; default: "
                             f"{', '.join(params.IMPERSONATE_PROFILES)})")
    parser.add_argument("--proxy", action="append", metavar="URL",
                        help="proxy to rotate through, one a request, e.g. http://user:pass@host:port "
                             "(repeatable; default: none)")
    return parser.parse_args(argv)


class _Reporter(CrawlerEvents):
    """A progress line at most every five seconds, and a line for every block and retry as it happens."""

    def __init__(self, label: str, stream: TextIO = sys.stderr) -> None:
        self._label, self._stream, self._next = label, stream, 0.0

    def on_progress(self, report: CrawlReport) -> None:
        if time.monotonic() >= self._next:
            self._next = time.monotonic() + 5
            self._print(self._label, _describe(report))

    def on_block(self, error: TripBlockedError, pause_s: float, stopping: bool) -> None:
        block_id = f", blockId {error.block_id}" if error.block_id else ""
        block = f"whaleguard block (HTTP {error.status}{block_id})"
        if stopping:
            self._print("trip", f"{block}: stopping here, rerun to resume")
        elif pause_s > 0:
            self._print("trip", f"{block}: pausing {pause_s:.0f} s, then on at half the rate")
        else:
            self._print("trip", f"{block}: the next request goes out as the next fingerprint or proxy")

    def on_retry(self, error: TripError, wait_s: float) -> None:
        self._print("trip", f"{error}; again in {wait_s:.0f} s")

    def _print(self, label: str, line: str) -> None:
        print(f"[{label}] {line}", file=self._stream, flush=True)


def _describe(report: CrawlReport) -> str:
    return (f"hotels {report.hotels:,} | contacts {report.contacts:,} | failed {report.failed} | "
            f"gap {report.gap:,} | requests {report.requests:,}")


def _describe_city(stats: CityStats) -> str:
    total = "?" if stats.reported_total is None else f"{stats.reported_total:,}"
    gap = "?" if stats.gap is None else f"{stats.gap:,}"
    line = (f"  {stats.name}: hotels {stats.hotels:,} of {total} reported, gap {gap}, passes {stats.passes} | "
            f"contacts {stats.contacts:,}, pending {stats.pending}, failed {stats.failed}")
    return line + (f" | list error: {stats.list_error}" if stats.list_error else "")


def _export(store: HotelStore, args: argparse.Namespace, stream: TextIO) -> int:
    """Write the given cities (every stored city when none is given) to one CSV."""
    city_ids: list[int] = []
    for term in args.city:
        found = store.find_cities(term)
        if not found:
            known = ", ".join(s.name for s in store.stats()) or "none"
            print(f"no stored city matches {term!r}; stored: {known}", file=stream)
            return 1
        city_ids += found
    rows = store.export_csv(args.export, list(dict.fromkeys(city_ids)) or None)
    print(f"{rows:,} hotels written to {args.export}", file=stream)
    return 0


async def run(args: argparse.Namespace, stream: TextIO = sys.stderr) -> int:
    if args.check_in:
        stay = Stay(args.check_in, args.check_in + timedelta(days=args.nights))
    else:
        stay = Stay.ahead(params.LEAD_DAYS, args.nights)
    config = CrawlConfig(
        passes=args.passes, max_pages=args.max_pages, page_size=args.page_size, stay=stay,
        max_requests=args.max_requests,
    )
    client = AsyncTripClient(
        concurrency=args.concurrency, requests_per_minute=args.requests_per_minute,
        requests_per_hour=args.requests_per_hour, locale=args.locale, currency=args.currency,
        fingerprints=args.fingerprint, proxies=args.proxy,
    )
    with HotelStore(args.db) as store:
        if args.export:
            return _export(store, args, stream)
        if not args.city:
            for stats in store.stats():  # nothing to do: say what the store holds
                print(_describe_city(stats), file=stream)
            return 0

        async with client:
            reasons: list[StopReason] = []
            crawler = HotelCrawler(client, store, config, _Reporter("list", stream))
            for keyword in args.city:
                try:
                    city = await client.find_destination(keyword)
                except TripError as exc:
                    print(f"{keyword}: {exc}", file=stream)
                    reasons.append(StopReason.ERRORS)
                    continue
                if not city.matched:
                    print(f"warning: {keyword!r} is not part of {city.name!r}; Trip.com matched it loosely, "
                          f"make sure it is the city you meant", file=stream)
                report = await crawler.crawl(city)
                print(f"{city.name} listed ({report.reason.value}): {_describe(report)}", file=stream)
                reasons.append(report.reason)
            if not args.list_only:
                contacts = await HotelCrawler(
                    client, store, config, _Reporter("contact", stream)
                ).fetch_contacts()
                print(f"contacts done ({contacts.reason.value}): {_describe(contacts)}", file=stream)
                reasons.append(contacts.reason)

        print(f"[{args.db}]", file=stream)
        for stats in store.stats():
            print(_describe_city(stats), file=stream)
    return 0 if all(reason is StopReason.COMPLETE for reason in reasons) else 1


def main() -> int:
    for stream in (sys.stdout, sys.stderr):  # hotel names are not all in the console code page
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")
    try:
        return asyncio.run(run(parse_args()))
    except KeyboardInterrupt:
        print("Stopped. Rerun the same command to resume.", file=sys.stderr)
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
