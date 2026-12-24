"""Endpoints and request bodies of the data services behind the hotel pages.

Measured on 2026-12-24. Of the ``head`` block the site's own requests carry, the
services insist on four fields and no HTTP header is needed. The list answers
HTTP 400 above a page-size cap (25 that day), so the client looks the cap up instead
of trusting a number. The detail page is a Next.js flight stream with one JSON
object in it.
"""

from __future__ import annotations

import json
import re
from typing import Any

from .models import (
    ClientPlatform,
    Currency,
    DateType,
    DestinationType,
    Locale,
    Operation,
    Outcome,
    Service,
    SiteGroup,
    Stay,
)

SITE = "https://www.trip.com"
LOCALE, CURRENCY = Locale.EN_US, Currency.USD
IMPERSONATE = "chrome"  # curl_cffi TLS profile: the WAF judges the fingerprint first
# The profiles the client sends its requests as, one a request, each with the headers its
# browser sends (curl_cffi's own). All five were let through by whaleguard on 2026-12-24.
IMPERSONATE_PROFILES = ("chrome", "chrome151", "safari270", "firefox155", "edge101")
LEAD_DAYS = 14  # default stay: two weeks ahead
DEFAULT_PASSES = 3  # list passes per city; one pass gets 93 to 98% of a large city
USELESS_PAGES = 2  # pages in a row that add nothing before a pass ends, should the last page never be flagged
# Measured 2026-12-24 from one IP. About 900 detail-page requests in any 60 seconds were
# followed by HTTP 432 "whaleguard block" for roughly three minutes. At a third of that
# pace the WAF blocked as well, on the 2,102nd request within 7.4 minutes, and thirty
# minutes later it still held. So it counts over a longer window too, of a length that
# was not found out. The defaults stay under both counts.
DEFAULT_REQUESTS_PER_MINUTE = 300  # per endpoint
DEFAULT_WINDOW_SECONDS = 60.0  # the window the first threshold was measured over
DEFAULT_REQUESTS_PER_HOUR = 1500  # per endpoint; the longer count stopped at 2,101 requests
HOUR_SECONDS = 3600.0  # the window the longer count is assumed to be kept over
DEFAULT_CONCURRENCY = 8  # requests in flight; 32 in parallel went through
SOA_PATH = "/restapi/soa2"  # f"{SITE}{SOA_PATH}/<service>/<operation>"
DETAIL_PATH = "/hotels/detail/"
# The detail page is served by both sites and the WAF keeps a separate count for each: on
# 2026-12-24 www.trip.com answered 432 on an IP while hotels.ctrip.com answered 200 with the
# same hotel's page. Requests take the sites in turn, and a refused one tries the next.
DETAIL_SITES = (SITE, "https://hotels.ctrip.com")
DETAIL_MARKER = "hotelDetailResponse"  # name of the object inside the detail page
# Statuses the WAF answers with (432 on the hotel pages; scrapers of other Ctrip
# endpoints report 423, 430 and 431) and the word every such body starts with.
BLOCK_STATUSES = frozenset({403, 423, 429, 430, 431, 432})
BLOCK_MARK = "whaleguard"
FLIGHT_CHUNK = re.compile(r'self\.__next_f\.push\(\[1,("(?:[^"\\]|\\.)*")\]\)')  # Next.js RSC stream
BLOCK_ID = re.compile(r"blockId:\s*([0-9A-Za-z-]+)")
CSV_COLUMNS = ("hotel_id", "name", "phone", "email", "city", "url")


def endpoint(service: Service, operation: Operation) -> str:
    return f"{SITE}{SOA_PATH}/{service.value}/{operation.value}"


def detail_url(hotel_id: int) -> str:
    return f"{SITE}{DETAIL_PATH}?hotelId={hotel_id}"


def head(locale: Locale = LOCALE, currency: Currency = CURRENCY) -> dict[str, str]:
    """The ``head`` block every soa2 body carries; these four are the fields that matter."""
    return {
        "platform": ClientPlatform.PC.value,
        "group": SiteGroup.TRIP.value,
        "locale": locale.value,
        "currency": currency.value,
    }


def destination_in(keyword: str, head: dict[str, str]) -> dict[str, Any]:
    return {"keyword": keyword, "head": head}


def list_in(city_id: int, stay: Stay, index: int, size: int, head: dict[str, str]) -> dict[str, Any]:
    """The list body, with everything the service does not insist on left out."""
    check_in, check_out = stay.compact
    return {
        "date": {
            "dateType": DateType.EXACT_DATES.value,
            "dateInfo": {"checkInDate": check_in, "checkOutDate": check_out},
        },
        "destination": {"type": DestinationType.CITY.value, "geo": {"cityId": city_id}},
        "paging": {"pageIndex": index, "pageSize": size},
        "head": head,
    }


def outcome_of(status: int, text: str) -> Outcome:
    """How a response is to be taken. A normal page never names the WAF; a blocked answer is a few bytes that do."""
    if status in BLOCK_STATUSES or BLOCK_MARK in text[:200].casefold():
        return Outcome.BLOCKED
    if status >= 500:
        return Outcome.TRANSIENT
    return Outcome.OK if status == 200 else Outcome.REJECTED


def block_id_of(text: str) -> str | None:
    """The WAF's reference for one block event, when the answer carries it."""
    match = BLOCK_ID.search(text)
    return match.group(1) if match else None


def flight_object(html: str, marker: str) -> dict[str, Any] | None:
    """The first JSON object assigned to ``marker`` in a Next.js flight stream."""
    chunks = []
    for match in FLIGHT_CHUNK.finditer(html):
        try:
            chunks.append(json.loads(match.group(1)))
        except ValueError:
            continue
    stream = "".join(chunks)
    decoder = json.JSONDecoder()
    at = stream.find(f'"{marker}"')
    while at != -1:
        try:
            value, _ = decoder.raw_decode(stream, stream.find("{", at))
        except ValueError:
            value = None
        if isinstance(value, dict):
            return value
        at = stream.find(f'"{marker}"', at + 1)
    return None
