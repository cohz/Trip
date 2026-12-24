"""Typed values shared by the client and the crawler."""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from enum import Enum, IntEnum
from typing import Any

from .errors import TripError


class Locale(str, Enum):
    """``head.locale``; it also picks the language hotel names come back in."""

    EN_US = "en-US"
    KO_KR = "ko-KR"
    JA_JP = "ja-JP"
    ZH_CN = "zh-CN"


class Currency(str, Enum):
    """``head.currency``."""

    USD = "USD"
    KRW = "KRW"
    EUR = "EUR"
    JPY = "JPY"
    CNY = "CNY"


class Service(IntEnum):
    """soa2 service number: first half of an endpoint path."""

    DESTINATION = 18416
    HOTEL = 34951


class Operation(str, Enum):
    """soa2 operation name: second half of an endpoint path."""

    GLOBAL_HOTEL_SEARCH = "getTripGlobalHotelSearch"
    FETCH_META_LIST = "fetchMetaList"


class Surface(str, Enum):
    """Endpoints the WAF counts separately."""

    LIST = "list"
    DETAIL = "detail"


class ClientPlatform(str, Enum):
    PC = "PC"  # head.platform: any other value is rejected


class SiteGroup(str, Enum):
    TRIP = "trip"  # head.group: any other value is rejected


class DateType(IntEnum):
    EXACT_DATES = 1  # date.dateType: check-in and check-out are given


class DestinationType(IntEnum):
    CITY = 1  # destination.type: the geo block names a hotel city


class SuggestionKind(str, Enum):
    CITY = "City"  # `type` of the suggestion that carries a hotel city id


class Outcome(str, Enum):
    OK = "ok"
    TRANSIENT = "transient"  # 5xx or the network: worth another try
    BLOCKED = "blocked"  # the WAF; see ``params.BLOCK_STATUSES``
    REJECTED = "rejected"  # any other 4xx: the request itself is not accepted


class StopReason(str, Enum):
    COMPLETE = "complete"
    INCOMPLETE = "incomplete"  # some items failed: run again to retry them
    REQUEST_LIMIT = "request_limit"
    BLOCKED = "blocked"
    ERRORS = "errors"


@dataclass(frozen=True, slots=True)
class Stay:
    """Check-in and check-out dates; the list service takes them as ``YYYYMMDD``."""

    check_in: date
    check_out: date

    def __post_init__(self) -> None:
        if self.check_out <= self.check_in:
            raise ValueError("check_out must be after check_in")

    @classmethod
    def ahead(cls, days: int, nights: int = 1) -> Stay:
        """A stay starting ``days`` from today for ``nights`` nights."""
        check_in = datetime.now(UTC).date() + timedelta(days=days)
        return cls(check_in, check_in + timedelta(days=nights))

    @property
    def compact(self) -> tuple[str, str]:
        """(check-in, check-out) in the form the list service takes."""
        return self.check_in.strftime("%Y%m%d"), self.check_out.strftime("%Y%m%d")


@dataclass(frozen=True, slots=True)
class Destination:
    city_id: int
    name: str
    country_id: int | None = None
    matched: bool = True  # False when Trip.com matched the term only loosely

    @classmethod
    def from_api(cls, payload: Mapping[str, Any], keyword: str) -> Destination:
        """Parse a destination search; ``TripError`` when it names no city.

        The service matches loosely, so among its city suggestions the first whose
        name contains ``keyword`` wins; otherwise the first one is taken.
        """
        suggestions = payload.get("responseList") or []
        cities = [
            s for s in suggestions
            if s.get("type") == SuggestionKind.CITY.value and str(s.get("id", "")).isdigit()
        ]
        if not cities:
            kinds = ", ".join(sorted({str(s.get("type")) for s in suggestions})) or "nothing"
            raise TripError(f"{keyword!r} resolves to no city on Trip.com (suggested: {kinds})")
        term = keyword.casefold()

        def name_of(suggestion: Mapping[str, Any]) -> str:
            return str(suggestion.get("name") or "").casefold()

        city = next((c for c in cities if term in name_of(c)), cities[0])
        return cls(int(city["id"]), str(city.get("name") or keyword), city.get("countryId"),
                   matched=term in name_of(city))


@dataclass(frozen=True, slots=True)
class Hotel:
    hotel_id: int
    name: str
    city_id: int | None = None

    @classmethod
    def from_api(cls, item: Mapping[str, Any], city_id: int | None = None) -> Hotel | None:
        """Parse a ``hotelList`` entry; ``None`` if it carries no usable id."""
        info = item.get("hotelInfo") or {}
        hotel_id = (info.get("summary") or {}).get("hotelId", "")
        if not str(hotel_id).isdigit():
            return None
        names = info.get("nameInfo") or {}
        name = names.get("name") or names.get("enName") or next(iter(names.get("names") or []), str(hotel_id))
        return cls(int(hotel_id), str(name), city_id)


@dataclass(frozen=True, slots=True)
class Contact:
    """What a property publishes on Trip.com: its phone numbers and e-mail."""

    phones: tuple[str, ...] = ()
    email: str | None = None

    @classmethod
    def from_api(cls, detail: Mapping[str, Any]) -> Contact:
        info = detail.get("hotelDescriptionInfo") or {}
        phones = tuple(
            str(t["show"]) for t in info.get("tels") or [] if isinstance(t, Mapping) and t.get("show")
        )
        return cls(phones, info.get("email") or None)

    def as_json(self) -> str:
        return json.dumps({"phones": list(self.phones), "email": self.email}, ensure_ascii=False)

    @classmethod
    def from_json(cls, text: str) -> Contact:
        data = json.loads(text)
        return cls(tuple(data.get("phones") or []), data.get("email"))


@dataclass(frozen=True, slots=True)
class HotelPage:
    """One page of a city's hotel list."""

    index: int
    size: int
    hotels: tuple[Hotel, ...]
    total: int | None  # hotels the city has, as the service counts them: a claim
    is_last: bool

    @classmethod
    def from_api(cls, index: int, size: int, payload: Mapping[str, Any], city_id: int) -> HotelPage:
        data = payload.get("data") or {}
        extra = data.get("hotelListAddtionInfo") or {}
        hotels = tuple(
            hotel for item in data.get("hotelList") or []
            if (hotel := Hotel.from_api(item, city_id)) is not None
        )
        return cls(index, size, hotels, extra.get("hotelTotalCount"), bool(extra.get("isLastPage")))


@dataclass(frozen=True, slots=True)
class CityStats:
    """What the store holds for one city, and what is still missing."""

    city_id: int
    name: str
    hotels: int  # distinct hotels ever listed
    contacts: int  # hotels whose contact was read
    failed: int  # hotels whose contact could not be read: retried on the next run
    reported_total: int | None  # what the list service says the city has
    passes: int  # list passes done
    list_error: str | None = None

    @property
    def pending(self) -> int:
        """Hotels listed but never asked for their contact."""
        return self.hotels - self.contacts - self.failed

    @property
    def gap(self) -> int | None:
        """Hotels the service reports for the city but that no pass has listed."""
        if self.reported_total is None:
            return None
        return max(self.reported_total - self.hotels, 0)
