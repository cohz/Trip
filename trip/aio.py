"""asyncio client: rate limited per endpoint, with reused connections.

The one dependency is curl_cffi: its ``AsyncSession`` speaks Chrome's TLS, and the
WAF turns a plain client away on the fingerprint alone. ``concurrency`` is the
number of requests in flight; ``requests_per_minute`` bounds each endpoint over
a sliding minute, as the WAF counts, and ``requests_per_hour`` over an hour: the
minute's requests go at once, the rest of the hour's one by one.
"""

from __future__ import annotations

import asyncio
import inspect
import time
from collections import deque
from collections.abc import AsyncGenerator, Awaitable, Callable, Sequence
from contextlib import aclosing
from dataclasses import dataclass
from math import ceil
from typing import Literal, Protocol, Self, TypeVar

from curl_cffi.requests import AsyncSession, Response
from curl_cffi.requests.exceptions import RequestException

from . import params
from .errors import TripBlockedError, TripError, TripRejectedError
from .models import (
    Contact,
    Currency,
    Destination,
    Hotel,
    HotelPage,
    Locale,
    Operation,
    Outcome,
    Service,
    Stay,
    Surface,
)

T = TypeVar("T")
Method = Literal["GET", "POST"]


@dataclass(frozen=True, slots=True)
class Identity:
    """What one request goes out as: a TLS profile and an exit proxy (None: straight from this address)."""

    impersonate: str
    proxy: str | None = None


class Send(Protocol[T]):
    """How a caller may wrap every single request. The crawler adds pausing and retries."""

    def __call__(self, request: Callable[[], Awaitable[T]], /) -> Awaitable[T]: ...


async def _direct(request: Callable[[], Awaitable[T]]) -> T:
    return await request()


class RateLimiter:
    """Lets at most ``limit`` requests through in any ``window`` seconds.

    The WAF counts per endpoint over a minute, so even spacing would be the wrong
    shape: it lets a quiet minute be followed by a burst.
    """

    def __init__(self, limit: int, window: float) -> None:
        if limit < 1:
            raise ValueError("limit must be >= 1")
        if window <= 0:
            raise ValueError("window must be > 0")
        self._limit, self._window = limit, window
        self._sent: deque[float] = deque()
        self._lock = asyncio.Lock()

    @property
    def limit(self) -> int:
        return self._limit

    @limit.setter
    def limit(self, value: int) -> None:
        if value < 1:
            raise ValueError("limit must be >= 1")
        self._limit = value

    async def wait(self) -> None:
        while True:
            async with self._lock:
                now = time.monotonic()
                while self._sent and now - self._sent[0] >= self._window:
                    self._sent.popleft()
                if len(self._sent) < self._limit:
                    self._sent.append(now)
                    return
                delay = self._window - (now - self._sent[0])
            await asyncio.sleep(delay)


class TokenBucket:
    """Lets ``capacity`` requests through at once, then one every ``1 / refill`` seconds, in order.

    A sliding window would let an hour's budget go in five minutes and then hold for
    fifty-five. Over the hour this admits no more, and it never goes quiet.
    """

    def __init__(self, capacity: int, refill: float) -> None:
        if capacity < 1:
            raise ValueError("capacity must be >= 1")
        if refill <= 0:
            raise ValueError("refill must be > 0")
        self._capacity = capacity
        self._refill = refill  # tokens a second
        self._tokens = float(capacity)
        self._updated = time.monotonic()
        self._lock = asyncio.Lock()

    @property
    def capacity(self) -> int:
        return self._capacity

    @capacity.setter
    def capacity(self, value: int) -> None:
        if value < 1:
            raise ValueError("capacity must be >= 1")
        self._capacity = value
        self._tokens = min(self._tokens, float(value))

    @property
    def refill(self) -> float:
        return self._refill

    @refill.setter
    def refill(self, value: float) -> None:
        if value <= 0:
            raise ValueError("refill must be > 0")
        self._refill = value

    async def wait(self) -> None:
        async with self._lock:
            now = time.monotonic()
            self._tokens = min(float(self._capacity), self._tokens + (now - self._updated) * self._refill)
            self._updated = now
            self._tokens -= 1  # below zero: a reservation for the next token, taken in order
            ready = self._updated - self._tokens / self._refill
        if (delay := ready - time.monotonic()) > 0:
            await asyncio.sleep(delay)


class AsyncTripClient:
    """Rate-limited client of the hotel list and detail data.

    Example::

        async with AsyncTripClient() as client:
            seoul = await client.find_destination("Seoul")
            async for hotel in client.iter_hotels(seoul, Stay.ahead(14)):
                print(hotel.name, (await client.contact(hotel)).email)
    """

    def __init__(
        self,
        *,
        concurrency: int = params.DEFAULT_CONCURRENCY,
        requests_per_minute: int = params.DEFAULT_REQUESTS_PER_MINUTE,
        window_seconds: float = params.DEFAULT_WINDOW_SECONDS,
        requests_per_hour: int = params.DEFAULT_REQUESTS_PER_HOUR,
        hour_seconds: float = params.HOUR_SECONDS,
        timeout: float = 60.0,
        locale: Locale = params.LOCALE,
        currency: Currency = params.CURRENCY,
        fingerprints: Sequence[str] | None = None,
        proxies: Sequence[str] | None = None,
        session: AsyncSession | None = None,
    ) -> None:
        if concurrency < 1:
            raise ValueError("concurrency must be >= 1")
        if requests_per_hour <= requests_per_minute:
            raise ValueError("requests_per_hour must be above requests_per_minute: the first minute goes at once")
        self.concurrency = concurrency
        self._hour_seconds = hour_seconds
        self.request_count = 0
        self._timeout = timeout
        self._head = params.head(locale, currency)
        self._minute = {
            surface: RateLimiter(requests_per_minute, window_seconds) for surface in Surface
        }
        # The hour: the minute's requests at once, then the rest of the hour's, one by one.
        refill = (requests_per_hour - requests_per_minute) / hour_seconds
        self._hour = {surface: TokenBucket(requests_per_minute, refill) for surface in Surface}
        self._gate = asyncio.Semaphore(concurrency)
        self._session: AsyncSession = (
            session if session is not None
            else AsyncSession(impersonate=params.IMPERSONATE, max_clients=concurrency)
        )
        self._own_session = session is None
        # One request in turn goes out as each profile, through each proxy: the fingerprints the
        # WAF lets through, and one address after another. A block on one identity moves the next
        # request to the next identity at once.
        profiles = tuple(fingerprints) if fingerprints else params.IMPERSONATE_PROFILES
        routes: tuple[str | None, ...] = tuple(proxies) if proxies else (None,)
        self._identities = tuple(Identity(profile, route) for route in routes for profile in profiles)
        self._next_identity = 0
        self._detail_sites = params.DETAIL_SITES
        self._next_detail_site = 0

    @property
    def identity_count(self) -> int:
        return len(self._identities)

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        if self._own_session:
            closing = self._session.close()  # a coroutine in current curl_cffi, a plain call in older ones
            if inspect.isawaitable(closing):
                await closing

    @property
    def requests_per_minute(self) -> int:
        return self._minute[Surface.DETAIL].limit

    @property
    def requests_per_hour(self) -> int:
        bucket = self._hour[Surface.DETAIL]
        return self.requests_per_minute + round(bucket.refill * self._hour_seconds)

    def set_requests_per_minute(self, limit: int) -> None:
        """Give every endpoint the same budget; a run that was blocked lowers it."""
        for limiter in self._minute.values():
            limiter.limit = limit
        for bucket in self._hour.values():
            bucket.capacity = limit

    def set_requests_per_hour(self, limit: int) -> None:
        """The same: an hour's count, of which the minute's requests go at once."""
        if limit <= self.requests_per_minute:
            raise ValueError("requests_per_hour must be above requests_per_minute")
        for bucket in self._hour.values():
            bucket.refill = (limit - self.requests_per_minute) / self._hour_seconds

    # ----------------------------------------------------------------- requests

    async def _request(self, surface: Surface, method: Method, url: str, **request: object) -> Response:
        """Send exactly one request, rate limited; raises on anything but a clean 200."""
        # The budgets are waited for outside the gate: a task held for a minute must not keep
        # a place in flight from the other endpoint.
        await self._hour[surface].wait()
        await self._minute[surface].wait()
        identity = self._identities[self._next_identity]
        self._next_identity = (self._next_identity + 1) % len(self._identities)
        async with self._gate:  # bounds what is in flight
            self.request_count += 1
            try:
                response = await self._session.request(
                    method, url, timeout=self._timeout,
                    impersonate=identity.impersonate,  # type: ignore[arg-type]
                    proxy=identity.proxy, **request  # type: ignore[arg-type]
                )
            except RequestException as exc:
                raise TripError(f"request to {params.SITE} failed: {exc!r}") from exc
        text = response.text
        outcome = params.outcome_of(response.status_code, text)
        match outcome:
            case Outcome.OK:
                return response
            case Outcome.BLOCKED:
                raise TripBlockedError(
                    response.status_code, " ".join(text.split())[:120], params.block_id_of(text)
                )
            case Outcome.REJECTED:
                raise TripRejectedError(response.status_code, f"{method} {url}: {text[:160]!r}")
            case Outcome.TRANSIENT:
                raise TripError(f"HTTP {response.status_code} for {method} {url}")

    # --------------------------------------------------------------------- list

    async def find_destination(self, keyword: str) -> Destination:
        """The hotel city a search term resolves to; see :meth:`Destination.from_api`."""
        response = await self._request(
            Surface.LIST, "POST", params.endpoint(Service.DESTINATION, Operation.GLOBAL_HOTEL_SEARCH),
            json=params.destination_in(keyword, self._head),
        )
        return Destination.from_api(response.json(), keyword)

    async def list_page(self, destination: Destination, stay: Stay, index: int, size: int) -> HotelPage:
        """Page ``index`` of the city's hotel list, at ``size`` hotels a page."""
        response = await self._request(
            Surface.LIST, "POST", params.endpoint(Service.HOTEL, Operation.FETCH_META_LIST),
            json=params.list_in(destination.city_id, stay, index, size, self._head),
        )
        return HotelPage.from_api(index, size, response.json(), destination.city_id)

    async def _page(
        self, destination: Destination, stay: Stay, index: int, size: int, send: Send
    ) -> HotelPage:
        """One page request through ``send``."""
        return await send(lambda: self.list_page(destination, stay, index, size))

    async def max_page_size(
        self, destination: Destination, stay: Stay, *, send: Send | None = None
    ) -> int:
        """Largest pageSize the list service accepts right now; it answers 400 above its cap."""
        send = send or _direct
        accepted, rejected = 1, None
        size = 8
        while rejected is None and size <= 1024:
            page = await self._probe_size(destination, stay, size, send)
            if page is None:
                rejected = size
            elif page.is_last:  # the whole list already fits: no cap in sight
                return size
            else:
                accepted, size = size, size * 2
        while rejected is not None and rejected - accepted > 1:
            middle = (accepted + rejected) // 2
            if await self._probe_size(destination, stay, middle, send) is None:
                rejected = middle
            else:
                accepted = middle
        return accepted

    async def _probe_size(
        self, destination: Destination, stay: Stay, size: int, send: Send
    ) -> HotelPage | None:
        """Page 1 at ``size``, or None when the service rejects that page size."""
        try:
            return await self._page(destination, stay, 1, size, send)
        except TripRejectedError as exc:
            if exc.status == 400:
                return None
            raise

    async def iter_hotels(
        self,
        destination: Destination,
        stay: Stay,
        *,
        max_pages: int | None = None,
        page_size: int | None = None,
        send: Send | None = None,
        on_page: Callable[[HotelPage], None] | None = None,
    ) -> AsyncGenerator[Hotel, None]:
        """Hotels of one pass over the list, each id once.

        Pages overlap when the service re-ranks between requests, so a page that adds
        nothing is not the end; the last page is, or an empty one, or two barren
        pages in a row for a service that flags neither.
        """
        send = send or _direct
        size = page_size or await self.max_page_size(destination, stay, send=send)
        seen: set[int] = set()
        barren = 0
        async with aclosing(self._pages(destination, stay, size, max_pages, send)) as pages:
            async for page in pages:
                if on_page is not None:
                    on_page(page)
                fresh = [hotel for hotel in page.hotels if hotel.hotel_id not in seen]
                seen.update(hotel.hotel_id for hotel in fresh)
                for hotel in fresh:
                    yield hotel
                barren = barren + 1 if not fresh else 0
                if page.is_last or not page.hotels or barren >= params.USELESS_PAGES:
                    return

    async def _pages(
        self,
        destination: Destination,
        stay: Stay,
        size: int,
        max_pages: int | None,
        send: Send,
    ) -> AsyncGenerator[HotelPage, None]:
        """Pages in index order: the first on its own, the rest requested concurrently.

        The first page says how many hotels the city has, which is enough to plan the others.
        """
        first = await self._page(destination, stay, 1, size, send)
        yield first
        planned = 1
        if max_pages is not None:
            planned = max_pages
        elif first.total and not first.is_last:
            planned = ceil(first.total / size) + 1

        async def fetch(index: int) -> HotelPage:
            return await self._page(destination, stay, index, size, send)

        tasks: list[asyncio.Task[HotelPage]] = []
        if planned > 1:
            tasks = [asyncio.create_task(fetch(index)) for index in range(2, planned + 1)]
            try:
                for task in tasks:
                    yield await task
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
        if max_pages is None:  # the plan can run short when the list is longer than reported
            index = planned + 1
            while True:
                yield await fetch(index)
                index += 1

    # ------------------------------------------------------------------- detail

    async def contact(self, hotel: Hotel | int) -> Contact | None:
        """The property's published phone numbers and e-mail; None when its page carries no data.

        The detail sites are taken in turn; a site that refuses (432) hands the request to the next.
        """
        hotel_id = hotel.hotel_id if isinstance(hotel, Hotel) else hotel
        sites = self._detail_sites
        start = self._next_detail_site % len(sites)
        self._next_detail_site = (start + 1) % len(sites)
        refused: TripBlockedError | None = None
        for site in sites[start:] + sites[:start]:
            try:
                response = await self._request(
                    Surface.DETAIL, "GET", site + params.DETAIL_PATH, params={"hotelId": hotel_id}
                )
            except TripBlockedError as exc:
                refused = exc  # the other site keeps its own count: try it
                continue
            detail = params.flight_object(response.text, params.DETAIL_MARKER)
            return Contact.from_api(detail) if detail is not None else None
        assert refused is not None
        raise refused
