"""Collect every listed hotel of a city, then the contact of each.

One pass over a city's list does not hand over the whole city: the service re-orders
a share of the list on every request, so pages overlap and some hotels are skipped.
The crawler lists a city up to ``CrawlConfig.passes`` times -- a pass that adds
nothing ends them early -- keeps every hotel it has ever seen, and reports the gap
to the total the service claims.
"""

from __future__ import annotations

import asyncio
import random
from collections.abc import Awaitable, Callable, Iterator
from dataclasses import dataclass, field
from math import ceil
from typing import TypeVar

from . import params
from .aio import AsyncTripClient
from .errors import TripBlockedError, TripError, TripRejectedError
from .models import Contact, Destination, Hotel, HotelPage, Stay, StopReason
from .store import HotelStore

T = TypeVar("T")

# Blocks and transient errors back off exponentially, but smoothly: the wait is
# capped so it never runs away, and jittered so retries do not move in lockstep.
MAX_BACKOFF_S = 300.0  # a block lasted roughly three minutes; the pause must reach that
BACKOFF_JITTER = 0.25  # +/- this fraction of random spread
BLOCK_PAUSE_S = 120.0  # first pause after a blocked request: two minutes, then four, then five each
BLOCK_RATE_FACTOR = 0.5  # a run that was blocked goes on at this share of its rate, ...
RECOVER_AFTER_S = 600.0  # ten minutes without a block earn some of the rate back, ...
RECOVER_FACTOR = 1.25  # ... this much a time, never above what the client started with
MIN_REQUESTS_PER_MINUTE = 30  # ... but not below this
MIN_REQUESTS_PER_HOUR = 120
FLUSH_EVERY = 25  # hotels kept in memory before they are written: about a page, so the progress line keeps up


def backoff_delay(base: float, attempt: int) -> float:
    """A capped, jittered exponential backoff -- not a bare ``base * 2**attempt``."""
    capped = min(base * 2**attempt, MAX_BACKOFF_S)
    return capped * (1 + random.uniform(-BACKOFF_JITTER, BACKOFF_JITTER))


@dataclass(frozen=True, slots=True)
class CrawlConfig:
    passes: int = params.DEFAULT_PASSES  # list passes per city
    max_pages: int | None = None  # pages per pass; None reads to the last page
    page_size: int | None = None  # None looks up the largest size the service accepts
    stay: Stay = field(default_factory=lambda: Stay.ahead(params.LEAD_DAYS))
    max_requests: int | None = None  # per stage; None means no limit
    retries: int = 3  # per request, for errors other than blocks
    backoff_s: float = 2.0
    block_pause_s: float = BLOCK_PAUSE_S
    max_blocks_in_a_row: int = 5
    recover_after_s: float = RECOVER_AFTER_S
    max_failures_in_a_row: int = 10
    min_requests_per_minute: int = MIN_REQUESTS_PER_MINUTE
    min_requests_per_hour: int = MIN_REQUESTS_PER_HOUR

    def __post_init__(self) -> None:
        if self.passes < 1:
            raise ValueError("passes must be >= 1")
        for name in ("max_pages", "page_size", "max_requests"):
            value = getattr(self, name)
            if value is not None and value < 1:
                raise ValueError(f"{name} must be >= 1")


@dataclass(frozen=True, slots=True)
class CrawlReport:
    reason: StopReason
    requests: int
    hotels: int  # distinct hotels in the store
    contacts: int  # whose contact was read
    failed: int  # whose contact could not be read
    gap: int  # hotels the service reports that no pass has listed


class CrawlerEvents:
    """What the crawler reports as it goes. Override what you need."""

    def on_progress(self, report: CrawlReport) -> None: ...

    def on_hotel(self, hotel: Hotel) -> None: ...

    def on_contact(self, hotel: Hotel, contact: Contact) -> None: ...

    def on_failure(self, what: str, error: TripError) -> None: ...

    def on_block(self, error: TripBlockedError, pause_s: float, stopping: bool) -> None: ...

    def on_retry(self, error: TripError, wait_s: float) -> None: ...

    def on_recover(self, per_minute: int, per_hour: int) -> None: ...


class CrawlStopped(TripError):
    """Raised by :meth:`HotelCrawler.send` once the crawl is over: blocked for good, or out of requests."""

    def __init__(self, reason: StopReason) -> None:
        super().__init__(f"crawl stopped: {reason.value}")
        self.reason = reason


class HotelCrawler:
    """Runs the crawl stored in ``store``; call again to resume it.

    When the WAF blocks requests, all work pauses with growing delays and the run
    continues more slowly, speeding up again step by step while no block returns; it
    stops if that does not help. A pipeline of your own
    gets the same by sending every request through :meth:`send`.
    """

    def __init__(
        self,
        client: AsyncTripClient,
        store: HotelStore | None = None,
        config: CrawlConfig | None = None,
        events: CrawlerEvents | None = None,
    ) -> None:
        """``store`` may be left out by a pipeline of its own, which sends through :meth:`send` only."""
        self._client = client
        # Without a store nothing is written: that is a pipeline of your own, which only sends through send()
        self._store = store if store is not None else HotelStore(":memory:")
        self._has_store = store is not None
        self._config = config or CrawlConfig()
        self._events = events or CrawlerEvents()
        # Kept from one stage to the next, as the client keeps the rate it was slowed down to
        self._full_rate: tuple[int, int] | None = None  # a minute and an hour, before the first block
        self._recover_at = 0.0
        self._reset()

    def _reset(self) -> None:
        self._stop: StopReason | None = None
        self._requests = 0
        self._blocks = 0
        self._failures = 0  # in a row
        self._any_failed = False
        self._resume_at = 0.0
        self._round = 0  # counts the pauses set so far; a request carries the number it went out under
        self._city_id: int | None = None

    # ---------------------------------------------------------------- public API
    async def crawl(self, city: Destination | str) -> CrawlReport:
        """List the hotels of ``city`` and store them.

        Listing is resumed where an earlier run stopped: passes already done are not
        repeated, so running again with a higher ``passes`` tops the list up.
        """
        self._need_store()
        self._reset()
        destination: Destination
        if isinstance(city, Destination):
            destination = city
        else:
            try:
                destination = await self.send(lambda: self._client.find_destination(city))
            except CrawlStopped:
                return self._report()
        self._city_id = destination.city_id
        self._store.upsert_city(destination)

        def jobs() -> Iterator[Awaitable[None] | None]:
            yield self._list_city(destination)
            while True:
                yield None

        return await self._run(jobs())

    async def fetch_contacts(self, city_id: int | None = None, limit: int | None = None) -> CrawlReport:
        """Read the contact of every stored hotel that has none yet, at most ``limit`` this run.

        Hotels whose contact failed before are among them.
        """
        self._need_store()
        self._reset()
        self._city_id = city_id

        def jobs() -> Iterator[Awaitable[None] | None]:
            after, left = 0, limit
            while left is None or left > 0:
                hotels = self._store.hotels_without_contact(city_id, after=after)
                if not hotels:
                    break
                for hotel in hotels:
                    if left is not None and left <= 0:
                        break
                    yield self._fetch_contact(hotel)
                    left = left if left is None else left - 1
                after = hotels[-1].hotel_id
            while True:
                yield None

        return await self._run(jobs())

    # ----------------------------------------------------------------- scheduling
    async def _run(self, jobs: Iterator[Awaitable[None] | None]) -> CrawlReport:
        """Run jobs concurrently. ``None`` means nothing is queued right now."""
        tasks: set[asyncio.Future[None]] = set()
        try:
            while True:
                while self._stop is None and len(tasks) < self._client.concurrency:
                    job = next(jobs)
                    if job is None:
                        break
                    tasks.add(asyncio.ensure_future(job))
                if not tasks:
                    break
                done, tasks = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
                for task in done:
                    task.result()  # surface bugs instead of hiding them
                self._events.on_progress(self._report())
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
        return self._report()

    def _need_store(self) -> None:
        if not self._has_store:
            raise ValueError("crawl() and fetch_contacts() need a store; send() does not")

    def _report(self) -> CrawlReport:
        finished = StopReason.INCOMPLETE if self._any_failed else StopReason.COMPLETE
        stats = self._store.stats(self._city_id)
        return CrawlReport(
            reason=self._stop or finished,
            requests=self._requests,
            hotels=sum(s.hotels for s in stats),
            contacts=sum(s.contacts for s in stats),
            failed=sum(s.failed for s in stats),
            gap=sum(s.gap or 0 for s in stats),
        )

    async def send(self, request: Callable[[], Awaitable[T]]) -> T:
        """Send one request with pausing, retries and the request limit.

        Every request of :meth:`crawl` and :meth:`fetch_contacts` goes through here. A pipeline of
        your own gets the same by passing it as ``send`` to :meth:`AsyncTripClient.iter_hotels` and
        wrapping its own calls in it. Raises :class:`CrawlStopped` once the crawl is over.
        """
        loop = asyncio.get_running_loop()
        errors = 0
        while True:
            while (delay := self._resume_at - loop.time()) > 0 and self._stop is None:
                await asyncio.sleep(delay)
            limit = self._config.max_requests
            if self._stop is None and limit is not None and self._requests >= limit:
                self._stop = StopReason.REQUEST_LIMIT
            if self._stop is not None:
                raise CrawlStopped(self._stop)
            self._requests += 1
            released_in = self._round
            try:
                result = await request()
            except TripRejectedError:
                raise  # the service refused this very request; the same one would be refused again
            except TripBlockedError as exc:
                self._blocked(exc, released_in)
            except TripError as exc:
                errors += 1
                if errors > self._config.retries:
                    raise
                wait = backoff_delay(self._config.backoff_s, errors - 1)
                self._events.on_retry(exc, wait)
                await asyncio.sleep(wait)
            else:
                self._blocks = 0
                self._speed_up()
                return result

    def _blocked(self, error: TripBlockedError, released_in: int) -> None:
        """Note a refused request and set the pause; :meth:`send` loops back and waits for it."""
        loop = asyncio.get_running_loop()
        if released_in < self._round:
            return  # it went out before the pause it ran into was set: the same block, not a further one
        self._round += 1
        self._blocks += 1
        self._recover_at = loop.time() + self._config.recover_after_s  # any refusal restarts the wait
        identities = self._client.identity_count
        if self._blocks % identities:
            # The next request goes out as the next fingerprint or proxy: no pause for that one.
            self._events.on_block(error, 0.0, False)
            return
        cycles = self._blocks // identities  # a round through every identity, all of them refused
        if cycles == 1:
            self._slow_down()  # once a block, not once a refused request
        pause = backoff_delay(self._config.block_pause_s, cycles - 1)
        self._resume_at = max(self._resume_at, loop.time() + pause)
        self._recover_at = self._resume_at + self._config.recover_after_s
        stopping = cycles >= self._config.max_blocks_in_a_row
        if stopping:
            self._stop = StopReason.BLOCKED
        self._events.on_block(error, pause, stopping)

    def _slow_down(self) -> None:
        """A block means the budget was above what the WAF takes from this IP now."""
        client = self._client
        if self._full_rate is None:
            self._full_rate = client.requests_per_minute, client.requests_per_hour
        minute = max(int(client.requests_per_minute * BLOCK_RATE_FACTOR),
                     self._config.min_requests_per_minute)
        hour = max(int(client.requests_per_hour * BLOCK_RATE_FACTOR), self._config.min_requests_per_hour)
        if minute < client.requests_per_minute or hour < client.requests_per_hour:
            client.set_requests_per_minute(minute)
            client.set_requests_per_hour(hour)

    def _speed_up(self) -> None:
        """Undo a slow-down one step at a time, each after a stretch without a block."""
        now = asyncio.get_running_loop().time()
        if self._full_rate is None or now < self._recover_at:
            return
        client = self._client
        full_minute, full_hour = self._full_rate
        minute = min(ceil(client.requests_per_minute * RECOVER_FACTOR), full_minute)
        hour = min(ceil(client.requests_per_hour * RECOVER_FACTOR), full_hour)
        client.set_requests_per_minute(minute)
        client.set_requests_per_hour(hour)
        self._recover_at = now + self._config.recover_after_s
        if (minute, hour) == self._full_rate:
            self._full_rate = None
        self._events.on_recover(minute, hour)

    def _count_failure(self) -> None:
        self._any_failed = True
        self._failures += 1
        if self._failures >= self._config.max_failures_in_a_row and not self._stop:
            self._stop = StopReason.ERRORS

    # ------------------------------------------------------------------------ jobs
    async def _list_city(self, city: Destination) -> None:
        try:
            await self._read_passes(city)
        except CrawlStopped:
            pass
        except TripError as exc:
            self._store.fail_city(city.city_id, str(exc))
            self._events.on_failure(f"the list of {city.name}", exc)
            self._count_failure()
        except BaseException:  # cancelled: the passes done so far stay done
            raise

    async def _read_passes(self, city: Destination) -> None:
        city_id, stay = city.city_id, self._config.stay
        remaining = max(self._config.passes - self._store.passes_done(city_id), 0)
        size = self._config.page_size
        if size is None and remaining:  # looked up once a run, not once a pass
            size = await self._client.max_page_size(city, stay, send=self.send)
        for _ in range(remaining):
            buffered: list[Hotel] = []
            added = 0
            try:
                async for hotel in self._client.iter_hotels(
                    city, stay, max_pages=self._config.max_pages, page_size=size, send=self.send,
                    on_page=lambda page: self._note_total(city_id, page),
                ):
                    added += 1
                    buffered.append(hotel)
                    self._events.on_hotel(hotel)
                    if len(buffered) >= FLUSH_EVERY:
                        self._store.save_hotels(city_id, buffered)
                        buffered = []
            finally:
                self._store.save_hotels(city_id, buffered)
            self._store.finish_pass(city_id)
            if added == 0:  # the service hid nothing new: another pass would not either
                return

    def _note_total(self, city_id: int, page: HotelPage) -> None:
        if page.total is not None and page.total != self._store.reported_total(city_id):
            self._store.note_total(city_id, page.total)
        self._events.on_progress(self._report())  # one job lists the whole city: report from inside it

    async def _fetch_contact(self, hotel: Hotel) -> None:
        try:
            contact = await self.send(lambda: self._client.contact(hotel))
            if contact is None:
                raise TripError("no hotel data on the page")
        except CrawlStopped:
            pass
        except TripError as exc:
            self._store.fail_contact(hotel.hotel_id, str(exc))
            self._events.on_failure(f"the contact of {hotel.name}", exc)
            self._count_failure()
        else:
            self._store.save_contact(hotel.hotel_id, contact)
            self._failures = 0
            self._events.on_contact(hotel, contact)
