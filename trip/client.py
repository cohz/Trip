"""Sync one-shot calls over the asyncio client, for a handful of requests.

Each call opens a connection of its own. For a whole city use :class:`HotelCrawler`.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from typing import Any, TypeVar

from . import params
from .aio import AsyncTripClient
from .models import Contact, Destination, Hotel, Stay

T = TypeVar("T")


def _one(call: Callable[[AsyncTripClient], Awaitable[T]], options: dict[str, Any]) -> T:
    with asyncio.Runner() as runner:

        async def go() -> T:
            async with AsyncTripClient(**options) as client:
                return await call(client)

        return runner.run(go())


def find_destination(keyword: str, **options: Any) -> Destination:
    """See :meth:`AsyncTripClient.find_destination`."""
    return _one(lambda client: client.find_destination(keyword), options)


def hotels(city: Destination | str, *, max_pages: int | None = None, **options: Any) -> list[Hotel]:
    """One pass over the city's list, two weeks ahead; see :meth:`AsyncTripClient.iter_hotels`."""

    async def read(client: AsyncTripClient) -> list[Hotel]:
        destination = city if isinstance(city, Destination) else await client.find_destination(city)
        stay = Stay.ahead(params.LEAD_DAYS)
        return [hotel async for hotel in client.iter_hotels(destination, stay, max_pages=max_pages)]

    return _one(read, options)


def contact(hotel: Hotel | int, **options: Any) -> Contact | None:
    """See :meth:`AsyncTripClient.contact`."""
    return _one(lambda client: client.contact(hotel), options)
