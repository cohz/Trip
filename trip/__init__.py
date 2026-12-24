"""Trip.com hotel search and contact lookup through the site's own data services.

What it does:

* resolve a city and page through its hotel list: :meth:`AsyncTripClient.iter_hotels`
* read a property's published phone numbers and e-mail: :meth:`AsyncTripClient.contact`
* the same calls, synchronous: :func:`hotels`, :func:`contact`
* list a city over several passes and keep every hotel: :class:`HotelCrawler`
* fill in what is missing, resumably, in one SQLite file: ``python -m trip``

Example::

    import trip

    seoul = trip.find_destination("Seoul")
    for hotel in trip.hotels(seoul)[:3]:  # the whole list; three of them
        print(hotel.name, trip.contact(hotel))
"""

from . import params
from .aio import AsyncTripClient, RateLimiter
from .client import contact, find_destination, hotels
from .crawler import CrawlConfig, CrawlReport, HotelCrawler, backoff_delay
from .errors import TripBlockedError, TripError, TripRejectedError
from .models import (
    CityStats,
    Contact,
    Currency,
    Destination,
    Hotel,
    HotelPage,
    Locale,
    Outcome,
    Stay,
    StopReason,
)
from .store import HotelStore

__version__ = "0.1.0"

__all__ = [
    "AsyncTripClient",
    "CityStats",
    "Contact",
    "CrawlConfig",
    "CrawlReport",
    "Currency",
    "Destination",
    "Hotel",
    "HotelCrawler",
    "HotelPage",
    "HotelStore",
    "Locale",
    "Outcome",
    "RateLimiter",
    "Stay",
    "StopReason",
    "TripBlockedError",
    "TripError",
    "TripRejectedError",
    "backoff_delay",
    "contact",
    "find_destination",
    "hotels",
    "params",
]
