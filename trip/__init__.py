"""Trip.com hotel search and contact lookup through the site's own data services.

What it does:

* resolve a city and page through its hotel list: :meth:`AsyncTripClient.iter_hotels`
* read a property's published phone numbers and e-mail: :meth:`AsyncTripClient.contact`
* the same calls, synchronous: :func:`hotels`, :func:`contact`
* list a city over several passes and keep every hotel: :class:`HotelCrawler`
* follow a crawl as it goes, and print what it finds: :class:`CrawlerEvents`
* let a pipeline of your own wait out the WAF's blocks: :meth:`HotelCrawler.send`
* send each request as the next fingerprint or proxy: :class:`Identity`, ``fingerprints``, ``proxies``
* fill in what is missing, resumably, in one SQLite file: ``python -m trip``

Example::

    import trip

    seoul = trip.find_destination("Seoul")
    for hotel in trip.hotels(seoul)[:3]:  # the whole list; three of them
        print(hotel.name, trip.contact(hotel))
"""

from . import params
from .aio import AsyncTripClient, Identity, RateLimiter, TokenBucket
from .client import contact, find_destination, hotels
from .crawler import (
    CrawlConfig,
    CrawlerEvents,
    CrawlReport,
    CrawlStopped,
    HotelCrawler,
    backoff_delay,
)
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
    "CrawlStopped",
    "CrawlerEvents",
    "Currency",
    "Destination",
    "Hotel",
    "HotelCrawler",
    "HotelPage",
    "HotelStore",
    "Identity",
    "Locale",
    "Outcome",
    "RateLimiter",
    "Stay",
    "StopReason",
    "TokenBucket",
    "TripBlockedError",
    "TripError",
    "TripRejectedError",
    "backoff_delay",
    "contact",
    "find_destination",
    "hotels",
    "params",
]
