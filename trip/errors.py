"""Errors raised by the client."""

from __future__ import annotations


class TripError(RuntimeError):
    """Raised when a request fails or returns an unexpected response."""


class TripRejectedError(TripError):
    """Raised on a 4xx that is not the WAF: the request itself was not accepted."""

    def __init__(self, status: int, detail: str = "") -> None:
        super().__init__(f"HTTP {status}: {detail}")
        self.status = status


class TripBlockedError(TripError):
    """Raised when ``whaleguard``, Trip.com's WAF, refused a request.

    It counts per exit IP and per endpoint, and answers with a few bytes naming the
    WAF and a ``blockId`` for the event. The block lifts by itself after a few minutes.
    """

    def __init__(self, status: int, detail: str = "", block_id: str | None = None) -> None:
        note = f" (blockId {block_id})" if block_id and block_id not in detail else ""
        super().__init__(f"HTTP {status}: {detail}{note}")
        self.status = status
        self.block_id = block_id
