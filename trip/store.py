"""SQLite storage: listed hotels and the contacts read so far, so runs can resume."""

from __future__ import annotations

import csv
import json
import sqlite3
from collections.abc import Iterable, Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Self

from . import params
from .models import CityStats, Contact, Destination, Hotel

_SCHEMA = """
CREATE TABLE IF NOT EXISTS cities (
    city_id INTEGER PRIMARY KEY,
    name TEXT NOT NULL,
    country_id INTEGER,
    reported_total INTEGER,
    passes INTEGER NOT NULL DEFAULT 0,
    listed_at TEXT,
    list_error TEXT
);
CREATE TABLE IF NOT EXISTS hotels (
    hotel_id INTEGER PRIMARY KEY,
    city_id INTEGER NOT NULL,
    name TEXT NOT NULL,
    first_listed TEXT NOT NULL,
    last_listed TEXT NOT NULL,
    contact TEXT,
    contact_error TEXT,
    contact_at TEXT
);
CREATE INDEX IF NOT EXISTS hotels_without_contact ON hotels (hotel_id) WHERE contact IS NULL;
CREATE INDEX IF NOT EXISTS hotels_by_city ON hotels (city_id);
"""

_ADD_CITY = """
INSERT INTO cities (city_id, name, country_id) VALUES (?, ?, ?)
ON CONFLICT (city_id) DO UPDATE SET name = excluded.name, country_id = excluded.country_id
"""

_SAVE_HOTELS = """
INSERT INTO hotels (hotel_id, city_id, name, first_listed, last_listed)
VALUES (?, ?, ?, ?, ?)
ON CONFLICT (hotel_id) DO UPDATE SET name = excluded.name, last_listed = excluded.last_listed
"""

_STATS = """
SELECT c.city_id, c.name, c.reported_total, c.passes, c.list_error,
       COUNT(h.hotel_id),
       SUM(h.contact IS NOT NULL),
       SUM(h.contact IS NULL AND h.contact_error IS NOT NULL)
FROM cities c LEFT JOIN hotels h ON h.city_id = c.city_id
"""


def _now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


class HotelStore:
    """One crawl process at a time per database file."""

    def __init__(self, path: str | Path) -> None:
        self._db = sqlite3.connect(path)
        self._db.execute("PRAGMA journal_mode = WAL")
        self._db.execute("PRAGMA synchronous = NORMAL")
        self._db.executescript(_SCHEMA)

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()

    def close(self) -> None:
        self._db.close()

    # ------------------------------------------------------------------- cities
    def upsert_city(self, destination: Destination) -> None:
        with self._db:
            self._db.execute(_ADD_CITY, (destination.city_id, destination.name, destination.country_id))

    def passes_done(self, city_id: int) -> int:
        row = self._db.execute("SELECT passes FROM cities WHERE city_id = ?", (city_id,)).fetchone()
        return int(row[0]) if row else 0

    def reported_total(self, city_id: int) -> int | None:
        row = self._db.execute("SELECT reported_total FROM cities WHERE city_id = ?", (city_id,)).fetchone()
        return int(row[0]) if row and row[0] is not None else None

    def note_total(self, city_id: int, total: int) -> None:
        """Record what the list service says the city has; it is a claim, see ``CityStats.gap``."""
        with self._db:
            self._db.execute("UPDATE cities SET reported_total = ? WHERE city_id = ?", (total, city_id))

    def finish_pass(self, city_id: int) -> None:
        with self._db:
            self._db.execute(
                "UPDATE cities SET passes = passes + 1, listed_at = ?, list_error = NULL WHERE city_id = ?",
                (_now(), city_id),
            )

    def fail_city(self, city_id: int, error: str) -> None:
        with self._db:
            self._db.execute("UPDATE cities SET list_error = ? WHERE city_id = ?", (error, city_id))

    def find_cities(self, term: str) -> list[int]:
        """Ids of the stored cities whose name contains ``term``."""
        rows = self._db.execute(
            "SELECT city_id FROM cities WHERE instr(lower(name), lower(?)) ORDER BY city_id", (term,)
        )
        return [int(row[0]) for row in rows]

    # ------------------------------------------------------------------- hotels
    def save_hotels(self, city_id: int, hotels: Iterable[Hotel]) -> int:
        """Store hotels; returns how many of them were not known before."""
        now, rows, ids = _now(), [], []
        for hotel in hotels:
            rows.append((hotel.hotel_id, city_id, hotel.name, now, now))
            ids.append(hotel.hotel_id)
        if not rows:
            return 0
        with self._db:
            known = {
                int(row[0]) for row in self._db.execute(
                    f"SELECT hotel_id FROM hotels WHERE hotel_id IN ({','.join('?' * len(ids))})", ids
                )
            }
            self._db.executemany(_SAVE_HOTELS, rows)
        return len(set(ids) - known)

    def hotels_without_contact(self, city_id: int | None = None, after: int = 0, limit: int = 500) -> list[Hotel]:
        """Hotels whose contact was never read or could not be, in id order."""
        if city_id is None:
            rows = self._db.execute(
                "SELECT hotel_id, city_id, name FROM hotels WHERE contact IS NULL AND hotel_id > ?"
                " ORDER BY hotel_id LIMIT ?",
                (after, limit),
            )
        else:
            rows = self._db.execute(
                "SELECT hotel_id, city_id, name FROM hotels WHERE contact IS NULL AND city_id = ?"
                " AND hotel_id > ? ORDER BY hotel_id LIMIT ?",
                (city_id, after, limit),
            )
        return [Hotel(int(row[0]), row[2], int(row[1])) for row in rows]

    def save_contact(self, hotel_id: int, contact: Contact) -> None:
        with self._db:
            self._db.execute(
                "UPDATE hotels SET contact = ?, contact_error = NULL, contact_at = ? WHERE hotel_id = ?",
                (contact.as_json(), _now(), hotel_id),
            )

    def fail_contact(self, hotel_id: int, error: str) -> None:
        with self._db:
            self._db.execute("UPDATE hotels SET contact_error = ? WHERE hotel_id = ?", (error, hotel_id))

    # --------------------------------------------------------------------- stats
    def count_hotels(self, city_id: int | None = None) -> int:
        if city_id is None:
            row = self._db.execute("SELECT COUNT(*) FROM hotels").fetchone()
        else:
            row = self._db.execute("SELECT COUNT(*) FROM hotels WHERE city_id = ?", (city_id,)).fetchone()
        return int(row[0])

    def stats(self, city_id: int | None = None) -> list[CityStats]:
        """One :class:`CityStats` per stored city: what is there and what is missing."""
        query, args = (_STATS, ()) if city_id is None else (_STATS + " WHERE c.city_id = ?", (city_id,))
        return [
            CityStats(
                city_id=int(row[0]), name=row[1], reported_total=row[2], passes=int(row[3]),
                list_error=row[4], hotels=int(row[5]), contacts=int(row[6] or 0), failed=int(row[7] or 0),
            )
            for row in self._db.execute(query + " GROUP BY c.city_id ORDER BY c.city_id", args)
        ]

    # --------------------------------------------------------------------- export
    def rows(self, city_ids: Iterable[int] | None = None) -> Iterator[dict[str, str]]:
        """One row per stored hotel, keyed by ``params.CSV_COLUMNS``; every city when ``None``."""
        query = "SELECT h.hotel_id, h.name, h.contact, c.name FROM hotels h JOIN cities c USING (city_id)"
        wanted = None if city_ids is None else list(dict.fromkeys(city_ids))
        args: tuple[Any, ...] = ()
        if wanted is not None:
            if not wanted:
                return
            query += f" WHERE h.city_id IN ({','.join('?' * len(wanted))})"
            args = tuple(wanted)
        for hotel_id, name, contact, city in self._db.execute(query + " ORDER BY h.hotel_id", args):
            data: Any = json.loads(contact) if contact else None
            yield {
                "hotel_id": str(hotel_id),
                "name": name,
                "phone": "; ".join(data["phones"]) if data else "",
                "email": (data.get("email") or "") if data else "",
                "city": city,
                "url": params.detail_url(int(hotel_id)),
            }

    def export_csv(self, path: str | Path, city_ids: Iterable[int] | None = None) -> int:
        """Write stored hotels to ``path`` as UTF-8 with BOM; returns the number of rows."""
        with open(path, "w", encoding="utf-8-sig", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=params.CSV_COLUMNS, lineterminator="\n")
            writer.writeheader()
            rows = list(self.rows(city_ids))
            writer.writerows(rows)
        return len(rows)
