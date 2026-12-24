"""The earlier one-file version of the crawler, kept as an alias of ``python -m trip``.

    python search.py Seoul --db trip.db
    python search.py --db trip.db --export seoul.csv Seoul

See ``python search.py --help``, which is ``python -m trip --help``.
"""

from trip.__main__ import main

if __name__ == "__main__":
    raise SystemExit(main())
