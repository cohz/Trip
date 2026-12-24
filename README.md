<h1 align="center">trip</h1>

<p align="center"><strong>Read Trip.com's hotel pages the way the site itself does. No key, no login.</strong></p>

<p align="center">
Search a city's hotels and read each property's published phone number and e-mail.<br>
asyncio, one SQLite file, resume where you stopped. One dependency.
</p>

---

**trip talks to the data services behind Trip.com's hotel pages.** It pages through a city's hotel
list and hands you each property's contact: the phone numbers and the e-mail it publishes.

## Start in 30 seconds

```console
pip install .
```

Run that in this folder. No key, no cookie, no config. One dependency (curl_cffi), Python 3.11 or newer.

## What you get

```python
import trip

seoul = trip.find_destination("Seoul")
hotels = trip.hotels(seoul)                        # every page of the city, no detail call
for hotel in hotels[:3]:                           # three of them
    contact = trip.contact(hotel)                  # opens the property's page once
    print(hotel.name, contact.phones, contact.email)
```

Or with asyncio, one connection for everything:

```python
async with trip.AsyncTripClient() as client:
    seoul = await client.find_destination("Seoul")
    hotels = [hotel async for hotel in client.iter_hotels(seoul, trip.Stay.ahead(14))]
    for hotel in hotels[:3]:
        print(hotel.name, await client.contact(hotel))
```

## Why trip

- **No key.** No registration and no login. The server can still block you, see below.
- **No magic numbers.** City id, hotel count, last page and the largest page size are looked up at run time.
- **Reads the whole city.** One list pass hides a few percent of it. `HotelCrawler` lists again and keeps
  every hotel it has ever seen.
- **Fills the gaps.** A rerun asks only for what is missing: contacts not read yet, contacts that failed,
  list passes not done.
- **Stays under the WAF.** Requests are paced per endpoint to a minute's count and an hour's; each one
  goes out as the next of five TLS fingerprints, and `--proxy` adds proxies, one a request. A block
  switches identity at once; if every identity is refused, the run pauses, halves both budgets, and
  resumes where it stopped.
- **Stays home.** One SQLite file, one dependency. Your requests carry no account of yours.

## Command line

```console
python -m trip Seoul --db trip.db                  # list the city and read every contact; rerun to resume
python -m trip Seoul Busan --list-only             # build the lists first
python -m trip Seoul --passes 6                    # top the list up: more passes, fewer hotels missing
python -m trip --db trip.db --export seoul.csv     # one stored city as CSV, UTF-8 with BOM
python -m trip --db trip.db                        # what the store holds and what is still missing
python -m trip Seoul --proxy http://host:8080 --proxy socks5://host:1080   # one proxy a request

python example.py                                  # one city, every contact, printed as it happens
python example.py --city Jeju --contacts 20        # another city, twenty of them
```

Every `python -m trip` run ends with one line per city: hotels listed against the number the service
reports (the `gap`), contacts read, how many are pending and how many failed. `example.py` keeps what it
reads in memory only and prints every hotel as it comes, its contact right below. `python example.py --help` and
`python -m trip --help` list the rest.

## How it works

1. **No fixed page size.** The list service refuses sizes above a cap with HTTP 400 (the cap was 25 on
   2026-12-24). `max_page_size()` finds it at run time, once a run, by doubling up and bisecting down.
   A 400 is an answer, not an error: such a request is never sent again.
2. **The list is read more than once.** The service re-orders a share of a large list on every request, so
   pages overlap. Seoul, 2,407 hotels reported, came back with 2,241 distinct hotels on one pass, 2,308
   after two and 2,352 after three; a later single pass listed 2,355. How much a pass hides varies from run
   to run, 2 to 7 percent on those runs. The crawler lists up to `passes` times and stops early once a
   pass adds nothing.
3. **Stop at the right page.** A pass ends at the page the service flags as last, or at an empty one, or
   after two pages in a row that add nothing. Remaining pages are requested concurrently, in order.
4. **Blocks are waited out.** A refused request is retried as the next fingerprint or proxy at once. Only
   when every identity has been refused in turn does the run pause, doubling from `block_pause_s`,
   capped and jittered; the requests that were in flight when the block showed count as one block.
   After it the run goes on at half its budgets, and takes a quarter more every ten minutes without a
   block (`recover_after_s`) until it is back where it started. `example.py --max-blocks` sets how long
   it holds out: about an hour by default.
5. **Two sites serve the detail page.** `www.trip.com` and `hotels.ctrip.com` hold the same hotel page,
   and the WAF counts each on its own: on 2026-12-24, with `www.trip.com` answering 432, the same hotel
   answered 200 on `hotels.ctrip.com`. Detail requests take the sites in turn, and a refused one is
   handed to the other before the block counts.

## whaleguard

Trip.com's WAF answers automated traffic with a few bytes naming itself, `whaleguard blockId: …`, and
HTTP 432 on the hotel pages. Scrapers of other Ctrip endpoints report 423, 430 and 431 as well.

- **It judges the TLS fingerprint first.** A plain HTTP client is turned away at once. curl_cffi speaking
  Chrome's TLS is what gets through.
- **It counts per exit IP and per endpoint, over more than one window.** Measured 2026-12-24 from one
  IP: about 900 detail-page requests in any 60 seconds, then HTTP 432 for roughly three minutes. And at
  300 a minute, a third of that, the 2,102nd request within 7.4 minutes was refused as well; that block
  held at least thirty minutes (a request was tried every thirty seconds until then) and was gone
  fifty-five minutes after it began, an hour after the run's first request. The list endpoints were
  served throughout. The second window's length was not pinned down: the defaults assume an hour, 1,500
  requests, of which only the first 300 go at once.
- **The `blockId` is not a puzzle.** It names the block event; there is nothing to compute.

Public scrapers deal with the block in one of four ways: keep the rate low, stop and resume later
(`xingluofan/ticket_prices`, `Bill666666/trip-mcp`); switch to a real browser when the HTTP path is
refused (`LO-HINA/LOFlight`, `hy592070616/AirfareScraper`); rotate exit IPs through proxies
(`xiazhimiao/ctrip-comment-scraper`); or borrow a trusted browser profile
(`dengmeiluan/ticket-monitoring`). No repository makes the block go away.

trip takes the first road, as amap does, and more of it. It paces requests under both counts. Each
request goes out as the next of five TLS fingerprints (Chrome, Safari, Firefox, Edge), with the headers
that browser sends. `--proxy` may be given more than once: then each request leaves through the next
proxy, which is what resets the count, since the WAF keeps it per address. Detail pages are asked of
`www.trip.com` and `hotels.ctrip.com` in turn: the two sites serve the same page and the WAF counts them
apart, so with `www.trip.com` refusing, `hotels.ctrip.com` answered 200 on the same address (measured
2026-12-24). A request that is refused all the same goes out again at once as the next identity; only
when every identity has been refused in turn does the run pause (`block_pause_s`, doubling with each
round), halve both budgets, and resume what is left. After `max_blocks_in_a_row` rounds it stops with
`BLOCKED`, and a rerun continues. Every pause and every retry is printed as it happens, with the
`blockId`, so a silent minute is never unexplained. Keep the rate low, or give it proxies.

## Good to know

Reverse-engineered, for personal research and collecting your own data. It uses Trip.com's private
endpoints; respecting the service's terms is on you.

- **A contact is what the property registered with Trip.com.** For a chain that is a brand address
  (`…@accor.com`); for a small property often the owner's own phone and e-mail. The top of a city's list
  is fuller than its tail: of the first 500 Seoul hotels 480 had an e-mail; of 2,099 read in one run,
  1,441 had one and 1,822 a phone number.
- **Hotel names follow `locale`.** Without a locale in the request body the service answers in Chinese.
- **City search matches loosely.** A misspelt term resolves to some city all the same. `Destination.matched`
  is `False` then, and the command line warns.
- **The reported total is a claim.** It never shrinks to what a pass lists, so `gap` is what further passes
  can still find.
- **The detail page is heavy**, about 450 KB a hotel once decoded, about 1 GB for a city of 2,400. The
  first 300 come in a minute; the rest, twenty a minute, so such a city takes under two hours at the
  default budgets. `--requests-per-hour` raises the pace, and the risk.
- **Rarely a request gets no answer at all.** Once in about 2,400 requests during testing, seven in flight
  at the same time, the service said nothing until the timeout (60 s). They were sent again and went
  through; `python -m trip` and `example.py` print a line when it happens.

## Develop

```console
python -m unittest discover -s tests
```

Offline tests: a fake client reproduces the measured server behaviour (a list that hides 7% of a city on
every pass, a page-size cap, blocks after so many requests), and a fake session stands in for the HTTP
layer, so the suite needs no network. Written and tested with curl_cffi 0.17 on Python 3.14.

## Contributing

Issues and pull requests are welcome. For a bug, include the call you made and the error or response you
got. For a change, add a test and run the suite above.

## License

[MIT](LICENSE)
