# SigNoz on Siglake

This is SigNoz v0.157.0 with its logs, traces and metrics kept in [Siglake](https://github.com/siglake/siglake) instead
of ClickHouse. Siglake takes OpenTelemetry in over OTLP, keeps it as Apache Parquet files in Apache Iceberg tables, on a
disk or in an object store, with an index beside each file, and answers SQL. The fork is independent: it is not
affiliated with SigNoz or endorsed by it.

In short, from the runs told below:

- SigNoz's own integration tests ask for telemetry 4,068 times. On Siglake 1.0.3 the fork gives stock SigNoz's answer to
  3,801 of these calls, refuses 238 with an error that says why, and answers 29 differently. The tests that the fork
  adds, for pages that SigNoz's do not ask for and for old and late records, make 792 more: 732 are answered as on
  stock, 43 refused, 17 answered differently.
- On one machine, with one collector for each, it took made telemetry in 7 to 16 times as fast as stock SigNoz and
  stored it in 61% of the bytes.
- Asked one question at a time it was the faster one in 21 of 33 questions, and at the median took 0.86 of stock's time.
  Asked eight at a time it was the faster one in 16 of 33, and at the median took 1.00 of stock's time.
- It is slower on metrics (up to 3.2 times stock's time), on the service map (2.9 times) and on the list of exceptions
  (4.8 times). With eight questions at a time the service map takes 14 times stock's time and the exceptions 18 times.
- A new record shows after about 3 seconds, on stock after 1.
- Four cases are known in which something can be missing from an answer without an error: names that are only in records
  which came long after their own time, for up to an hour; what only older records have, in the menus that SigNoz's
  pages ask for without a time; series that have fallen silent, in the menu of a variable written in ClickHouse SQL; and
  names that only older records have, while the fork still reads those, in alert rules and in a few pages that have no
  place for a warning. "Known gaps" has them.
- The figures of speed and size are of Siglake 1.0.2-rc.4. The questions and the loading were measured again on
  1.0.3-rc.1, the published candidate of 1.0.3, beside the released 1.0.2, and not on 1.0.3 itself: the questions took
  1.00 of its time at the median and had the same answers, and the loading was as fast.
- Every figure on this page is of a single machine and of made telemetry. The fork has not been run on several machines,
  and nobody has run it in production.

## How it is built

The change is in SigNoz's query service. `telemetrystore.provider: siglake` turns it on. The default is `clickhouse`, as
in SigNoz.

| | |
|---|---|
| `pkg/siglake/client` | asks Siglake's reader over HTTP and reads its answers as Arrow |
| `pkg/siglake/store` | SigNoz's telemetry store on that client. It sends only SQL that this program wrote and refuses any other text |
| `pkg/siglake/sqlgen` | conditions, aggregates, lists, literals: what the questions are made of |
| `pkg/siglake/metadata` | the names and values of fields, for menus and for resolving a filter's names |
| `pkg/siglake/logs`, `traces`, `metrics` | the query builder's questions for the three tables, a trace's pages, funnels, the metrics explorer |
| `pkg/siglake/prom` | PromQL, by Prometheus's own engine over Siglake's metrics |
| `pkg/siglake/chsql` | reads two kinds of ClickHouse SQL and writes Siglake's in its place |
| `pkg/siglake/reader` | the older pages: services, the service map, exceptions, usage, and what is refused |
| `siglake.go` files beside SigNoz's own packages | where the two meet: the choice of a store, AI traces, infrastructure pages, the history of alerts |

- **SigNoz's collector is unmodified**, the released image of v0.144.17. It sends OTLP to Siglake. Its settings are in
  `deploy/siglake/otel-collector-config.yaml`. They add one attribute to each log record, a random number, because SigNoz
  pages through logs by an id that its ClickHouse exporter would have made.
- **No ClickHouse and no keeper run.** In their place run Siglake's three roles (`ingest`, `compact`, `query`) and a
  Postgres for the catalog of its tables. The history of alerts, which SigNoz keeps in ClickHouse, is in SigNoz's own
  database.
- **What cannot be answered is refused.** The API says 501 with the code `siglake_unsupported` and a sentence that gives
  the reason. It does not answer such a question with nothing or with something near it. A question that fails in
  Siglake gives an error too. Four cases are known in which something can be missing without an error. See "Known gaps".
- **Of SigNoz's files 30 are changed**, by 272 lines added and 28 removed, besides a paragraph at the top of
  `README.md`. The rest is new: about 18,300 lines under `pkg/`, 2,800 of them tests, and 4,300 of tests, comparison and
  timing under `tests/`. Nothing under `ee/`, `cmd/enterprise/` or `frontend/` is changed. The fork builds SigNoz's
  community edition, which keeps its own settings in SQLite.
- **The licence files are SigNoz's, unchanged.** All that this fork adds is outside `ee/` and `cmd/enterprise/`, and so
  under the MIT licence.

## What it gains and what it costs

### How it was measured

These are the measurements of this fork's own authors. Nobody of SigNoz or ClickHouse has reviewed them.

- **The two:** SigNoz v0.157.0, its released community image, on ClickHouse 25.12.5; and this fork on Siglake
  1.0.2-rc.4, a published pre-release of 1.0.2. Both were fed by SigNoz's collector v0.144.17, one collector each.
- **The machine:** one AWS m9gd.4xlarge (16 cores, arm64, 64 GiB of memory, a local NVMe disk). One stack was up at a
  time, bounded neither in CPU nor in memory. The program that sent or asked ran on the same machine and shared its cores.
- **The telemetry** is made, by `tests/siglake/loadgen`: 100 million log records and 48 million spans over 24 hours, 120
  million points of a million metric series over 2 hours, 60 services. Other telemetry will give other figures.
- **Stock's settings.** SigNoz's server ran with its published defaults, its cache of results off on both sides.
  ClickHouse ran with the settings of its official image, the cluster settings of SigNoz's integration tests and the
  tables that SigNoz's migrations make. The collector's settings were changed, in stock's favour: with its default queues
  it threw records away at this rate. Its queues were made to block (16 consumers, 64 batches), its timeouts 60 s, its
  batches 10,000 to 20,000 records, and its logs exporter was given 512 concurrent writes, the fastest of what was tried.
- **The fork's settings.** Siglake wrote and committed once a second (its defaults are five seconds and five). Its tables
  of logs and spans had a record's own attributes in the index, a choice made with the table and not Siglake's default.
- Both had finished merging their tables before they were asked anything.
- **On 1.0.3-rc.1**, the candidate of 1.0.3, the 33 questions and the loading were timed beside the released 1.0.2, and
  not beside stock, on another machine of the same kind. 1.0.3 itself was not timed: it is the candidate with other
  documents and another version number, and no file of its source differs. The two readers were asked in turns, two
  passes each, over the same tables, which 1.0.2 had written. At the median 1.0.3-rc.1 took 1.00 of 1.0.2's time, one at
  a time and eight at a time, taken over both passes no question took a tenth longer, and each of 660 answers had the
  same data. Its reader held as much memory. Each of the two took the telemetry in twice, in turns, one table after
  another. Until the last commit that was 964,000 and 976,000 logs a second with 1.0.3-rc.1 and 965,000 and 963,000 with
  1.0.2, and with both 2.0 million spans and 3.3 million points. Sizes after merging, cold questions and tables in S3
  were not measured on it, and the time until a record shows with three of each kind alone: 3 s.
- **Most figures are of one run.** The 33 questions were timed twice on each, and the last of each is shown. From one
  pass to the other the middle question moved by 2% or less. Where nothing else is said the fork's figures are of its
  code of 24 December 2026, three days before the tests told of below, and since then it reads some words of a request
  more strictly; stock's were taken a day earlier, on the same machine and of the same telemetry.

### Taking telemetry in

Until the last row could be counted; for stock's points until its collector had taken them all. MiB are of OTLP before
compression.

| | stock, local disk | fork, local disk | fork, tables in S3 |
|---|--:|--:|--:|
| logs | 123,998 rows/s, 48 MiB/s | 930,570 rows/s, 359 MiB/s | 922,789 rows/s, 356 MiB/s |
| spans | 144,295 rows/s, 30 MiB/s | 1,998,001 rows/s, 415 MiB/s | 1,849,107 rows/s, 384 MiB/s |
| metric points | 192,277 rows/s, 23 MiB/s | 3,082,367 rows/s, 376 MiB/s | 3,082,263 rows/s, 376 MiB/s |
| CPU of the collector, all three | 11,234 s | 813 s | 813 s |
| CPU of the store, all three | 11,507 s | 715 s | 722 s |

Two loads on an earlier build of Siglake came to 959,016 and 929,416 logs a second (370 and 358 MiB/s), 2,036,035 and
1,941,643 spans (423 and 403) and 3,141,776 and 3,057,387 points (383 and 373). Merging that went on after the last row
is in neither's CPU time. What bounded stock's logs was its collector's ClickHouse exporter. A second collector beside
the first was not tried.

### Stored

After merging, indexes included.

| | stock | fork |
|---|--:|--:|
| logs | 9,786 MiB | 9,718 MiB |
| spans | 4,151 MiB | 2,036 MiB |
| metric points | 2,872 MiB | 277 MiB |
| tables of the attributes' names and values | 2,931 MiB | none: they are read from the tables above |
| all | 19,740 MiB | 12,031 MiB |

The fork's logs hold 3,011 MiB of index. While files that merging has replaced are still kept, for about half an hour,
the fork's tables take about twice their size.

### Asking

33 questions that SigNoz's pages ask, through its HTTP API, over the telemetry above. Milliseconds, the median. **Warm**
means that nothing was restarted or emptied before: each question was asked 20 times one after another, and then 80
times with eight at a time ("8" in the table), each time about another service, user, trace or stretch of time, the same
ones on both. In these runs both gave as many rows, points and names to every question. In the columns "S3" the fork's
tables were in Amazon S3 in the machine's region; stock was not run with its tables there.

| question | stock | fork | fork / stock | stock, 8 | fork, 8 | fork / stock, 8 | fork on S3 | fork on S3, 8 |
|---|--:|--:|--:|--:|--:|--:|--:|--:|
| logs: newest 100, a day | 99 | 66 | 0.67 | 426 | 96 | 0.22 | 239 | 226 |
| logs: newest 100 of one service, a day | 46 | 22 | 0.48 | 70 | 26 | 0.37 | 99 | 96 |
| logs: newest 100 errors of one service, 1 h | 65 | 46 | 0.70 | 73 | 97 | 1.33 | 242 | 100 |
| logs: newest 100 with a frequent text, a day | 102 | 88 | 0.86 | 334 | 110 | 0.33 | 164 | 162 |
| logs: a text that few have, a day | 341 | 784 | 2.30 | 424 | 3,229 | 7.61 | 1,422 | 3,243 |
| logs: a text that none has, a day | 200 | 35 | 0.17 | 107 | 56 | 0.52 | 26 | 41 |
| logs: one user's (own attribute), a day | 259 | 287 | 1.11 | 341 | 1,618 | 4.74 | 720 | 1,634 |
| logs: of one trace, a day | 31 | 16 | 0.52 | 31 | 51 | 1.63 | 362 | 94 |
| logs: counted by severity, 5 min steps, a day | 253 | 261 | 1.03 | 1,854 | 2,021 | 1.09 | 315 | 2,039 |
| logs: counted by severity, 1 min steps, 1 h | 32 | 20 | 0.62 | 114 | 112 | 0.99 | 91 | 113 |
| logs: ten services with most errors, a day | 798 | 28 | 0.04 | 6,130 | 120 | 0.02 | 26 | 120 |
| logs: p95 of an attribute by route, 6 h | 449 | 1,050 | 2.34 | 3,208 | 7,707 | 2.40 | 1,082 | 5,952 |
| menu: log attributes' names | 8.7 | 0.6 | 0.07 | 11 | 12 | 1.07 | 0.6 | 14 |
| menu: services' names | 7.5 | 0.5 | 0.07 | 20 | 13 | 0.67 | 0.5 | 12 |
| menu: routes, among one service's logs | 129 | 163 | 1.27 | 121 | 1,250 | 10.33 | 243 | 1,275 |
| traces: newest 100 spans, a day | 75 | 65 | 0.87 | 147 | 65 | 0.44 | 178 | 141 |
| traces: newest 100 slow spans of one service, a day | 63 | 62 | 0.98 | 76 | 76 | 1.00 | 132 | 136 |
| traces: one user's spans (own attribute), a day | 283 | 162 | 0.57 | 500 | 263 | 0.53 | 539 | 358 |
| traces: 20 traces of one service, 1 h | 78 | 47 | 0.60 | 159 | 172 | 1.08 | 387 | 211 |
| traces: p99 by service, 5 min steps, 6 h | 109 | 77 | 0.71 | 339 | 312 | 0.92 | 176 | 335 |
| traces: errors by service and operation, a day | 102 | 19 | 0.19 | 572 | 68 | 0.12 | 62 | 80 |
| trace: the waterfall | 63 | 35 | 0.55 | 54 | 36 | 0.66 | 177 | 88 |
| trace: the flame graph | 50 | 16 | 0.32 | 49 | 19 | 0.39 | 158 | 72 |
| services: the list, 1 h | 70 | 61 | 0.88 | 175 | 144 | 0.82 | 136 | 161 |
| services: the list, a day | 355 | 341 | 0.96 | 2,499 | 2,325 | 0.93 | 365 | 2,459 |
| services: one's top operations, 1 h | 45 | 13 | 0.28 | 50 | 77 | 1.54 | 55 | 78 |
| services: the map, 1 h | 35 | 102 | 2.91 | 37 | 530 | 14.29 | 230 | 546 |
| exceptions: the list, 6 h | 9.6 | 46 | 4.81 | 13 | 231 | 17.92 | 104 | 232 |
| metrics: a counter's rate by service, 1 h | 74 | 164 | 2.23 | 148 | 649 | 4.37 | 377 | 657 |
| metrics: a gauge's mean by pod of one service, 1 h | 36 | 87 | 2.45 | 48 | 136 | 2.83 | 378 | 137 |
| metrics: p99 of a histogram by service, 1 h | 201 | 240 | 1.19 | 988 | 892 | 0.90 | 455 | 902 |
| metrics: a counter's rate in PromQL, 1 h | 50 | 157 | 3.17 | 78 | 524 | 6.70 | 270 | 517 |
| metrics: the list with its series counted, 1 h | 423 | 1,366 | 3.23 | 2,201 | 9,343 | 4.24 | 1,252 | 8,218 |

| fork's time over stock's | one at a time | eight at a time |
|---|--:|--:|
| faster than stock | 21 of 33 | 16 of 33, and one the same |
| median | 0.86 | 1.00 |
| least and most | 0.04, 4.81 | 0.02, 17.92 |
| tables in S3: faster than stock on its local disk | 5 of 33 | 13 of 33 |
| tables in S3: median | 2.38 | 1.37 |
| tables in S3: median over the fork's own time from its local disk | 2.3 | 1.03 |

The questions at eight at a time were asked after those at one, and by then the reader held in memory much of what they
read from S3.

Where the fork is slower, and why:

- **Metrics.** Stock keeps the labels of each series once, in a table of series. Siglake has them at every point and reads
  them there.
- **The service map and the exceptions.** Stock's collector writes tables made for these two pages. The fork works both
  out from the spans each time.
- **A record's own attributes** (a percentile of one, a menu of its values, a list of scattered records). Siglake keeps
  them in maps, and reads a page of maps whole for one record of it.
- **Eight at a time.** A question that has much to read uses all the cores in Siglake, so eight such take up to eight
  times as long.
- **The treemap of the metrics page**, which is not among the 33, counts every series, takes 16.1 to 16.6 s on the fork
  and brought the memory of Siglake's reader to 12.3 GiB. Stock was not timed on it.

The menus of names are fast because the fork keeps the names it found for a minute. The memory of Siglake's reader
reached 9.4 GiB while the names in a day of older records were read, and the 33 questions after that took it no higher;
ClickHouse's was not measured while it was asked.

### Asking cold

The first question after the store's start, milliseconds, one asking of each. On a local disk the machine's page cache was
emptied before. For S3 Siglake's reader was started again: the first column is asked at once, when the objects had been
read seconds before; the second after six minutes in which nothing read the tables, because an object left alone is slower
to begin.

| | stock, local disk | fork, local disk | fork, S3 | fork, S3, after six minutes |
|---|--:|--:|--:|--:|
| logs: newest 100, a day | 93 | 37 | 336 | 302 |
| logs: a text that few have, a day | 518 | 778 | 2,358 | 3,118 |
| logs: ten services with most errors, a day | 1,151 | 49 | 475 | 741 |
| trace: the waterfall | 144 | 43 | 436 | 696 |
| metrics: a counter's rate by service, 1 h | 98 | 240 | 625 | 794 |

Of all 33 questions the fork was the faster one in 21 from the local disk and in 2 with its tables in S3. The text that
few records have was asked four times after six quiet minutes in S3, three of them before the last changes to the code,
and took between 3.1 and 10 s. When SigNoz's own server starts, the fork has yet to read what names there are, and the
first questions wait for that. Asked first after such a start, with nothing of the tables in memory, the middle one of
the 33 took 0.32 s from the local disk, the list of a day's services 4.4 s and the menu of services' names 13 s. Stock's
slowest took 1.2 s.

### From sending to seeing

One record at a time is sent to the collector, and its page is asked until it shows it. Milliseconds, the median and the
most of 20 records, of 10 for S3.

| | stock | fork, local disk | fork, S3 |
|---|--:|--:|--:|
| a log in the Logs explorer | 1,009, 1,022 | 2,995, 3,013 | 2,954, 3,027 |
| a trace's waterfall | 986, 1,049 | 2,016, 3,023 | 3,063, 4,016 |
| a span in the Traces explorer | 1,006, 1,023 | 2,993, 3,052 | 3,029, 3,130 |
| a point in a panel | 1,003, 1,012 | 3,008, 3,043 | 3,001, 3,136 |

This is with Siglake writing and committing once a second each, as in the compose file here. Its defaults of five seconds
and five would show a record later.

## Test results

### Against stock SigNoz, answer for answer

SigNoz's integration tests are run against stock SigNoz, and so are the tests that this fork adds, for pages that
SigNoz's do not ask for (`tests/integration/tests/siglakepages`) and for old and late records (`siglakenames`). Each
call that a test makes is made of the fork too, which was sent the same records as OTLP, and the two answers are held
together field by field. What may differ without counting as a difference has a name and is counted: times taken, random
ids, the order of rows that tie, the last bits of a sum, a percentile within 1.1% where ClickHouse's own is of a sample.
`tests/siglake/README.md` says how to run it.

Twenty of SigNoz's suites and the fork's two were run on the code that this page describes, against the released Siglake
1.0.3 with its reader as it comes, and the counts are of one run of each. Not among them are those that hardly ask for
telemetry, those about audit logs and reduced metrics, whose rows the comparison does not carry over to the fork, and that
of the experimental switch `use_json_body`, of whose 39 calls 25 differed on 1.0.2-rc.4. Eight tests
that the fork adds were left out of it: three of its own bounds on ClickHouse SQL and four of statements that are not
whole, none of which reaches Siglake, and one of long patterns, which does. In these runs the fork reads names in all
records, however old (`keys_lookback` 0), and anew for every question, since each test has records of its own. The suite
`siglakenames` is the exception: its server keeps names, as the fork does unless told otherwise, and it asks through
SigNoz's result cache, as the pages do. SigNoz's own tests mostly ask to be answered without that cache.

| calls | of SigNoz's own tests | of the tests that the fork adds | together |
|---|--:|--:|--:|
| that ask for telemetry, compared | 4,068 | 792 | 4,860 |
| equal | 3,801 | 732 | 4,533 |
| of the equal ones, empty on both | 245 | 95 | 340 |
| refused by the fork, with the typed error | 238 | 43 | 281 |
| different | 29 | 17 | 46 |

59 more calls are of tests that write rows which no OTLP sender could have caused, and are left out. To see what the
comparison itself gets wrong, stock was compared with a second stock in the same way, on v0.156.0: 3,747 of 3,748
answers were equal.

Of the further runs told of here, those on the released Siglake 1.0.2 and in the browser were made a day earlier and are
of the same code. Those with old records, on Siglake 1.0.1 and with one of SigNoz's experimental switches were made
three days earlier: since then the fork reads some words of a request more strictly.

**With records that are two days old**, on Siglake 1.0.2-rc.4. What the fork forgets when it looks for names in the last
24 hours only, which is what it does unless told otherwise, could not show in these runs. So the suites were run once
more with every record made two days old and that setting, all but the alert rules, which look at the present, and
`siglakenames`, which makes old records itself. Of 4,882 calls 4,459 were equal, 284 refused and 139 different. Of the
different ones 88 are menus and lists that the tests ask for without a time, and which then lack what is two days old
("Known gaps"). In 4 more menus the fork has the values that SigNoz's own test asks for, and stock has not. 3 are series
that have fallen silent, in the menus of variables. The other 44 are of the kinds told below, three of them the calls
about one metric under two names, which 1.0.3 answers. An earlier run had 3 answers more with the same rows and a
warning too many, that a name is not known: SigNoz had most of the range in its cache, and in what it still asked for no
record has the name. Before old names were looked for, 60 of 93 calls of three of these suites differed.

**Refused**, in both kinds of tests together:

| calls | what |
|--:|---|
| 130 | how long rows are kept, shown and set (127), and the disks they are on (3) |
| 90 | a condition on a path into a log body that is JSON |
| 35 | SQL written for ClickHouse that is not translated: 20 calls of SigNoz's tests, 12 of them heatmaps, and 15 of the fork's own, which ask for the refusal |
| 16 | columns and indexes for single attributes: made, removed and listed |
| 4 | the values of every field at once |
| 3 | the cost meter |
| 2 | audit logs |
| 1 | an aggregation that names a field and no function, to which stock says 500 |

**Different**, in both together:

| calls | what |
|--:|---|
| 12 | PromQL sums and averages of values that cancel or are huge. The fork uses Prometheus's own engine, stock a translation to SQL |
| 7 | the list of JSON paths that have been given a column: empty on the fork, which has none |
| 5 | the sum or rate of a span's point in time: stock says 500, the fork 400 |
| 4 | funnels that nobody completes: stock says 500, since its rate is not a number; the fork answers with nothing in that place |
| 4 | funnels without steps: 500 on both, in other words |
| 4 | how long alerts stayed on average, by 15 seconds: in these tests a rule is looked at every 15 seconds, by each server at moments of its own |
| 3 | an experimental switch that keeps span attributes as JSON, which the fork does not follow |
| 2 | whether a counter only rises, where its records disagree: the fork says what the newest does, as SigNoz's own test asks, and stock does so in some runs |
| 2 | the page of usage: stock's is empty in some runs, since the table that it reads is not filled yet, where the fork counts spans by whole hours |
| 1 | a label with a backslash in it: the fork gives what SigNoz's own test asks for |
| 1 | the value in one alert on AI traces, 435 on stock and 420 here. Stock's statement does not order its points, and in repeated runs its value changed |
| 1 | a message that names the user it refuses by the server's own id |

Two more differences are known, which other runs showed and this one did not. The order of the rows of a query in
ClickHouse SQL that asks for none: the fork gives the earliest first. And the minute at which an alert's series of
triggers begins, which can be the next one, since the two servers look at a rule at moments of their own.

**On the released Siglake 1.0.2** the same suites were run once as well, with the same code and on the same machine. The
counts are of both kinds of tests:

| | 1.0.3 | 1.0.2 |
|---|--:|--:|
| compared | 4,860 | 4,863 |
| equal | 4,533 | 4,537 |
| refused | 281 | 281 |
| different | 46 | 45 |

How many calls there are depends on how often a test asks until it sees what it waits for. The same 281 calls are
refused, and 41 of the different ones are the same in both. Three more on 1.0.2 are those about one metric under two
names, which it answers with an error. The other one on 1.0.2 and the other five on 1.0.3 depend on the run and not on
the release: on 1.0.2 how long an alert stayed; on 1.0.3 the value in one alert, what stock says of a counter whose
records disagree, and stock's page of usage when it is still empty. On Siglake 1.0.1, on 24 December, 4,850 calls were
compared: 4,522 were equal, 284 refused and 44 different. The three more that are refused are of the eight tests that
were left out since.

### In the browser

SigNoz's browser tests (Playwright, Chromium, up to three tries) were run on each of the two, the fork on 1.0.3-rc.1,
the candidate of Siglake 1.0.3, and not again on 1.0.3 itself. They are written for the enterprise edition, so the list
of errors that they pass over was given one more: the community edition's answer about a licence.

| | tests |
|---|--:|
| pass on both | 723 |
| fail on both, and so say nothing about the fork | 47 |
| skipped on both | 15 |
| **pass on stock, fail on the fork** | **4** |

Three of the four ask for what is refused: two pages of the cost meter, and a dashboard variable in ClickHouse SQL of a
kind that is not translated. The fourth is not to be relied on, the page of one service: it failed in this run and in
the one before, passed in an earlier one, and fails each time when it is run alone. Stock lists a service's operations
by when their spans were written, the fork by the spans' own time. The test sends spans half an hour old and asks for
the last thirty minutes, and the fork finds none. Why it passed among the others was not looked into.

## Known gaps

"Its list" is the list of work on Siglake that is still to come, as it stands. It is not a promise. Where Siglake 1.0.3
has what was missing, that is said. Siglake's list of names, and what its reader says of how long rows are kept, the fork
does not use yet.

| gap | today | cause | where it closes |
|---|---|---|---|
| **Names that only late records have** | for up to an hour such a name can be missing from the menus, the list of metrics and the list of services, without a warning. A filter on it is answered with one. See below | a record says when it was made and not when it came | Siglake, on its list; then the fork. For the names of attributes of logs and spans the fork could bring the hour down to a minute before that, with the list that 1.0.3 has |
| **Names of older records, while those are read** | a question about a time longer ago than names are known for waits up to 20 s for a name that is not known, and is then answered with a warning that something may be missing. The list of services, and others that would be wrong without a name and have no place for a warning, give an error, 504, that says to ask again. Menus of fields and of their values give what there is, with `complete: false`. Alert rules, the filters of the metrics explorer, the infrastructure pages and the pages of a service, and a trace's statistics, thread and skeleton show nothing of it. See below | there is no table of names, the fork reads them from the records | the fork: Siglake 1.0.3 has a list of names of its own |
| **Menus that SigNoz's pages ask for without a time**: the search box of the explorers, the pickers of a metric | can lack what only older records have, without a warning. See below | stock has tables of all names and values. Here the records are read, from the last 24 hours on | `keys_lookback` sets how far back, 0 for all of it |
| **ClickHouse SQL** in panels, dashboard variables and alert rules | two forms are translated: the values of a metric's labels, and the query that SigNoz's form for an alert on exceptions starts from. All else is refused by name; an alert rule when it is made | there is no ClickHouse | the fork, see below |
| A variable's menu lacks series that are silent | a query for labels that says nothing of time looks back 24 hours, or to the start of the dashboard's range where that is earlier. Stock lists a series for as long as it keeps it | Siglake has no table of series: every point is read | `keys_lookback` sets it, 0 for no end. See below for what that costs |
| **Conditions on a path into a log body that is JSON** | refused | Siglake has no such condition | Siglake, no release is set; then the fork |
| **How long rows are kept** | not shown and not set by SigNoz's settings page; `siglake retention` does both | the reader of 1.0.2 does not say it over HTTP. That of 1.0.3 does, and does not set it | showing it: the fork. Setting it over HTTP: not planned |
| **A filter with very many conditions** | slow up to 1.0.2, and refused from about 2,000 on. On 1.0.2-rc.4 a filter in the Logs explorer over a nearly empty table took 0.4 s with 400 conditions joined with `OR`, 2.3 s with 1,000 and 9.2 s with 1,996; a longer one is refused with an error that says why. On the released 1.0.1 one of 1,000 ended Siglake's reader, and one of 700 did not. The compose file here starts the reader again; what is asked meanwhile fails with an error | up to 1.0.2 the time to plan such a filter grew with the square of its conditions | Siglake 1.0.3, by its own account: 1,000 such conditions on a record's own attribute are planned in 0.2 s, where it was 2.2 s, and some 2,000 are still the most. Not measured here |
| Metrics are slower than on stock | 1.2 to 3.2 times, up to 6.7 with eight at a time | labels are read at every point | Siglake: a number for each series, planned with its metrics query language; no release is set |
| The service map and the exceptions are slower | 3 and 5 times, 14 and 18 with eight at a time | no table is made ahead for them | not on Siglake's list, not planned in the fork |
| A record's own attributes are slow to read | up to 2.3 times, 10 with eight at a time | values are read where only names are asked for; large pages | Siglake: the first is in 1.0.3 and made none of these questions quicker on its candidate; the second is to be measured first |
| A new record shows after 3 s | 1 s on stock | files are written, then committed, once a second each | not planned |
| Columns and indexes for single attributes | refused; the list of them is empty | Siglake indexes all attributes, when the table is made that way | not planned: there is nothing to choose |
| The cost meter and audit logs | refused | they read ClickHouse tables of their own, which the fork has no counterpart for | not planned |
| A service's operations follow the spans' own time | operations of spans sent late are listed under when they began | Siglake has no time of arrival | Siglake, on its list; then the fork |
| One metric stored under two names | 500 on Siglake 1.0.2 and older, behind an experimental switch that is off by default. On 1.0.3 it is answered as on stock | a fault in Siglake's reader | closed in 1.0.3 |
| SigNoz's experimental JSON columns (`use_json_body`, span attributes as JSON) | answers as if they were off | not built | the fork, if SigNoz turns them on by default |
| Words beside the functions of an aggregation (`CASE`, a comparison, a `SELECT` in brackets) | refused. `sum(a) / count() * 100` is answered | such text would go to Siglake as it is written, and could read the tables of other workspaces | not planned |
| The values of every field at once (`/api/v1/fields/values` without a name) | refused | not built | the fork, small |
| A name that no record has is not looked for inside JSON bodies | the answer carries a warning | as for conditions on a JSON body | with it |
| Telemetry that is in ClickHouse already | stays there | there is no tool that moves it | not planned |
| More than one machine | not tried | | the plan below |

**Names that only late records have.** The fork keeps the names it has found, and once in each `keys_ttl`, a minute, it
reads those of the newest records, by the records' own times. Of a span it is the end that counts. A record that comes
more than about ten minutes after its own time is not among them. So the last day is read again once in an hour (60
times `keys_ttl`), and within ten minutes (10 times) when an attribute, a metric's label or a service was asked for by
its name, or a metric searched for, and not found. A reading that fails is tried again after a minute, and none is made
while older records are being read. Until then a name that only such records have is missing from the menus and lists,
without a warning, and a filter on it looks among a record's own attributes only, with a warning. Where other records
have the name too, as another type or as the resource's, there is no warning. SigNoz keeps the points of a chart in its
result cache, for a week if `querier.cache_ttl` says nothing else. There an answer is kept for what the names in the
question were when it was given. When a late one is found the question is another to the cache and is asked anew, so
that a chart that was asked for too early is wrong only until then. Who opens a list without searching for the name does
not make it come sooner. Names in records that came more than a day late are found after the server's next start, by a
question about their time. If each record had its time of arrival none of this would be needed. Siglake has none yet.
For the names of attributes of logs and spans the list that it has since 1.0.3 would bring the hour down to a minute.
That is read from its documentation, and has not been tried.

**Menus without a time.** The search box of an explorer asks which names there are and which values one of them has, and
the pickers of a metric ask which metrics there are. None of them says for what time. The fork answers with the names
and metrics that it knows, which are those since a day before its server's start: what had stopped by then is missing.
An explorer that is opened for an older time asks for its records too. That has the names of that time read, and when it
is done the search box has them. The values are those of the last 24 hours, whatever time the page shows. Quick filters,
dashboard variables and the infrastructure pages say a time, and lack names of that time only while it is being read, as
told next. `keys_lookback` sets the 24 hours, for the start and for each menu of values, which then reads as much.

Two faults of this kind are mended. Both gave wrong answers and no error. A filter's answer had a warning, menus and
lists had none:

- **Names that only older records have.** The fork knew the names of the 24 hours before its start and those sent since.
  A question about an older time did not find a name that nothing has sent since: a filter on it gave no rows, its
  opposite gave all, and menus and lists were without it. Now each question says what time it is about, and the names of
  that time are read, once for all who ask, the latest first: in parts of a day, longer ones where that is quick, and
  down to an hour where a part was slow or failed. A question whose names are all known is answered at once; where a
  name could have had another type in what is not read yet, a warning says so. One with a name that is not known waits
  for the reading, up to 20 s or half of the time it has, and then goes on with that warning. An answer with the warning
  is not kept in SigNoz's result cache: who asks again has what was read since. The 20 s are for each time that names
  are looked up, twice for the list of services, and do not count the wait for the first reading after the server's
  start, that of the last day. A question that has only names of columns does not wait, and no list of logs does for the
  order in which the Logs explorer asks for it. An older record can have an attribute that is named like a column, and a
  filter on that name is one on both, so an answer with such a filter has the warning until those records are read. Of
  ten questions over records that had ended more than a day before, one had as many rows and names as on stock before,
  and all ten after. A question with a name that none of a day's 100 million log records has waited 2.3 to 4.3 s when it
  was the first, and the first list of services 4.3 s over 48 million spans.
- **Spans that take long.** A span carries the time at which it began, and is sent when it has ended. The fork looked
  for new operations by that time, so a service whose only span was a job of half an hour was missing from the list of
  services until the server was started again, and nothing said so. Now spans are read by when they ended. The test for
  it sends a span that began 90 minutes ago, before the hour that its server looks back over, and has just ended.

**ClickHouse SQL.** Two kinds of it are translated. One lists the values of metrics' labels, as dashboard variables do:
from one of SigNoz's tables of series, with or without conditions on the metric's name, its labels and the time. The
other counts exceptions in steps of time, as SigNoz's form for an alert on exceptions starts out. The statement is
parsed by the parser that SigNoz checks such SQL with and read into the few things that the fork knows, and new SQL is
written from those. Of the statement's own text the values, the patterns and the names of labels reach Siglake, each
quoted anew as a text. The code is `pkg/siglake/chsql`.

Everything else is refused with an error that names what it met and where: a table, a function, an operator, a clause.
That holds for what the two databases answer differently without an error: a division (`5/2` is 2.5 in ClickHouse and 2
in Siglake) and every aggregate but `count()` (the sum of no rows is 0 and null) are refused, and so is a name given
with `AS` that a column has as well, where ClickHouse takes the one that is given. A label that a series lacks is
written as the empty text that ClickHouse gives.

There are bounds, and what is over one is refused with an error that names it: 262,144 bytes in a statement, as in
ClickHouse by default, and 4 MiB in the SQL that is written for it; the word `INTERVAL` 100 times, since SigNoz's parser
reads twice what follows each, and 32 KiB made of it took that parser half a minute; 100 conditions, and 100 things
selected, grouped or ordered by; 1,000 signs in a pattern of `LIKE`; and 10,000 rows in an answer about series, unless
the statement has a smaller `LIMIT`. Patterns on metric names may come to 250 conditions in Siglake, since a metric can
be stored under a shorter name than SigNoz gives it. The bounds are also there because of Siglake: 300 conditions on a
label, joined with `OR`, ended the reader of the released 1.0.1, and 200 did not. 1.0.2-rc.4 took 6.5 s to plan 700 and
refused 1,000. The query builder's own filters have no such bound ("Known gaps").

Two more things to know. A query for exceptions that asks for no order has its rows in the order of time here, and in
any order on stock, so an alert on the last value looks at the latest here. And a condition on the time keeps the
question from being given a beginning (below) even when it bounds nothing: `unix_milli >= now() - INTERVAL 1 DAY`
compares milliseconds with seconds, which is a day in January 1970, on stock too, and one with an upper bound alone has
no beginning. The rows are right, and every point that is kept is read for them.

**A series that has fallen silent can be missing from a variable's menu.** Stock lists the series of a table made for
that, for as long as it keeps them. Siglake has no such table and reads every point, so a question that says nothing of
time is given a beginning: 24 hours ago, or the start of the dashboard's time range where that is earlier. A series with
no point since then is in stock's menu and not in the fork's. A question that has any condition on the time keeps that.
`keys_lookback` sets the 24 hours, and 0 lifts the bound. The fork then reads every point that is kept. What that costs,
over the 120 million points told of above (200 metrics of 5,000 series, two hours), asked of Siglake one question at a
time: 39 ms for one metric, 0.8 s for 80 metrics by the start of their name, 1.8 s for all of them. Ten askers of the
prefix at once waited 7.4 s. A day at that rate has twelve times the points. An answer is given again for a minute
(`keys_ttl`).

Of 169 queries from SigNoz's dashboards repository, its built-in dashboards, its docs and its guides, 80 are translated:
79 of the 82 that list the values of labels, and one that counts exceptions. The other three of the 82 select the number
that SigNoz gives a series, and are refused. All 82 were asked of stock and of the fork over the same records, and the
79 answers are equal. One of them is an error on both, since SigNoz does not fill in a variable with a dot in its name.
The variables of the 49 dashboards that ask so were opened on both, each after those that it depends on: 92 of 96 menus
are equal, and the four that are refused are of one dashboard, for nginx, which joins series with samples.

The other 86 queries read one table of logs, spans or samples (24), join samples with their series (25), or use what has
no faithful counterpart here, such as tables that SigNoz has replaced, columns of a JSON body, or functions over arrays
(37). The first two groups would take one engineer five to seven weeks.

## The plan

In order. Small is a day or two for one engineer, medium one to three weeks, large more.

| | what | size |
|--:|---|---|
| 1 | Take every timing again on Siglake 1.0.3, and replace the figures on this page | small |
| 2 | Follow SigNoz's releases. From v0.156.0 to v0.157.0 it took one conflict (`go.mod`), four changed interfaces and about 140 lines | small, each time |
| 3 | A deployment on several machines, tables in an object store, under load for days | medium |
| 4 | Conditions on JSON bodies, once Siglake has them. They are most of the questions about telemetry itself that the tests see refused | medium |
| 5 | Showing how long rows are kept, which Siglake's reader says since 1.0.3 | small |
| 6 | Menus, and the names in a filter, from the list of attribute names that Siglake has since 1.0.3, in place of the fork's | medium |
| 7 | Metrics by a number for each series, once Siglake has it | medium |
| 8 | More of ClickHouse SQL, if it is asked for: conditions and aggregates over one table, then samples joined with their series | large |

## Build and run

With Docker, from the root of the checkout. The first command builds this fork's server into SigNoz's released community
image, whose web pages are used as they are.

```bash
docker build -f deploy/siglake/Dockerfile -t signoz-on-siglake:v0.157.0 .
docker compose -f deploy/siglake/compose.yaml up --detach
```

SigNoz is then at <http://localhost:8080> and takes OTLP at ports 4317 (gRPC) and 4318 (HTTP).
`docker compose -f deploy/siglake/compose.yaml down --volumes` takes it all away again, the telemetry included.

The compose file takes Siglake's published image `ghcr.io/siglake/siglake:1.0.3`, the release that the first table under
"Test results" is of; the browser's tests are of its candidate, and the figures of speed of 1.0.2-rc.4. `SIGLAKE_IMAGE`
names another. With the file as it stands it came up, and with `SIGLAKE_IMAGE=ghcr.io/siglake/siglake:1.0.2`, the
release before, as well, and logs, spans and points sent to it showed after 3 s.

The settings, as environment variables of SigNoz's server or as keys of its configuration file (`conf/example.yaml`):

| | default | |
|---|---|---|
| `SIGNOZ_TELEMETRYSTORE_PROVIDER` | `clickhouse` | `siglake` for this fork's store |
| `SIGNOZ_TELEMETRYSTORE_SIGLAKE_ENDPOINT` | `http://localhost:7280` | the address of Siglake's reader |
| `SIGNOZ_TELEMETRYSTORE_SIGLAKE_WORKSPACE` | `default` | the workspace whose tables are shown |
| `SIGNOZ_TELEMETRYSTORE_SIGLAKE_TOKEN` | | a token of the reader's, where it has tokens |
| `SIGNOZ_TELEMETRYSTORE_SIGLAKE_KEYS__TTL` | `1m` | how long names that were found are kept, and the values of a variable that is written in ClickHouse SQL |
| `SIGNOZ_TELEMETRYSTORE_SIGLAKE_KEYS__LOOKBACK` | `24h` | how far back names are read when the server starts, and how far back a variable in ClickHouse SQL looks when it says nothing of time. 0 for no end |

Where a reader holds the workspaces of others too, give this SigNoz a token that may ask of its own alone. Without one,
this fork's own guard is the only thing between its users and the reader's other workspaces.

The compose file is for a trial on one machine. For more than that, Siglake's
[docs/running.md](https://github.com/siglake/siglake/blob/main/docs/running.md) says how its roles are run apart, with an
object store, tokens and Kubernetes.

Without Docker, `go build -C cmd/community -tags timetzdata` builds the server as it builds SigNoz's.

## Measuring it again

- **The telemetry.** `go run ./tests/siglake/loadgen -to http://127.0.0.1:4318 -workers 12`, with these flags in turn. The
  same flags make the same records.
  - `-kind logs -rows 100000000 -span 24h -start 2026-12-21T12:00:00Z`
  - `-kind traces -rows 48000000 -span 24h -start 2026-12-21T12:00:00Z`
  - `-kind metrics -series 1000000 -span 2h -start 2026-12-22T10:00:00Z`
- **The comparison:** `tests/siglake/README.md`.
- **The timings:** `tests/siglake/timing/README.md`. It has the two stacks and their settings, the loading, the 33
  questions, and how soon a record shows. The scripts were made for this repository out of those that the figures on
  this page were taken with, and have been run with a hundredth of the telemetry. For the figures Siglake's programs ran
  without containers.
