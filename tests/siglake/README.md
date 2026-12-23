# The comparison with stock SigNoz

SigNoz's own integration tests are run against a released SigNoz on ClickHouse. A pytest plugin, `mirror.py`, makes each
call that a test makes of a second SigNoz as well, which was sent the same records as OTLP, and holds the two answers
together. The second is this fork on Siglake, or stock SigNoz again, which shows what the comparison itself gets wrong.

| file | |
|---|---|
| `mirror.py` | the plugin; its head lists its settings (`MIRROR_...`) |
| `arms.py` | the second SigNoz: `siglake` or `stock-otlp` |
| `compare.py` | when two answers are the same. What may differ (random ids, the order of ties, the last bits of a sum) is an allowance with a name, and each use of one is counted |
| `test_compare.py` | the comparer's own tests |
| `tally.py` | what the reports of a run came to |
| `otlp.py` | the tests' records as OTLP |
| `workspaces.py` | a new Siglake workspace for each test |
| `ago.py` | a plugin beside it: the tests take it to be two days ago, or any other time, so that their records are old |
| `routes.py` | which of the API's routes were asked |
| `seeder.py` | the seeder of SigNoz's browser tests, sending OTLP |
| `loadgen/` | made telemetry at size: the same flags make the same records |
| `timing/` | the timings against stock SigNoz |

The fork's own tests are in `../integration/tests/siglakepages`, for pages that SigNoz's suites do not ask for, and in
`../integration/tests/siglakenames`, for old records and those that come late.

## Running it

It takes Docker, `uv`, Siglake's programs on the machine, a Postgres for Siglake's catalog, and about 4 GiB of memory for each
suite that runs at a time. Build the fork's image first (`OVERVIEW.md`, "Build and run"). Then start Siglake where containers
reach it, with room for the three new tables of each test:

```bash
export SIGLAKE_CATALOG=postgres://user:password@localhost/siglake
at=$HOME/siglake
siglake ingest --sink null --tables-root file://$at/tables --compactor --wal-dir $at/wal --scratch-dir $at/scratch \
  --listen 0.0.0.0:14318 --max-tables 256 --table-idle-secs 60 --table-evict-secs 5 --max-batch-age-secs 1 --commit-interval-secs 1 &
siglake compact --all-namespaces --scratch-dir $at/scratch-compact &
siglake query --listen 0.0.0.0:17280 &
```

The reader takes most of a machine's memory for its own unless it is told otherwise (`siglake query --help`, `--memory-full-mib`
and the three beside it). And a suite, from `tests/`:

```bash
uv sync
uv pip install opentelemetry-proto==1.46.2 protobuf==7.37.1
export MIRROR_ARM=siglake MIRROR_FEED=otlp MIRROR_REPORT=querierlogs.jsonl
export MIRROR_TABLES=file://$HOME/siglake/tables MIRROR_READER=http://127.0.0.1:17280 MIRROR_INGEST=http://127.0.0.1:14318
PYTHONPATH=. uv run --no-sync pytest -p siglake.mirror --sqlstore-provider sqlite --sqlite-mode wal integration/tests/querierlogs
```

The report has a line for each call: the test, the call, whether the answers were equal, the allowances used, and where not equal
what differed. A refusal is a line whose second answer is a 501 with the code `siglake_unsupported`. The tests' own assertions
judge stock's answers here, and some fail on stock too: they ask for rows as the tests would have written them into ClickHouse,
which a collector writes otherwise, or for the enterprise edition.
