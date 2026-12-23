# The timings against stock SigNoz

What the figures in `OVERVIEW.md` were made with. One stack is up at a time and nothing beside it. For the whole load it
takes a machine with 64 GiB of memory and about 50 GiB of free disk. `export SHARE=100` before everything makes it a
hundredth, to see that it runs.

| file | |
|---|---|
| `stock/` | stock SigNoz on ClickHouse with the settings it was timed with, as a compose file |
| `fork.yaml` | what the fork's own compose file, `deploy/siglake/compose.yaml`, is given for the timings |
| `load.sh` | sends the telemetry through a stack's collector and says how fast it could be counted |
| `questions.py` | asks the 33 questions, warm or cold, and holds two servers' answers together |
| `cold.sh` | starts a store again and empties the page cache, for `questions.py --cold` |
| `visible.py` | how long after it is sent a record shows |

From the root of the checkout, stock first:

```bash
at=tests/siglake/timing
docker compose -f $at/stock/compose.yaml up --detach --wait
$at/load.sh stock
python3 $at/questions.py http://127.0.0.1:8081 stock.jsonl
python3 $at/questions.py http://127.0.0.1:8081 stock-cold.jsonl --cold "$at/cold.sh stock"
python3 $at/visible.py http://127.0.0.1:8081 http://127.0.0.1:5318
docker compose -f $at/stock/compose.yaml stop
```

Then the fork, whose image and Siglake's are built first (`OVERVIEW.md`, "Build and run"):

```bash
fork="docker compose -f deploy/siglake/compose.yaml -f $at/fork.yaml"
$fork up --detach
$at/load.sh fork
python3 $at/questions.py http://127.0.0.1:8080 fork.jsonl
python3 $at/questions.py http://127.0.0.1:8080 fork-cold.jsonl --cold "$at/cold.sh fork"
python3 $at/visible.py http://127.0.0.1:8080 http://127.0.0.1:4318
python3 $at/questions.py --compare stock.jsonl fork.jsonl
```

Before the questions, wait until the merging of both has ended: `select count() from system.merges` on stock, and on the fork
until `docker compose logs compact` tells of nothing new. The figures in `OVERVIEW.md` were taken with Siglake's programs run
without containers; everything else is as here.
