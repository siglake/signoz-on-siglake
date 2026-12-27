"""The seeder of SigNoz's browser tests, sending OTLP: what a test plants goes through a collector to whichever store is
behind it, and not into ClickHouse's tables. SEED_OTLP is the collector's address, SEED_AT this server's own.

    PYTHONPATH=. SEED_OTLP=http://127.0.0.1:4318 SEED_AT=http://127.0.0.1:8092 uvicorn siglake.seeder:app --port 8092
"""

import os
import time

os.environ |= {"CH_HOST": "none", "CH_USER": "", "CH_PASSWORD": "", "CH_CLUSTER": ""}

import clickhouse_connect
import requests
from fastapi import HTTPException

from fixtures import seed_golden_dataset
from seeder import server
from siglake import otlp

SETTLE = float(os.environ.get("SEED_SETTLE", "4"))


class Nothing:
    def close(self) -> None:
        pass


def send(kind: str, message, records: list) -> None:
    reply = requests.post(f"{os.environ['SEED_OTLP']}/v1/{kind}", data=message.SerializeToString(), headers={"content-type": "application/x-protobuf"}, timeout=60)
    reply.raise_for_status()
    # A test looks for what it has planted at once, and once. An insert shows at once, what a collector has batched does not.
    if len(records) < 500:  # not the large set, which comes in such parts before all tests
        time.sleep(SETTLE)


def refused(*_) -> None:
    raise HTTPException(status_code=501, detail="the comparison does not carry audit logs over to the fork")


otlp.PADDED = True
clickhouse_connect.get_client = lambda **_: Nothing()
server.insert_logs_to_clickhouse = lambda _, records: send("logs", otlp.logs_request(records), records)
server.insert_traces_to_clickhouse = lambda _, records: send("traces", otlp.traces_request(records), records)
server.insert_metrics_to_clickhouse = lambda _, records: send("metrics", otlp.metrics_request(records)[0], records)
server.insert_audit_logs_to_clickhouse = refused
# The rows stay: each run has a store of its own.
server.truncate_logs_tables = server.truncate_traces_tables = server.truncate_metrics_tables = server.truncate_audit_tables = lambda *_: None
seed = seed_golden_dataset.seed
seed_golden_dataset.seed = lambda _: seed(os.environ["SEED_AT"])
app = server.app
