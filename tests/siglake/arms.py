"""The other SigNoz: the one whose answers are held against stock's.

`MIRROR_ARM` names it. `stock-otlp` is stock SigNoz again, with a ClickHouse of its own that is given its telemetry as
OTLP by SigNoz's own collector: what differs then is the comparison's own doing. `siglake` is this fork on Siglake.
"""

import os
import pathlib
import re
import subprocess
import tempfile
import time
from concurrent.futures import Future, ThreadPoolExecutor

import docker
import requests

from fixtures import clickhouse, keeper, migrator
from siglake import workspaces

ACROSS = "host.docker.internal"
STOCK_IMAGE = os.environ.get("MIRROR_STOCK_IMAGE", "signoz/signoz-community:v0.157.0")
FORK_IMAGE = os.environ.get("MIRROR_FORK_IMAGE", "signoz-on-siglake:v0.157.0")
COLLECTOR = "signoz/signoz-otel-collector:v0.144.17"
STATE = pathlib.Path(os.environ.get("MIRROR_STATE") or pathlib.Path(tempfile.gettempdir()) / "siglake-mirror").absolute()
SETTINGS = {
    "SIGNOZ_WEB_ENABLED": "false",
    "SIGNOZ_INSTRUMENTATION_LOGS_LEVEL": "debug",
    "SIGNOZ_PROMETHEUS_ACTIVE__QUERY__TRACKER_ENABLED": "false",
    "SIGNOZ_TOKENIZER_JWT_SECRET": "secret",
    "SIGNOZ_GLOBAL_INGESTION__URL": "https://ingest.test.signoz.cloud",
    "SIGNOZ_USER_PASSWORD_RESET_ALLOW__SELF": "true",
    "SIGNOZ_USER_PASSWORD_RESET_MAX__TOKEN__LIFETIME": "6h",
    "RULES_EVAL_DELAY": "0s",
    "SIGNOZ_ALERTMANAGER_SIGNOZ_POLL__INTERVAL": "5s",
    "SIGNOZ_ALERTMANAGER_SIGNOZ_ROUTE_GROUP__WAIT": "1s",
    "SIGNOZ_ALERTMANAGER_SIGNOZ_ROUTE_GROUP__INTERVAL": "5s",
    "SIGNOZ_CLOUDINTEGRATION_AGENT_VERSION": "v0.0.8",
    "SIGNOZ_QUERIER_SCHEMAMETADATASTORE_CACHE__TTL": "1ns",
    "SIGNOZ_SQLSTORE_PROVIDER": "sqlite",
    "SIGNOZ_SQLSTORE_SQLITE_MODE": "wal",
}


def remove(container) -> None:
    try:
        container.remove(force=True)
    except docker.errors.APIError as e:
        if e.status_code not in (404, 409):  # gone, or going
            raise


def post(url: str, message, headers: dict[str, str] | None = None) -> None:
    response = requests.request("POST", url, data=message.SerializeToString(), headers={"content-type": "application/x-protobuf"} | (headers or {}), timeout=60)
    assert response.status_code == 200, f"{url}: {response.status_code} {response.text}"


TABLES = {
    "logs": [("signoz_logs", t) for t in ("logs_v2", "logs_v2_resource", "tag_attributes_v2", "logs_attribute_keys", "logs_resource_keys")],
    "traces": [("signoz_traces", t) for t in ("signoz_index_v3", "traces_v3_resource", "tag_attributes_v2", "span_attributes_keys", "signoz_error_index_v2", "top_level_operations", "trace_summary", "dependency_graph_minutes_v2")],
    "metrics": [("signoz_metrics", t) for t in ("time_series_v4", "time_series_v4_6hrs", "time_series_v4_1day", "time_series_v4_1week", "samples_v4", "samples_v4_agg_5m", "samples_v4_agg_30m", "exp_hist", "metadata")],
}


def started(client, image: str, name: str, **settings):
    """A container of this name, which has no older one. The port that Docker chooses for it may be taken by a connection of
    the tests' own before it is bound: then it chooses again."""
    for tries in reversed(range(5)):
        try:
            return client.containers.run(image, name=name, detach=True, **settings)
        except docker.errors.APIError as error:
            if not tries or "address already in use" not in str(error):
                raise
            client.containers.get(name).remove(force=True)


def collector(client, name: str, network, config: pathlib.Path, environment: dict[str, str]) -> str:
    """The OTLP address of SigNoz's own collector, started anew."""
    try:
        client.containers.get(name).remove(force=True)
    except docker.errors.NotFound:
        pass
    container = started(
        client,
        COLLECTOR,
        name,
        entrypoint="/bin/sh",
        command=["-c", "/signoz-otel-collector --config=/etc/collector.yaml"],
        environment=environment,
        volumes={str(config): {"bind": "/etc/collector.yaml", "mode": "ro"}},
        network=network.id,
        ports={"4318/tcp": ("127.0.0.1", None), "13133/tcp": ("127.0.0.1", None)},
        extra_hosts={ACROSS: "host-gateway"},
    )
    for _ in range(240):
        container.reload()
        if container.status == "exited":
            raise RuntimeError(f"{name} ended: {container.logs(tail=30).decode()}")

        def port(inner):
            return (container.ports.get(f"{inner}/tcp") or [{}])[0].get("HostPort")

        try:
            if port(13133) and requests.request("GET", f"http://127.0.0.1:{port(13133)}", timeout=2).status_code == 200:
                return f"http://127.0.0.1:{port(4318)}"
        except requests.RequestException:
            pass
        time.sleep(0.1)
    raise TimeoutError(name)


class Collector:
    """SigNoz's own collector before a ClickHouse, with the exporters SigNoz is set up with."""

    def __init__(self, name: str, network, store) -> None:
        self.docker, self.name, self.network, self.store = docker.from_env(), name, network, store
        # It remembers which resources and keys it has written, so one that has seen its tables emptied is
        # started again before it is sent anything.
        self.starting: Future | None = None
        self.pool = ThreadPoolExecutor(1)

    def address(self) -> str:
        if self.starting is None:
            self.starting = self.pool.submit(self.start)
        return self.starting.result()

    def close(self) -> None:
        self.pool.shutdown(wait=True, cancel_futures=True)

    def post(self, kind: str, message) -> None:
        post(f"{self.address()}/v1/{kind}", message)

    def reset(self, kind: str) -> None:
        """Empty the tables of one kind that the tests' own teardown leaves as they are, or all of them."""
        cluster = self.store.env["SIGNOZ_TELEMETRYSTORE_CLICKHOUSE_CLUSTER"]
        for database, table in [*TABLES[kind], ("signoz_metadata", "attributes_metadata")]:
            self.store.conn.query(f"TRUNCATE TABLE {database}.{table} ON CLUSTER '{cluster}' SYNC")
        self.starting = self.pool.submit(self.start)

    def start(self) -> str:
        dsn = self.store.env["SIGNOZ_TELEMETRYSTORE_CLICKHOUSE_DSN"]
        config = STATE / f"{self.name}.yaml"
        config.parent.mkdir(parents=True, exist_ok=True)
        config.write_text(f"""
receivers: {{otlp: {{protocols: {{http: {{endpoint: 0.0.0.0:4318}}}}}}}}
exporters:
  clickhousetraces: {{datasource: "{dsn}/signoz_traces", use_new_schema: true, sending_queue: {{enabled: false}}}}
  signozclickhousemetrics: {{dsn: "{dsn}/signoz_metrics", enable_exp_hist: true, sending_queue: {{enabled: false}}}}
  clickhouselogsexporter: {{dsn: "{dsn}/signoz_logs", use_new_schema: true, sending_queue: {{enabled: false}}}}
  metadataexporter: {{dsn: "{dsn}/signoz_metadata", enabled: true, sending_queue: {{enabled: false}}}}
extensions: {{health_check: {{endpoint: 0.0.0.0:13133}}}}
service:
  extensions: [health_check]
  pipelines:
    traces: {{receivers: [otlp], exporters: [clickhousetraces, metadataexporter]}}
    metrics: {{receivers: [otlp], exporters: [signozclickhousemetrics, metadataexporter]}}
    logs: {{receivers: [otlp], exporters: [clickhouselogsexporter, metadataexporter]}}
""")
        return collector(self.docker, self.name, self.network, config, {})


class Arm:
    """One store with the SigNoz servers over it: more than one where a test wants another configuration."""

    name = ""
    image = ""

    def __init__(self, network, request, pytestconfig) -> None:
        self.docker = docker.from_env()
        self.network, self.request, self.pytestconfig = network, request, pytestconfig
        self.waiting: dict[str, int] = {}  # rows sent, by kind of telemetry
        self.servers = 0
        self.held: list[tuple] = []  # what was sent since each kind was last forgotten
        self.run = os.environ.get("MIRROR_SLOT", "one")  # what tells the containers and files of runs side by side apart

    def environment(self) -> dict[str, str]:
        raise NotImplementedError

    def server(self, key: str, overrides: dict | None) -> str:
        """The address of the server that answers for the stock one made under this key."""
        name = f"mirror-{self.name}-{self.run}-{key}"
        try:
            self.docker.containers.get(name).remove(force=True)
        except docker.errors.NotFound:
            pass
        state = STATE / f"{self.name}-{self.run}"
        state.mkdir(parents=True, exist_ok=True)
        state.chmod(0o777)
        if not self.request.config.getoption("--reuse") and not self.servers:
            for file in state.glob("signoz.db*"):
                file.unlink()
        self.servers += 1
        settings = SETTINGS | {"SIGNOZ_SQLSTORE_SQLITE_PATH": "/state/signoz.db"} | self.environment() | {k: str(v) for k, v in (overrides or {}).items()}
        container = started(
            self.docker,
            self.image,
            name,
            environment={k: v.lower() if v in ("True", "False") else v for k, v in settings.items()},
            volumes={str(state): {"bind": "/state", "mode": "rw"}},
            network=self.network.id,
            ports={"8080/tcp": ("127.0.0.1", None)},
            extra_hosts={ACROSS: "host-gateway"},
        )
        for _ in range(240):
            container.reload()
            if container.status == "exited":
                raise RuntimeError(f"{name} ended: {container.logs(tail=30).decode()}")
            port = (container.ports.get("8080/tcp") or [{}])[0].get("HostPort")
            try:
                if port and requests.request("GET", f"http://127.0.0.1:{port}/api/v2/healthz", timeout=2).status_code == 200:
                    return f"http://127.0.0.1:{port}"
            except requests.RequestException:
                pass
            time.sleep(0.25)
        raise TimeoutError(f"{name}: {container.logs(tail=30).decode()}")

    def send(self, kind: str, message, rows: int) -> None:
        self.held.append((kind, message, rows))
        self.post(kind, message, rows)

    def post(self, kind: str, message, rows: int) -> None:
        post(f"{self.otlp()}/v1/{kind}", message)
        self.waiting[kind] = self.waiting.get(kind, 0) + rows

    def close(self) -> None:
        for container in self.docker.containers.list(all=True, filters={"network": self.network.id}):
            if container.name.startswith("mirror-"):
                remove(container)

    def otlp(self) -> str:
        raise NotImplementedError

    def count(self, kind: str) -> int:
        raise NotImplementedError

    def settle(self) -> None:
        """Wait until all that was sent can be asked."""
        until = time.monotonic() + 60
        for kind, rows in list(self.waiting.items()):
            while (held := self.count(kind)) != rows:
                if time.monotonic() > until:
                    raise TimeoutError(f"{self.name}: {held} rows of {kind} can be asked, {rows} were sent")
                time.sleep(0.05)
        self.settled()

    def settled(self) -> None:
        pass

    def reset(self, kind: str) -> None:
        """Forget what was sent of one kind of telemetry, as the tests' own teardown truncates its tables."""
        raise NotImplementedError


class StockOTLP(Arm):
    name = "stock-otlp"
    image = STOCK_IMAGE

    def __init__(self, network, request, pytestconfig) -> None:
        super().__init__(network, request, pytestconfig)
        tmpfs = request.getfixturevalue("tmpfs")
        self.keeper = keeper.create_clickhouse_keeper(tmpfs=tmpfs, network=network, request=request, pytestconfig=pytestconfig, cache_key="keeperotlp")
        self.store = clickhouse.create_clickhouse(tmpfs=tmpfs, network=network, keeper=self.keeper, request=request, pytestconfig=pytestconfig, cache_key="clickhouseotlp")
        migrator.create_migrator(network=network, clickhouse=self.store, request=request, pytestconfig=pytestconfig, cache_key="migratorotlp")
        self.collector = Collector(f"mirror-{self.name}-{self.run}-collector", network, self.store)

    def environment(self) -> dict[str, str]:
        return self.store.env

    def otlp(self) -> str:
        return self.collector.address()

    def close(self) -> None:
        self.collector.close()
        super().close()

    def count(self, kind: str) -> int:
        asked = {
            "logs": "SELECT count() FROM signoz_logs.logs_v2",
            "traces": "SELECT count() FROM signoz_traces.signoz_index_v3",
            # A histogram is a sample for each bucket and a few more: what was sent is counted by those who sent it.
            "metrics": "SELECT (SELECT count() FROM signoz_metrics.samples_v4) + (SELECT count() FROM signoz_metrics.exp_hist)",
        }[kind]
        return int(self.store.conn.query(asked).result_rows[0][0])

    def settle(self) -> None:
        # The exporters answer once ClickHouse has the rows: no queue stands between.
        self.waiting.clear()

    def reset(self, kind: str) -> None:
        self.collector.reset(kind)
        self.waiting.pop(kind, None)
        self.held.clear()


class Siglake(Arm):
    """This fork on a Siglake that runs already (README.md says how). Rows are never deleted there: each reset is a new
    workspace, and the servers ask, and the collector sends, through doors (`workspaces`) that put the present one's
    name in what they say. The collector is SigNoz's own, set up as `deploy/siglake` says."""

    name = "siglake"
    image = FORK_IMAGE
    PROGRAM = os.environ.get("MIRROR_SIGLAKE", "siglake")
    TABLES = os.environ.get("MIRROR_TABLES", "file:///var/lib/siglake/tables")

    def __init__(self, network, request, pytestconfig) -> None:
        super().__init__(network, request, pytestconfig)
        self.run_of = f"{int(time.time()):x}"
        self.door = workspaces.Door(os.environ.get("MIRROR_READER", "http://127.0.0.1:7280"), STATE / f"asked-{self.run}.jsonl")
        self.made = 0
        self.fresh()
        sending = workspaces.Sending(os.environ.get("MIRROR_INGEST", "http://127.0.0.1:4318"), lambda: self.workspace)
        self.address = collector(
            self.docker, f"mirror-{self.name}-{self.run}-collector", network, pathlib.Path(__file__).parents[2] / "deploy/siglake/otel-collector-config.yaml",
            {"SIGLAKE_INGEST": f"http://{ACROSS}:{sending.port}", "SIGLAKE_WORKSPACE": workspaces.STANDS_FOR, "SIGLAKE_BATCH": "50ms"},
        )  # fmt: skip

    def fresh(self) -> None:
        self.made += 1
        self.workspace = f"t{self.run_of}{re.sub(r'[^a-z0-9]', '', self.run.lower())}x{self.made}"
        subprocess.run([self.PROGRAM, "create-workspace", self.workspace, "--tables-root", self.TABLES], check=True, capture_output=True)
        self.door.workspace = self.workspace
        self.waiting.clear()

    def environment(self) -> dict[str, str]:
        return {
            "SIGNOZ_TELEMETRYSTORE_PROVIDER": "siglake",
            "SIGNOZ_TELEMETRYSTORE_SIGLAKE_ENDPOINT": f"http://{ACROSS}:{self.door.port}",
            "SIGNOZ_TELEMETRYSTORE_SIGLAKE_WORKSPACE": workspaces.STANDS_FOR,
            "SIGNOZ_TELEMETRYSTORE_SIGLAKE_KEYS__TTL": os.environ.get("MIRROR_TTL", "1ns"),
            "SIGNOZ_TELEMETRYSTORE_SIGLAKE_KEYS__LOOKBACK": os.environ.get("MIRROR_LOOKBACK", "0"),
        }

    def otlp(self) -> str:
        return self.address

    def count(self, kind: str) -> int:
        return int(self.door.ask(f"select count(*) as n from {self.workspace}.{kind}")[0]["n"])

    def reset(self, kind: str) -> None:
        if not self.waiting.get(kind):
            return
        self.settle()  # what the collector still holds belongs to the workspace that is left
        self.held = [sent for sent in self.held if sent[0] != kind]
        self.fresh()
        for sent in self.held:
            self.post(*sent)


ARMS = {arm.name: arm for arm in (StockOTLP, Siglake)}
