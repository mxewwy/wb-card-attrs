"""Collect startup, recovery, logging and Grafana evidence on an isolated Compose project."""
import base64
import concurrent.futures
import json
import math
import os
import pathlib
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from datetime import datetime, timezone

ROOT = pathlib.Path(__file__).resolve().parents[1]
OUT = pathlib.Path(sys.argv[1]).resolve() / "acceptance"
OUT.mkdir(parents=True, exist_ok=True)
os.chdir(ROOT)
VARIANT = os.environ.get("VARIANT", "2")
BASE = "http://127.0.0.1:8080"
GRAFANA = "http://127.0.0.1:3000"
COMPOSE = ["docker", "compose", "--env-file", f"deploy/variants/{VARIANT}.env",
           "-f", "deploy/docker-compose.yml", "-f", "deploy/docker-compose.observability.yml"]
MAKE = ["make", f"VARIANT={VARIANT}", "CORE=core"]
summary = {"variant": VARIANT, "utc": datetime.now(timezone.utc).isoformat(),
           "commit": os.environ.get("GITHUB_SHA"), "steps": {}}


def save(name, value):
    (OUT / name).write_text(json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False) + "\n",
                            encoding="utf-8")


def record(name, value):
    summary["steps"][name] = value
    save("acceptance.json", summary)
    print(f"{name}: {value}", flush=True)


def cmd(*args, stdin=None):
    return subprocess.run(args, input=stdin, check=True, text=True)


def output(*args):
    return subprocess.check_output(args, text=True)


def req(url, *, data=None, headers=None, raw=False, timeout=4):
    request = urllib.request.Request(url, data=data, headers=headers or {})
    with urllib.request.urlopen(request, timeout=timeout) as response:
        payload = response.read()
        return payload.decode("utf-8") if raw else json.loads(payload)


def until(description, deadline, probe):
    last = "condition false"
    while time.monotonic() < deadline:
        try:
            value = probe()
            if value and time.monotonic() <= deadline:
                return value
        except (urllib.error.URLError, OSError, ValueError, TimeoutError) as error:
            last = str(error)
        time.sleep(0.25)
    raise RuntimeError(f"{description}: deadline expired ({last})")


def health():
    value = req(BASE + "/health", timeout=1)
    return value if value.get("status") == "ok" else False


def readiness(label, operation):
    start = time.monotonic()
    operation()
    value = until(label, start + 60, health)
    record(label, {"seconds": round(time.monotonic() - start, 3), "health": value})


def metrics():
    return req(BASE + "/metrics", raw=True)


def series(text, metric):
    return [float(row.split()[1]) for row in text.splitlines()
            if row.startswith(metric + " ") or row.startswith(metric + "{")]


def bootstrap_check(label):
    fixture = [json.loads(row) for row in (ROOT / "deploy/data/bootstrap.jsonl")
               .read_text(encoding="utf-8").splitlines() if row.strip()]
    ids = sorted(row["article"] for row in fixture)
    if len(set(ids)) != 1000 or len(ids) != 1000 or any(r["version"] != 1 for r in fixture):
        raise ValueError("bootstrap fixture must contain 1000 distinct version-1 articles")

    def get_version(article):
        row = req(BASE + f"/v1/articles/{article}/state")
        if (row["article"], row["version"], row["source"]) != (article, 1, "base"):
            raise ValueError(f"{label}: unexpected article/state: {row}")
        return [article, row["version"]]

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        rows = list(pool.map(get_version, ids))
    raw = metrics()
    if series(raw, "dataset_rows") != [1000]:
        raise ValueError("gateway dataset_rows does not match fixture")
    save(label + ".json", rows)
    record(label, {"verified_via_state": len(rows), "version": 1, "dataset_rows": 1000})
    return ids[0]


def dc_logs(service):
    raw = output(*COMPOSE, "logs", "--no-color", "--no-log-prefix", service)
    (OUT / (service + ".jsonl")).write_text(raw, encoding="utf-8")
    rows = [json.loads(line) for line in raw.splitlines() if line.strip()]
    if not rows or any(not {"ts", "level", "msg", "event"} <= row.keys() for row in rows):
        raise ValueError(f"invalid structured log from {service}")
    return rows


def dashboard_check(article):
    token = base64.b64encode(b"admin:admin").decode("ascii")  # disposable local defaults
    headers = {"Authorization": f"Basic {token}"}
    dashboard = until("Grafana dashboard", time.monotonic() + 45,
                      lambda: req(GRAFANA + "/api/dashboards/uid/card-attrs", headers=headers))
    panels = dashboard["dashboard"]["panels"]
    panel = next(p for p in panels for t in (p.get("targets") or [])
                 if "http_requests_total" in t.get("expr", "") and "/v1/attrs/batch" in t["expr"])
    expr = next(t["expr"] for t in panel["targets"] if "http_requests_total" in t.get("expr", ""))
    query = GRAFANA + "/api/datasources/proxy/uid/prometheus/api/v1/query?" + urllib.parse.urlencode({"query": expr})
    key = "stage4-acceptance"
    def probe():
        body = json.dumps({"articles": [article]}).encode()
        req(BASE + "/v1/attrs/batch", data=body, headers={"Content-Type": "application/json",
                                                        "X-Request-Id": key})
        response = req(query, headers=headers)
        return response if response.get("status") == "success" and any(
            t["metric"].get("status") == "200" and float(t["value"][1]) > 0
            for t in response["data"]["result"]) else False
    result = until("loaded Grafana panel with batch traffic", time.monotonic() + 65, probe)
    save("grafana-panel.json", {"dashboard_uid": dashboard["dashboard"]["uid"], "panel": panel["title"],
                               "expression": expr, "response": result})
    raw = metrics()
    (OUT / "metrics.txt").write_text(raw, encoding="utf-8")
    bp = series(raw, "dataset_bytes_per_row")
    if len(bp) != 1 or not 0 < bp[0] <= 64 or not math.isfinite(bp[0]):
        raise ValueError(f"dataset_bytes_per_row: {bp}")
    record("grafana", {"panel": panel["title"], "http_200_series_positive": True,
                        "dataset_bytes_per_row": bp[0]})
    return key


def run():
    if not os.environ.get("COMPOSE_PROJECT_NAME") or (
            os.environ.get("GITHUB_ACTIONS") != "true" and os.environ.get("WB_DISPOSABLE_STAGE4") != "yes"):
        raise SystemExit("Set COMPOSE_PROJECT_NAME for a disposable project; outside Actions also set WB_DISPOSABLE_STAGE4=yes.")
    if VARIANT != "2" or os.environ.get("CORE", "core") != "core":
        raise SystemExit("This evidence matrix is for VARIANT=2 and CORE=core only.")
    for label in ("first", "second"):
        cmd(*MAKE, "down", "WITH=observability")
        readiness(label + "-clean-start", lambda: cmd(*MAKE, "up"))
        article = bootstrap_check(label + "-bootstrap")
    cid = output(*COMPOSE, "ps", "-q", "core").strip()
    info = json.loads(output("docker", "inspect", cid))[0]
    user = info["Config"]["User"].split(":")[0]
    mount = next(m for m in info["Mounts"] if m["Destination"] == "/data/snapshots")
    if user in ("", "0", "root") or mount["Type"] != "volume" or not mount["RW"]:
        raise ValueError("core must run non-root on a named, writable snapshot volume")
    record("core-volume", {"user": user, "volume": mount["Name"], "writable": mount["RW"]})
    until("completed initial snapshot", time.monotonic() + 30,
          lambda: (health() or {}).get("snapshot", {}).get("version", 0) >= 1)
    cmd(*COMPOSE, "stop", "app", "core")
    readiness("warm-restart", lambda: cmd(*COMPOSE, "start", "core", "app"))
    logs = dc_logs("app")
    restored = [r for r in logs if r["event"] == "snapshot_loaded" and r.get("result") == "ok"
                and r.get("version", 0) > 0]
    if not restored:
        raise ValueError("warm restart did not log snapshot_loaded/ok")
    record("restored", {"result": "ok", "version": restored[-1]["version"]})
    cmd(*MAKE, "up-observability")
    key = dashboard_check(article)

    ev = {"event_id": str(uuid.uuid4()), "schema_version": 1, "article": article, "version": 2,
          "occurred_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")}
    cmd(*COMPOSE, "exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-producer.sh",
        "--bootstrap-server", "kafka:9092", "--topic", "card-events", stdin=json.dumps(ev) + "\n")
    until("Kafka update applied", time.monotonic() + 30,
          lambda: req(BASE + f"/v1/articles/{article}/state")["version"] == 2)
    app = dc_logs("app")
    core = dc_logs("core")
    event = next(r for r in app if r.get("event_id") == ev["event_id"] and r.get("result") == "applied"
                 and r.get("topic") == "card-events" and r.get("partition", -1) >= 0 and r.get("offset", -1) >= 0)
    batch = next(r for r in app if r.get("event") == "batch" and r.get("request_id") == key)
    save("correlation.json", {"batch": batch, "card": event, "snapshot": restored[-1],
                              "core_start": next(r for r in core if r["event"] == "service")})
    record("structured-logs", {"app_rows": len(app), "core_rows": len(core), "request_id": key,
                                "partition": event["partition"], "offset": event["offset"]})
    summary["passed"] = True


if __name__ == "__main__":
    try:
        run()
    finally:
        save("acceptance.json", summary)
