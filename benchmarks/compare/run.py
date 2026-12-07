"""Orchestrator for the head-to-head EL benchmark (see README.md).

    python run.py --out results/<date>/runs.json [--tools qh,sling,dlt_plain,dlt_cx,dlt_pa]
                  [--dests ch,bq] [--rounds 3] [--logs DIR]

Protocol:
  1. one untimed priming run per tool per destination (creates and fills the
     tool's own destination table);
  2. `--rounds` timed rounds; each round visits ClickHouse and BigQuery in turn
     (the first destination alternates every round), and the tool order is
     rotated every round.

Each run is a subprocess timed end to end (interpreter start included); peak
RSS is summed over its whole process tree, sampled every 0.2 s.

ClickHouse Cloud drops an insert block identical to one already stored in the
same table, so re-merging the same window into the same warm table would turn
every timed run after the first into parse-and-discard. Each timed ClickHouse
run therefore gets a fresh table that is already warm: a server-side copy of
the tool's primed table (verify.ch_copy_warm), made untimed just before the
run. system.part_log is then checked for the run's window to prove every row
was written and no block was deduplicated.

BigQuery has no such dedup, so its timed runs merge into the primed table
itself, as in earlier editions.

Resumable: every finished run is written to --out at once, and a run already
recorded as ok is skipped.
"""

from __future__ import annotations

import argparse
import glob
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time

import psutil

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import common as c
import verify as v

PY = sys.executable

TOOLS = {
    "qh": ["tools/quickhouse_tool.py"],
    "sling": ["tools/sling_tool.py"],
    "dlt_plain": ["tools/dlt_tool.py", "--variant", "plain"],
    "dlt_cx": ["tools/dlt_tool.py", "--variant", "connectorx"],
    "dlt_pa": ["tools/dlt_tool.py", "--variant", "pyarrow"],
}


def is_dlt(tool: str) -> bool:
    return tool.startswith("dlt")


def target_name(tool: str, dest: str, run: str) -> str:
    """The name passed as --table. ClickHouse: one per run (prime, r1, r2, ...).
    BigQuery: one per tool, merged into by every run."""
    if dest == "ch":
        return f"{c.PREFIX}{tool}_{run}"
    return f"{c.PREFIX}{tool}"


def ch_main_table(tool: str, name: str) -> str:
    # dlt's ClickHouse "dataset" is a table-name prefix joined with "___".
    return f"{name}___{c.SOURCE_TABLE_NAME}" if is_dlt(tool) else name


# ------------------------------------------------------------------ process

class TreeSampler(threading.Thread):
    def __init__(self, pid: int, interval: float = 0.2):
        super().__init__(daemon=True)
        self.pid, self.interval = pid, interval
        self.peak = 0
        self.max_load1 = 0.0
        self.stop_ev = threading.Event()

    def run(self):
        try:
            root = psutil.Process(self.pid)
        except psutil.NoSuchProcess:
            return
        while not self.stop_ev.is_set():
            total = 0
            try:
                procs = [root] + root.children(recursive=True)
            except psutil.NoSuchProcess:
                break
            for p in procs:
                try:
                    total += p.memory_info().rss
                except (psutil.NoSuchProcess, psutil.AccessDenied):
                    pass
            self.peak = max(self.peak, total)
            self.max_load1 = max(self.max_load1, os.getloadavg()[0])
            self.stop_ev.wait(self.interval)


def run_tool(tool: str, dest: str, table: str, log_path: str, key_src: str) -> dict:
    return run_cmd([PY] + TOOLS[tool] + ["--dest", dest, "--table", table], log_path, key_src)


def run_cmd(cmd: list[str], log_path: str, key_src: str | None = None) -> dict:
    """Run one measured subprocess (cwd: this directory)."""
    # Every tool process gets its own copy of the BigQuery key: one run's
    # clean-up must never delete a key file another run still uses.
    # BENCH_KEY_DIR keeps the copies beside the other secrets (default: TMPDIR).
    kdir = tempfile.mkdtemp(prefix="benchkey-", dir=os.environ.get("BENCH_KEY_DIR"))
    try:
        env = dict(os.environ, PYTHONUNBUFFERED="1")
        if key_src:
            key = os.path.join(kdir, "key.json")
            shutil.copyfile(key_src, key)
            os.chmod(key, 0o600)
            env["BENCH_BQ_KEY_FILE"] = key
        load_before = os.getloadavg()
        with open(log_path, "w") as log:
            t_start = time.time()
            t0 = time.monotonic()
            p = subprocess.Popen(cmd, cwd=HERE, env=env, stdout=log, stderr=subprocess.STDOUT)
            s = TreeSampler(p.pid)
            s.start()
            rc = p.wait()
            wall = time.monotonic() - t0
            t_end = time.time()
            s.stop_ev.set()
            s.join()
    finally:
        shutil.rmtree(kdir, ignore_errors=True)
    tool_result = None
    with open(log_path, errors="replace") as f:
        for line in f:
            if line.startswith("BENCH_RESULT "):
                tool_result = json.loads(line[len("BENCH_RESULT "):])
    return {"rc": rc, "wall_secs": round(wall, 3), "peak_rss_mb": round(s.peak / 1e6, 1),
            "t_start": t_start, "t_end": t_end, "load1_before": round(load_before[0], 2),
            "load1_max": round(s.max_load1, 2), "tool": tool_result}


# ------------------------------------------------------------------ schedule

def schedule(tools: list[str], dests: list[str], rounds: int) -> list[tuple[str, str, str]]:
    plan = []
    for d in dests:
        for t in tools:
            plan.append((t, d, "prime"))
    for r in range(1, rounds + 1):
        order = dests if r % 2 == 1 else list(reversed(dests))
        k = (r - 1) % len(tools)
        rot = tools[k:] + tools[:k]
        for d in order:
            for t in rot:
                plan.append((t, d, f"r{r}"))
    return plan


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("--tools", default="qh,sling,dlt_plain,dlt_cx,dlt_pa")
    ap.add_argument("--dests", default="ch,bq")
    ap.add_argument("--rounds", type=int, default=3)
    ap.add_argument("--logs", default=None)
    ap.add_argument("--retry-failed", action="store_true",
                    help="re-run entries recorded as failed (default: leave them failed)")
    a = ap.parse_args()
    tools, dests = a.tools.split(","), a.dests.split(",")
    logs = a.logs or os.path.join(os.path.dirname(os.path.abspath(a.out)), "logs")
    os.makedirs(logs, exist_ok=True)

    state = {"runs": {}, "source": None, "verify": {}}
    if os.path.exists(a.out):
        with open(a.out) as f:
            state = json.load(f)

    def save():
        tmp = a.out + ".tmp"
        with open(tmp, "w") as f:
            json.dump(state, f, indent=1, default=str)
        os.replace(tmp, a.out)

    if not state.get("source"):
        print("source aggregates ...", flush=True)
        state["source"] = v.source_aggregates()
        save()
    src = state["source"]
    expect = src["rows"]
    print("source:", src, flush=True)

    key_src = c.bq_key()
    cl = v.ch_client() if "ch" in dests else None
    bq = v.bq_client() if "bq" in dests else None
    email = None
    if bq:
        with open(key_src) as f:
            email = json.load(f)["client_email"]

    for tool, dest, run in schedule(tools, dests, a.rounds):
        k = f"{tool}|{dest}|{run}"
        prev = state["runs"].get(k)
        if prev and (prev.get("ok") or not a.retry_failed):
            continue
        if run != "prime" and not state["runs"].get(f"{tool}|{dest}|prime", {}).get("ok"):
            state["runs"][k] = {"ok": False, "skipped": "priming run failed"}
            save()
            continue
        table = target_name(tool, dest, run)
        entry: dict = {"tool": tool, "dest": dest, "run": run, "table": table}
        print(f"[{time.strftime('%H:%M:%S')}] {k} -> {table}", flush=True)
        try:
            if dest == "ch" and run != "prime":
                prime = target_name(tool, dest, "prime")
                if is_dlt(tool):
                    # the whole dlt dataset: data table plus its _dlt_* bookkeeping,
                    # not the staging dataset (dlt refills that every run)
                    srcs = [n for n, _ in v.ch_tables(cl, prime + "___")]
                else:
                    srcs = [prime]
                entry["warm_copy"] = [v.ch_copy_warm(cl, n, table + n[len(prime):]) for n in srcs]
            res = run_tool(tool, dest, table, os.path.join(logs, f"{tool}_{dest}_{run}.log"), key_src)
            entry.update(res)
            entry["ok"] = res["rc"] == 0
            if entry["ok"] and dest == "ch":
                main_t = ch_main_table(tool, table)
                names = [n for n, _ in v.ch_tables(cl, table)]
                entry["part_log"] = v.ch_part_log(cl, names, res["t_start"], res["t_end"], expect, main_t)
                if run != "prime" and not entry["part_log"]["ok"]:
                    entry["ok"] = False
                    entry["error"] = "part_log: rows missing or blocks deduplicated"
            if entry["ok"] and dest == "bq" and run != "prime":
                time.sleep(5)
                entry["bq_bytes"] = v.bq_bytes(bq, res["t_start"], res["t_end"], email)
        except Exception as e:  # noqa: BLE001 - keep going; the entry records why
            entry["ok"] = False
            entry["error"] = v.scrub(f"{type(e).__name__}: {e}")[:2000]
        state["runs"][k] = entry
        save()
        print(f"   ok={entry['ok']} wall={entry.get('wall_secs')} rss={entry.get('peak_rss_mb')}MB "
              f"{entry.get('error', '')}", flush=True)
        if is_dlt(tool):
            # The tool deletes its loaded packages; drop anything a failed run left.
            for d in glob.glob(os.path.join(c.env("BENCH_DLT_DIR"), f"{c.PREFIX}dlt_*_{dest}", "load")):
                shutil.rmtree(os.path.join(d, "loaded"), ignore_errors=True)

    # Verification after each tool's last timed run, per destination.
    last = f"r{a.rounds}"
    for tool in tools:
        for dest in dests:
            k = f"{tool}|{dest}"
            if state["verify"].get(k, {}).get("ok") or not state["runs"].get(f"{tool}|{dest}|{last}", {}).get("ok"):
                continue
            try:
                if dest == "ch":
                    got = v.ch_verify(cl, ch_main_table(tool, target_name(tool, dest, last)))
                else:
                    got = v.bq_verify(bq, target_name(tool, dest, last))
                got["ok"] = (got["rows"] == src["rows"] and got["distinct_pk"] == src["distinct_pk"]
                             and v.same_money(got["sum_money"], src["sum_money"]))
            except Exception as e:  # noqa: BLE001 - recorded in the results
                got = {"ok": False, "error": v.scrub(f"{type(e).__name__}: {e}")[:2000]}
            state["verify"][k] = got
            save()
            print("verify", k, got, flush=True)


if __name__ == "__main__":
    main()
