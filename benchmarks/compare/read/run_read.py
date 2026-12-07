"""Read-to-Arrow comparison: quickhouse.read() vs connectorx.read_sql().

    python read/run_read.py --out results/<date>/read.json [--parallel 4] [--rounds 3]

Four configurations: each tool single-stream, and each partitioned on the
primary key at the same parallelism. One untimed run each, then `--rounds`
timed rounds with the configuration order rotated every round. Measured from
outside the process like run.py (wall clock incl. interpreter start, peak RSS
of the process tree every 0.2 s). Resumable like run.py.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, HERE)
import run as r
import verify as v


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("--parallel", type=int, default=os.cpu_count() or 4)
    ap.add_argument("--rounds", type=int, default=3)
    a = ap.parse_args()
    logs = os.path.join(os.path.dirname(os.path.abspath(a.out)), "logs")
    os.makedirs(logs, exist_ok=True)

    state = {"runs": {}, "source": None}
    if os.path.exists(a.out):
        with open(a.out) as f:
            state = json.load(f)

    def save():
        with open(a.out + ".tmp", "w") as f:
            json.dump(state, f, indent=1, default=str)
        os.replace(a.out + ".tmp", a.out)

    if not state.get("source"):
        state["source"] = v.source_aggregates()
        save()
    src = state["source"]

    configs = [("qh", 1), ("cx", 1), ("qh", a.parallel), ("cx", a.parallel)]
    plan = [(t, n, "prime") for t, n in configs]
    for rd in range(1, a.rounds + 1):
        k = (rd - 1) % len(configs)
        plan += [(t, n, f"r{rd}") for t, n in configs[k:] + configs[:k]]

    for tool, n, run in plan:
        key = f"{tool}|p{n}|{run}"
        if state["runs"].get(key, {}).get("ok"):
            continue
        print(f"[{time.strftime('%H:%M:%S')}] {key}", flush=True)
        cmd = [r.PY, "read/read_arrow.py", "--tool", tool, "--parallel", str(n)]
        try:
            res = r.run_cmd(cmd, os.path.join(logs, f"read_{tool}_p{n}_{run}.log"))
            res["ok"] = res["rc"] == 0 and res["tool"] is not None
            t = res.get("tool") or {}
            res["correct"] = (t.get("num_rows") == src["rows"] and t.get("distinct_pk") == src["distinct_pk"]
                              and t.get("sum_money") is not None and v.same_money(t["sum_money"], src["sum_money"]))
        except Exception as e:  # noqa: BLE001 - recorded in the results
            res = {"ok": False, "error": v.scrub(f"{type(e).__name__}: {e}")[:2000]}
        res.update(tool_name=tool, parallel=n, run=run)
        state["runs"][key] = res
        save()
        print(f"   ok={res['ok']} wall={res.get('wall_secs')} rss={res.get('peak_rss_mb')}MB "
              f"correct={res.get('correct')}", flush=True)


if __name__ == "__main__":
    main()
