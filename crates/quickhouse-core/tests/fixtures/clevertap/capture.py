#!/usr/bin/env python3
"""Capture and scrub real CleverTap Data Export pages into test fixtures.

WHY THIS EXISTS
---------------
`source/clevertap.rs` implements one paging contract; a 2026-08-28 production
audit asserts a materially different one for the same region. Both are recorded
as "verified live". Neither is reproducible from this repository, because there
is no captured page — every unit test feeds the parser hand-written JSON that
encodes the same assumption as the code it tests, so a green suite proves
nothing about the vendor.

The two claims differ on things a single response settles outright:

  * which key carries the next cursor on a DATA page (`cursor` vs `next_cursor`)
  * whether `status` reads "partial" or "success" on a NON-FINAL page
  * how the final page signals that it is final
  * whether `{"status":"fail","code":2}` is fatal or means "poll again"
  * whether a rate limit arrives as HTTP 429 or as HTTP 200 with a fail body

This script captures those responses, scrubs them, and prints the verdict.

USAGE
-----
    export CLEVERTAP_ACCOUNT_ID=...
    export CLEVERTAP_PASSCODE=...
    python capture.py --event "App Launched" --date 2026-08-27 --region sg1

Add `--pages N` to walk further down the chain (default 3, which is the minimum
that distinguishes "non-final" from "final"). Nothing is written until the
scrubber has run and the leak assertions have passed.

WHAT IT WRITES
--------------
    create_success.json   the create-export response
    page_1.json           first data page
    page_mid.json         a middle page, if the chain is long enough
    page_terminal.json    the last page reached
    <name>.headers        status line + response headers for each of the above
    capture.json          machine-readable summary of the verdict

SAFETY
------
Auth headers are never written. Cursors are replaced with c1/c2/c3 because they
encode account state. A record keeps its shape and nothing else: every value
becomes a placeholder of the same type, and every key the vendor doesn't define
itself (profile properties, event names) becomes field_1, field_2, ... The
script refuses to write a file whose records hold anything else.
"""

from __future__ import annotations

import argparse
import json
import os
import pathlib
import re
import sys
import urllib.error
import urllib.parse
import urllib.request

HERE = pathlib.Path(__file__).resolve().parent

# Response headers worth keeping. Everything else is dropped rather than
# reviewed, because the interesting fact is the status line and the throttle
# hints, and an allowlist cannot leak a header nobody thought about.
KEEP_HEADERS = {
    "content-type",
    "retry-after",
    "x-ratelimit-limit",
    "x-ratelimit-remaining",
    "x-ratelimit-reset",
}

EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
LONG_DIGITS_RE = re.compile(r"\d{10,}")
# A long hex/base64-ish run is a token or a device id.
OPAQUE_TOKEN_RE = re.compile(r"\b[A-Fa-f0-9]{32,}\b|\b[A-Za-z0-9_-]{40,}\b")

# The record keys CleverTap defines, kept by name. An allowlist, because an
# account names its own profile properties and events: a list of names to
# redact can only hold the ones somebody thought of.
VENDOR_KEYS = {
    "profile", "event_props", "session_props", "ts",
    "df", "name", "push_token", "email", "phone", "all_identities", "identity",
    "profileData", "events", "os_version", "app_version", "make", "model",
    "platform", "objectId",
    "count", "first_seen", "last_seen",
    "session_source",
    "CT SDK Version", "CT Session Id", "CT OS Version", "CT App Version",
    "CT Source", "CT Network Carrier",
}
FIELD_RE = re.compile(r"field_\d+")
# Properties kept per map the account names itself; one real profile had 127
# events.
MAX_FIELDS = 3
PLACEHOLDER = "REDACTED"
# A record's own `ts` keeps its day, which the parser's test checks, and its
# packed yyyyMMddHHmmSS form. The time of day is one user's activity.
NOON = 120000


def request(url: str, account: str, passcode: str, body: bytes | None):
    """One HTTP call, returning (status, headers, raw body) without raising on 4xx/5xx."""
    req = urllib.request.Request(url, data=body, method="POST" if body else "GET")
    req.add_header("X-CleverTap-Account-Id", account)
    req.add_header("X-CleverTap-Passcode", passcode)
    if body:
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=120) as r:
            return r.status, dict(r.headers), r.read()
    except urllib.error.HTTPError as e:
        # The whole point: a non-2xx body is as interesting as a 2xx one.
        return e.code, dict(e.headers), e.read()


def scrub_text(s: str) -> str:
    """Redact what looks like an email, a token or a long number in a string
    outside `records`, such as a vendor error message."""
    for pattern in (EMAIL_RE, OPAQUE_TOKEN_RE, LONG_DIGITS_RE):
        s = pattern.sub(PLACEHOLDER, s)
    return s


def scrub_record(v, key: str = ""):
    """The shape of a record: its nesting, the vendor's keys and the JSON type
    of every value, with no value kept."""
    if isinstance(v, dict):
        out, fields = {}, 0
        for k, val in v.items():
            if k not in VENDOR_KEYS:
                fields += 1
                if fields > MAX_FIELDS:
                    continue
                k = f"field_{fields}"
            out[k] = scrub_record(val, k)
        return out
    if isinstance(v, list):
        return [scrub_record(x) for x in v[:MAX_FIELDS]]
    if isinstance(v, str):
        return PLACEHOLDER
    if v is None or isinstance(v, bool):  # bool first: it is an int subclass
        return None if v is None else False
    if isinstance(v, float):
        return 0.5
    if key == "ts" and len(str(v)) == 14:
        return v // 1_000_000 * 1_000_000 + NOON
    return 0


def scrub_page(doc: dict, cursor_alias: dict[str, str]) -> dict:
    """Reduce records to their shape and replace every cursor value with a
    stable alias."""
    out = {}
    for k, v in doc.items():
        if k in ("cursor", "next_cursor") and isinstance(v, str):
            out[k] = cursor_alias.setdefault(v, f"c{len(cursor_alias) + 1}")
        elif isinstance(v, str):
            out[k] = scrub_text(v)
        elif isinstance(v, (dict, list)):
            out[k] = scrub_record(v)
        else:
            out[k] = v
    return out


def leak_check(doc: dict) -> list[str]:
    """Why `doc` must not be written: anything in its records that isn't a
    placeholder, or an email, token or long number anywhere else."""
    problems = []

    def walk(v, path: str, key: str = "") -> None:
        if isinstance(v, dict):
            for k, val in v.items():
                if k not in VENDOR_KEYS and not FIELD_RE.fullmatch(k):
                    problems.append(f"a key the vendor doesn't define under {path}")
                walk(val, f"{path}.{k}", k)
        elif isinstance(v, list):
            for i, x in enumerate(v):
                walk(x, f"{path}[{i}]")
        elif v != scrub_record(v, key) or type(v) is not type(scrub_record(v, key)):
            problems.append(f"a value that isn't a placeholder at {path}")

    for k, v in doc.items():
        if isinstance(v, (dict, list)):
            walk(v, k)
        elif isinstance(v, str) and v != scrub_text(v):
            problems.append(f"an email, token or long number in {k}")
    return problems


def trim_records(doc: dict, keep: int) -> dict:
    """Keep only the first `keep` records, recording the true count.

    A real page carries thousands of records and megabytes of JSON. None of
    that is evidence about *paging* — the envelope is (`status`, which cursor
    key is present, that `records` is an array). Committing 3 MB per page to
    prove a cursor key would make the fixtures unreadable and the diff useless,
    so the array is truncated and the original length preserved alongside it.
    """
    if keep < 0 or not isinstance(doc.get("records"), list):
        return doc
    out = dict(doc)
    out["_records_total"] = len(doc["records"])
    out["records"] = doc["records"][:keep]
    return out


def write(name: str, doc: dict, status: int, headers: dict) -> None:
    text = json.dumps(doc, indent=2, ensure_ascii=False) + "\n"
    problems = leak_check(doc)
    if problems:
        sys.exit(f"REFUSING to write {name}: {'; '.join(problems)}")
    (HERE / f"{name}.json").write_text(text, encoding="utf-8")
    kept = {k: v for k, v in headers.items() if k.lower() in KEEP_HEADERS}
    meta = f"HTTP {status}\n" + "".join(f"{k}: {v}\n" for k, v in sorted(kept.items()))
    (HERE / f"{name}.headers").write_text(meta, encoding="utf-8")
    print(f"  wrote {name}.json + {name}.headers (HTTP {status})")


def describe(doc: dict) -> dict:
    """The three facts that settle the dispute, extracted from one page."""
    return {
        "status": doc.get("status"),
        "code": doc.get("code"),
        "has_cursor": "cursor" in doc,
        "has_next_cursor": "next_cursor" in doc,
        "record_count": len(doc["records"]) if isinstance(doc.get("records"), list) else None,
        "records_type": type(doc.get("records")).__name__,
    }


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--event", required=True, help='e.g. "App Launched"')
    ap.add_argument("--date", required=True, help="YYYY-MM-DD; used for both from and to")
    ap.add_argument("--region", default="sg1")
    ap.add_argument("--pages", type=int, default=3, help="how far down the chain to walk")
    ap.add_argument("--batch-size", type=int, default=5000)
    ap.add_argument("--keep-records", type=int, default=2,
                    help="records to keep per written fixture (the true count is preserved "
                         "as _records_total). The paging contract lives in the envelope, not "
                         "in thousands of rows.")
    args = ap.parse_args()

    account = os.environ.get("CLEVERTAP_ACCOUNT_ID")
    passcode = os.environ.get("CLEVERTAP_PASSCODE")
    if not account or not passcode:
        return int(bool(sys.stderr.write(
            "set CLEVERTAP_ACCOUNT_ID and CLEVERTAP_PASSCODE\n"
        ))) or 2

    if not re.fullmatch(r"[a-z0-9]+", args.region):
        sys.exit(f"invalid region {args.region!r}")
    base = f"https://{args.region}.api.clevertap.com"
    day = int(args.date.replace("-", ""))

    cursor_alias: dict[str, str] = {}
    summary: dict[str, object] = {"region": args.region, "date": args.date, "pages": []}

    # --- create export -----------------------------------------------------
    url = f"{base}/1/events.json?batch_size={args.batch_size}"
    body = json.dumps({"event_name": args.event, "from": day, "to": day}).encode()
    status, headers, raw = request(url, account, passcode, body)
    try:
        doc = json.loads(raw)
    except json.JSONDecodeError:
        sys.exit(f"create-export returned non-JSON (HTTP {status}): {raw[:200]!r}")
    summary["create"] = {"http": status, **describe(doc)}
    write("create_success", scrub_page(doc, cursor_alias), status, headers)

    cursor = doc.get("cursor") or doc.get("next_cursor")
    if not cursor:
        print("\nNo cursor on the create response — cannot page. Captured anyway.")
        (HERE / "capture.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
        return 1

    # --- walk the chain ----------------------------------------------------
    pages = []
    for i in range(args.pages):
        # The cursor is appended VERBATIM. CleverTap hands it back already
        # percent-encoded (observed sg1 2026-08-31: 1,928 chars of alnum plus
        # %2B/%2F/%3D and nothing else), so encoding it again turns %2B into
        # %252B and every page fetch returns HTTP 200 with
        # {"status":"fail","error":"Incorrect Usage","code":3}.
        page_url = f"{base}/1/events.json?cursor={cursor}"
        status, headers, raw = request(page_url, account, passcode, None)
        try:
            doc = json.loads(raw)
        except json.JSONDecodeError:
            print(f"  page {i + 1}: non-JSON (HTTP {status}): {raw[:200]!r}")
            break
        facts = {"http": status, **describe(doc)}
        pages.append((doc, status, headers, facts))
        summary["pages"].append(facts)
        print(f"  page {i + 1}: HTTP {status} status={facts['status']!r} "
              f"cursor={facts['has_cursor']} next_cursor={facts['has_next_cursor']} "
              f"records={facts['record_count']}")

        nxt = doc.get("next_cursor") or doc.get("cursor")
        if not nxt or nxt == cursor:
            break
        cursor = nxt

    if not pages:
        sys.exit("no data pages captured")

    write("page_1", trim_records(scrub_page(pages[0][0], cursor_alias), args.keep_records), pages[0][1], pages[0][2])
    if len(pages) > 2:
        mid = pages[len(pages) // 2]
        write("page_mid", trim_records(scrub_page(mid[0], cursor_alias), args.keep_records), mid[1], mid[2])
    last = pages[-1]
    write("page_terminal", trim_records(scrub_page(last[0], cursor_alias), args.keep_records), last[1], last[2])

    # --- the verdict -------------------------------------------------------
    print("\n" + "=" * 68)
    print("VERDICT")
    print("=" * 68)
    non_final = [f for (_, _, _, f) in pages[:-1]]
    if non_final:
        keys = {("next_cursor" if f["has_next_cursor"] else "cursor" if f["has_cursor"] else "NONE")
                for f in non_final}
        statuses = {f["status"] for f in non_final}
        print(f"  non-final pages carry the next cursor as : {', '.join(sorted(keys))}")
        print(f"  non-final page status                    : {', '.join(map(repr, sorted(map(str, statuses))))}")
    else:
        print("  only ONE page in the chain — cannot classify non-final behaviour.")
        print("  Re-run against a busier event or a larger date range.")
    tf = last[3]
    print(f"  terminal page status                     : {tf['status']!r}")
    print(f"  terminal page has cursor / next_cursor   : {tf['has_cursor']} / {tf['has_next_cursor']}")
    print()
    print("  Read that against the two competing claims in source/clevertap.rs.")
    print("  Whichever it contradicts is the one to stop believing.")

    (HERE / "capture.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    print(f"\n  summary -> {HERE / 'capture.json'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
