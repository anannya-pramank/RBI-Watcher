#!/usr/bin/env python3
"""
rbi_backfill.py
Historical backfill by walking the integer ID space of a doc_type
(NotificationUser Id / BS_PressReleaseDisplay prid / ...), top-down to 1.

Resumable: progress is persisted to rbi_ingest_state.backfill_cursor after
every checkpoint, so a run killed by a GitHub Actions timeout picks up where
it left off. Gaps (withdrawn/hidden ids) are skipped, never fatal.

Usage:
  python rbi_backfill.py --type notification --max 13553 --limit 500 --max-seconds 3000
  python rbi_backfill.py --type press_release            # resume; ceiling auto-discovered
  python rbi_backfill.py --type notification --resolve   # only relink edges

Notes:
  * --max sets the ceiling on the FIRST run. Afterwards the cursor persists.
  * Ceiling auto-discovery reads the top id from the doc_type's RSS feed when
    one exists (notification/press_release/speech); otherwise pass --max.
  * Master Directions live in the BS_ViewMasDirections id space — run
    `--type master_direction --max <N>` separately; those ids are what the
    amendment edges point at, so back-filling them resolves the lineage graph.
"""

import argparse
import sys
import time
from datetime import datetime

import feedparser

import rbi_common as rc


def discover_ceiling(session, doc_type: str) -> int | None:
    feed_url = rc.RSS_FEEDS.get(doc_type)
    if not feed_url:
        return None
    resp = rc.polite_get(session, feed_url)
    resp.raise_for_status()
    parsed = feedparser.parse(resp.content)
    top = 0
    for e in parsed.entries:
        m = rc._HREF_ID_RE.search(e.get("link", ""))
        if m:
            top = max(top, int(m.group(2)))
    return top or None


def run(args):
    conn = rc.get_conn()
    session = rc.make_session()
    doc_type = args.type

    if args.resolve:
        n = rc.resolve_links(conn)
        print(f"[resolve] linked {n} edges")
        return

    if doc_type not in rc.DOC_ENDPOINTS:
        sys.exit(f"no single-item endpoint for doc_type={doc_type}")

    state = rc.get_state(conn, doc_type)

    # ceiling / starting cursor
    ceiling = args.max or state.get("max_source_id") or discover_ceiling(session, doc_type)
    if not ceiling:
        sys.exit("could not determine ceiling; pass --max N")
    cursor = state.get("backfill_cursor") or ceiling
    if cursor <= 0:
        print(f"[{doc_type}] backfill already complete")
        return
    rc.update_state(conn, doc_type, max_source_id=max(ceiling, state.get("max_source_id", 0)))

    print(f"[{doc_type}] walking {cursor} -> 1 (ceiling {ceiling})")
    started = time.time()
    stored = misses = seen = 0
    checkpoint_every = 25

    try:
        while cursor >= 1:
            if args.limit and seen >= args.limit:
                print(f"[{doc_type}] hit --limit {args.limit}")
                break
            if args.max_seconds and time.time() - started >= args.max_seconds:
                print(f"[{doc_type}] hit --max-seconds {args.max_seconds}")
                break
            try:
                doc_id = rc.fetch_and_store_by_id(conn, session, doc_type, cursor)
                if doc_id:
                    stored += 1
                else:
                    misses += 1
            except Exception as exc:  # log + continue; don't lose the run on one bad id
                misses += 1
                print(f"[{doc_type}] id={cursor} error: {exc}", file=sys.stderr)

            seen += 1
            cursor -= 1
            if seen % checkpoint_every == 0:
                rc.update_state(conn, doc_type, backfill_cursor=cursor)
                print(f"[{doc_type}] …at {cursor}  stored={stored} miss={misses}")
    finally:
        complete = cursor < 1
        rc.update_state(conn, doc_type,
                        backfill_cursor=max(cursor, 0),
                        backfill_complete=complete,
                        last_backfill_at=datetime.utcnow())
        rc.resolve_links(conn)
        conn.close()
        print(f"[{doc_type}] done. stored={stored} miss={misses} "
              f"next_cursor={max(cursor,0)} complete={complete}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--type", required=True, choices=sorted(rc.DOC_ENDPOINTS),
                    help="doc_type to backfill")
    ap.add_argument("--max", type=int, default=None, help="ceiling id (first run)")
    ap.add_argument("--limit", type=int, default=None, help="max ids this run")
    ap.add_argument("--max-seconds", type=int, default=None,
                    help="stop gracefully after N seconds (Actions budget)")
    ap.add_argument("--resolve", action="store_true", help="only relink edges, then exit")
    run(ap.parse_args())


if __name__ == "__main__":
    main()
