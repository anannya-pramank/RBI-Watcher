#!/usr/bin/env python3
"""
rbi_delta.py
Going-forward delta. Polls the RBI RSS feeds, extracts the integer id from each
item's <link>, and upserts the body straight from <description> (for the
notifications feed that description is the FULL notification HTML, so no page
fetch is needed). Cross-reference links (BS_ViewMasDirections?id=N) are pulled
from the same HTML into the lineage graph.

Because each feed is only a rolling window, an optional --probe walks the
integer id upward from the last-seen max until K consecutive misses, catching
anything published faster than the window since the previous run.

Usage:
  python rbi_delta.py                         # poll all 5 feeds
  python rbi_delta.py --feeds notification press_release
  python rbi_delta.py --probe                 # + upward id probe for endpointed types
  python rbi_delta.py --probe --miss-budget 8
"""

import argparse
import sys
from datetime import datetime, date

import feedparser

import rbi_common as rc


def entry_date(entry) -> date | None:
    if getattr(entry, "published_parsed", None):
        t = entry.published_parsed
        return date(t.tm_year, t.tm_mon, t.tm_mday)
    raw = entry.get("published") or entry.get("updated")
    if raw:
        try:
            from dateutil import parser as dtp
            return dtp.parse(raw, ignoretz=True).date()
        except Exception:
            return None
    return None


def classify(feed_type: str, title: str) -> tuple[str, str | None]:
    """Return (doc_type, kind_tag). Keep NotificationUser items as one id space."""
    if feed_type != "notification":
        return feed_type, None
    t = (title or "").strip().lower()
    if t.startswith("draft"):
        return "draft", "draft"
    if t.startswith("master direction"):
        return "notification", "master_direction_issuance"
    if "amendment direction" in t:
        return "notification", "amendment"
    return "notification", None


def poll_feed(conn, session, feed_type: str) -> int:
    url = rc.RSS_FEEDS[feed_type]
    try:
        resp = rc.polite_get(session, url)
        resp.raise_for_status()
    except Exception as exc:
        print(f"[{feed_type}] feed error ({url}): {exc}", file=sys.stderr)
        return 0

    parsed = feedparser.parse(resp.content)
    if parsed.bozo and not parsed.entries:
        print(f"[{feed_type}] unparseable / empty feed", file=sys.stderr)
        return 0

    max_id, stored, changed = 0, 0, 0
    for e in parsed.entries:
        link = rc.normalize_url(e.get("link", ""))
        m = rc._HREF_ID_RE.search(link)
        if not m:
            continue
        source_id = int(m.group(2))
        max_id = max(max_id, source_id)

        doc_type, kind = classify(feed_type, e.get("title", ""))
        body_html = e.get("description") or e.get("summary") or ""
        body_text = rc.clean_html(body_html)
        rbi_ref, dept_ref, dept_code = rc.parse_refs(body_text)

        doc = rc.Doc(
            doc_type=doc_type, source_id=source_id, url=link,
            title=(e.get("title") or "").strip() or None,
            rbi_ref_no=rbi_ref, dept_ref_no=dept_ref, dept_code=dept_code,
            pub_date=entry_date(e), body_html=body_html, body_text=body_text,
            raw_meta={"feed": feed_type, **({"kind": kind} if kind else {})},
        )
        _, was_changed = rc.store_document(conn, session, doc, link_html=body_html)
        stored += 1
        changed += int(was_changed)

    st = rc.get_state(conn, feed_type)
    rc.update_state(
        conn, st["doc_type"],
        max_source_id=max(max_id, st.get("max_source_id", 0)),
        last_delta_at=datetime.utcnow(),
    )
    print(f"[{feed_type}] items={stored} changed={changed} max_id={max_id}")
    return max_id


def probe_upward(conn, session, doc_type: str, miss_budget: int) -> None:
    if doc_type not in rc.DOC_ENDPOINTS:
        return
    st = rc.get_state(conn, doc_type)
    cur = (st.get("max_source_id") or 0) + 1
    misses, found, top = 0, 0, st.get("max_source_id") or 0
    print(f"[{doc_type}] probing upward from {cur} (miss budget {miss_budget})")
    while misses < miss_budget:
        try:
            doc_id = rc.fetch_and_store_by_id(conn, session, doc_type, cur)
        except Exception as exc:
            print(f"[{doc_type}] probe id={cur} error: {exc}", file=sys.stderr)
            doc_id = None
        if doc_id:
            found += 1
            top = cur
            misses = 0
        else:
            misses += 1
        cur += 1
    if top > (st.get("max_source_id") or 0):
        rc.update_state(conn, doc_type, max_source_id=top, last_delta_at=datetime.utcnow())
    print(f"[{doc_type}] probe found={found} new_max={top}")


def run(args):
    conn = rc.get_conn()
    session = rc.make_session()
    feeds = args.feeds or list(rc.RSS_FEEDS)
    try:
        for f in feeds:
            if f not in rc.RSS_FEEDS:
                print(f"unknown feed {f}", file=sys.stderr)
                continue
            poll_feed(conn, session, f)
        if args.probe:
            for dt in (args.probe_types or ["notification", "press_release", "speech"]):
                probe_upward(conn, session, dt, args.miss_budget)
        n = rc.resolve_links(conn)
        print(f"[resolve] linked {n} edges")
    finally:
        conn.close()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--feeds", nargs="*", default=None,
                    help=f"subset of {sorted(rc.RSS_FEEDS)} (default all)")
    ap.add_argument("--probe", action="store_true", help="upward id probe after feeds")
    ap.add_argument("--probe-types", nargs="*", default=None,
                    help="doc_types to probe (default notification press_release speech)")
    ap.add_argument("--miss-budget", type=int, default=5,
                    help="consecutive misses that end an upward probe")
    run(ap.parse_args())


if __name__ == "__main__":
    main()
