"""
rbi_common.py
Shared plumbing for the RBI corpus pipeline (backfill + delta).

Design mirrors the CERC/APTEL + IRDAI stacks:
  * psycopg2 -> Supabase Postgres (pgvector)
  * requests.Session with retry/backoff + polite delay (RBI has bot detection)
  * HTML clean (RSS <description> or .aspx body) -> chunk -> MiniLM embed
  * PyMuPDF text extraction with a Tesseract OCR fallback for scanned PDFs
  * upsert on the natural key (doc_type, source_id); content-hash skips re-embed
  * cross-reference link extraction (BS_ViewMasDirections?id=N -> lineage edges)

Env:
  RBI_DB_DSN   Postgres DSN. Supabase pooler quirk: host ...pooler.supabase.com,
               port 6543, and URL-encode '@' in the password as %40, e.g.
               postgresql://postgres.<ref>:p%40ss@aws-0-<region>.pooler.supabase.com:6543/postgres
  RBI_EMBED    "0" to skip embedding (ingest text only), default "1".
  RBI_DELAY    seconds between HTTP requests, default "1.0".
  RBI_UA       override User-Agent.
"""

from __future__ import annotations

import hashlib
import os
import re
import time
from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Iterable, Optional

import psycopg2
import psycopg2.extras
import requests
from bs4 import BeautifulSoup
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

BASE = "https://www.rbi.org.in"
PDF_MIN_CHARS = 200          # below this, treat a PDF as scanned -> OCR
CHUNK_CHARS = 1200
CHUNK_OVERLAP = 150

# Single-item endpoint per doc_type: (path, id_param, url_suffix)
DOC_ENDPOINTS = {
    "notification":     ("Scripts/NotificationUser.aspx",             "Id",   "&Mode=0"),
    "master_direction": ("Scripts/BS_ViewMasDirections.aspx",         "id",   ""),
    "master_circular":  ("Scripts/BS_ViewMasterCirculardetails.aspx", "id",   ""),
    "press_release":    ("Scripts/BS_PressReleaseDisplay.aspx",        "prid", ""),
    "speech":           ("Scripts/BS_SpeechesView.aspx",              "Id",   ""),
    "faq":              ("Scripts/FAQView.aspx",                      "Id",   ""),
}

# RSS delta feeds (see rbi_delta.py). Casing is RBI's own -- confirm on first pull.
RSS_FEEDS = {
    "notification":  "https://www.rbi.org.in/notifications_rss.xml",
    "press_release": "https://www.rbi.org.in/pressreleases_rss.xml",
    "speech":        "https://www.rbi.org.in/speeches_rss.xml",
    "publication":   "https://www.rbi.org.in/Publication_rss.xml",
    "tender":        "https://www.rbi.org.in/tenders_rss.xml",
}

# Content containers to try on a single .aspx page, in order. RBI wraps the
# notification body in a table.td (same markup the RSS description carries).
# Eyeball one page and tune if extraction comes back thin.
CONTENT_SELECTORS = ["table.td", "td.tablecontent", "#divContent", "#content"]

DEFAULT_UA = os.environ.get(
    "RBI_UA",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/125.0 Safari/537.36",
)
DELAY = float(os.environ.get("RBI_DELAY", "1.0"))
EMBED_ENABLED = os.environ.get("RBI_EMBED", "1") != "0"


# ───────────────────────── data model ─────────────────────────
@dataclass
class Doc:
    doc_type: str
    source_id: int
    url: str
    title: Optional[str] = None
    rbi_ref_no: Optional[str] = None
    dept_ref_no: Optional[str] = None
    dept_code: Optional[str] = None
    pub_date: Optional[date] = None
    status: str = "active"
    body_html: Optional[str] = None
    body_text: Optional[str] = None
    pdf_url: Optional[str] = None
    pdf_sha256: Optional[str] = None
    from_ocr: bool = False
    raw_meta: dict = field(default_factory=dict)


@dataclass
class Link:
    link_type: str          # amends | supersedes | modifies | withdraws | refers_to
    tgt_doc_type: str
    tgt_source_id: int
    detected_via: str = "body_href"


# ───────────────────────── http ─────────────────────────
def make_session() -> requests.Session:
    s = requests.Session()
    retry = Retry(
        total=5, connect=5, read=5, backoff_factor=1.5,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset(["GET"]), respect_retry_after_header=True,
    )
    s.mount("https://", HTTPAdapter(max_retries=retry))
    s.mount("http://", HTTPAdapter(max_retries=retry))
    s.headers.update({"User-Agent": DEFAULT_UA, "Accept-Language": "en-IN,en;q=0.9"})
    return s


def polite_get(session: requests.Session, url: str, **kw) -> requests.Response:
    time.sleep(DELAY)
    return session.get(url, timeout=kw.pop("timeout", 45), **kw)


def build_url(doc_type: str, source_id: int) -> str:
    path, param, suffix = DOC_ENDPOINTS[doc_type]
    return f"{BASE}/{path}?{param}={source_id}{suffix}"


def normalize_url(url: str) -> str:
    if url.startswith("//"):
        url = "https:" + url
    url = url.replace("http://", "https://")
    url = re.sub(r"https://(www\.)?rbi\.org\.in", BASE, url, flags=re.I)
    return url


# ───────────────────────── db ─────────────────────────
def get_conn():
    dsn = os.environ["RBI_DB_DSN"]
    conn = psycopg2.connect(dsn)
    conn.autocommit = False
    try:
        from pgvector.psycopg2 import register_vector
        register_vector(conn)
    except Exception:
        pass  # embeddings disabled or pgvector adapter absent
    return conn


def get_state(conn, doc_type: str) -> dict:
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("select * from rbi_ingest_state where doc_type=%s", (doc_type,))
        row = cur.fetchone()
        if row is None:
            cur.execute(
                "insert into rbi_ingest_state (doc_type) values (%s) returning *",
                (doc_type,),
            )
            row = cur.fetchone()
            conn.commit()
        return dict(row)


def update_state(conn, doc_type: str, **fields):
    if not fields:
        return
    cols = ", ".join(f"{k}=%s" for k in fields)
    with conn.cursor() as cur:
        cur.execute(
            f"update rbi_ingest_state set {cols} where doc_type=%s",
            (*fields.values(), doc_type),
        )
    conn.commit()


def upsert_document(conn, doc: Doc) -> tuple[int, bool]:
    """Insert/update on (doc_type, source_id). Returns (document_id, changed)."""
    content_hash = hashlib.sha256((doc.body_text or "").encode("utf-8")).hexdigest()
    with conn.cursor() as cur:
        cur.execute(
            "select id, content_hash from rbi_documents where doc_type=%s and source_id=%s",
            (doc.doc_type, doc.source_id),
        )
        existing = cur.fetchone()
        if existing and existing[1] == content_hash:
            cur.execute("update rbi_documents set fetched_at=now() where id=%s", (existing[0],))
            conn.commit()
            return existing[0], False

        cur.execute(
            """
            insert into rbi_documents
              (doc_type, source_id, url, title, rbi_ref_no, dept_ref_no, dept_code,
               pub_date, status, body_html, body_text, pdf_url, pdf_sha256,
               from_ocr, content_hash, raw_meta, fetched_at, updated_at)
            values (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,now(),now())
            on conflict (doc_type, source_id) do update set
               url=excluded.url, title=excluded.title, rbi_ref_no=excluded.rbi_ref_no,
               dept_ref_no=excluded.dept_ref_no, dept_code=excluded.dept_code,
               pub_date=excluded.pub_date, status=excluded.status,
               body_html=excluded.body_html, body_text=excluded.body_text,
               pdf_url=excluded.pdf_url, pdf_sha256=excluded.pdf_sha256,
               from_ocr=excluded.from_ocr, content_hash=excluded.content_hash,
               raw_meta=excluded.raw_meta, fetched_at=now(), updated_at=now()
            returning id
            """,
            (doc.doc_type, doc.source_id, doc.url, doc.title, doc.rbi_ref_no,
             doc.dept_ref_no, doc.dept_code, doc.pub_date, doc.status, doc.body_html,
             doc.body_text, doc.pdf_url, doc.pdf_sha256, doc.from_ocr, content_hash,
             psycopg2.extras.Json(doc.raw_meta)),
        )
        doc_id = cur.fetchone()[0]
    conn.commit()
    return doc_id, True


def upsert_chunks(conn, document_id: int, chunks: list[str], embeddings: list | None):
    with conn.cursor() as cur:
        cur.execute("delete from rbi_chunks where document_id=%s", (document_id,))
        for i, text in enumerate(chunks):
            emb = embeddings[i] if embeddings is not None else None
            emb_lit = None if emb is None else "[" + ",".join(f"{x:.6f}" for x in emb) + "]"
            cur.execute(
                """insert into rbi_chunks (document_id, chunk_index, chunk_text,
                                           token_count, embedding)
                   values (%s,%s,%s,%s,%s::vector)""",
                (document_id, i, text, len(text.split()), emb_lit),
            )
    conn.commit()


def upsert_links(conn, src_document_id: int, links: list[Link]):
    if not links:
        return
    with conn.cursor() as cur:
        for lk in links:
            cur.execute(
                """
                insert into rbi_document_links
                  (src_document_id, link_type, tgt_doc_type, tgt_source_id, detected_via)
                values (%s,%s,%s,%s,%s)
                on conflict (src_document_id, link_type, tgt_doc_type, tgt_source_id)
                  do nothing
                """,
                (src_document_id, lk.link_type, lk.tgt_doc_type, lk.tgt_source_id, lk.detected_via),
            )
    conn.commit()


def resolve_links(conn) -> int:
    """Point unresolved edges at documents that have since been ingested."""
    with conn.cursor() as cur:
        cur.execute(
            """
            update rbi_document_links l
               set tgt_document_id = d.id
              from rbi_documents d
             where l.tgt_document_id is null
               and d.doc_type  = l.tgt_doc_type
               and d.source_id = l.tgt_source_id
            """
        )
        n = cur.rowcount
    conn.commit()
    return n


# ───────────────────────── parsing ─────────────────────────
_REF_RE = re.compile(r"RBI/[0-9A-Za-z/\-.()]+")
_DEPTREF_RE = re.compile(r"\b[A-Z]{2,5}(?:\.[A-Z]{2,6})?\.(?:REC|No|CO|BC|AML)[^\s<]*", re.I)
_HREF_ID_RE = re.compile(r"[?&](Id|prid|id)=(\d+)", re.I)


def clean_html(html: str) -> str:
    soup = BeautifulSoup(html or "", "lxml")
    for t in soup(["script", "style"]):
        t.decompose()
    text = soup.get_text("\n")
    text = re.sub(r"[ \t]+", " ", text)
    text = re.sub(r"\n\s*\n\s*\n+", "\n\n", text)
    return text.strip()


def parse_refs(text: str) -> tuple[Optional[str], Optional[str], Optional[str]]:
    """Return (rbi_ref_no, dept_ref_no, dept_code) best-effort."""
    head = text[:1500]
    ref = _REF_RE.search(head)
    dref = _DEPTREF_RE.search(head)
    rbi_ref = ref.group(0).rstrip(".") if ref else None
    dept_ref = dref.group(0).rstrip(".") if dref else None
    dept_code = None
    if dept_ref:
        dept_code = dept_ref.split(".")[0].upper()
    elif rbi_ref:
        parts = rbi_ref.split("/")
        if len(parts) >= 2 and parts[1].isalpha():
            dept_code = parts[1].upper()
    return rbi_ref, dept_ref, dept_code


def extract_body_from_aspx(html: str) -> tuple[Optional[str], str, Optional[str]]:
    """From a single .aspx page: (body_html, body_text, pdf_url)."""
    soup = BeautifulSoup(html or "", "lxml")
    for t in soup(["script", "style"]):
        t.decompose()

    pdf_url = None
    a = soup.find("a", href=re.compile(r"rbidocs\.rbi\.org\.in/.+\.pdf", re.I))
    if a:
        pdf_url = normalize_url(a["href"])

    node = None
    for sel in CONTENT_SELECTORS:
        node = soup.select_one(sel)
        if node and len(node.get_text(strip=True)) > 120:
            break
        node = None
    if node is None:  # fallback: densest text block
        candidates = soup.find_all(["table", "div"])
        node = max(candidates, key=lambda n: len(n.get_text()), default=soup.body or soup)

    body_html = str(node)
    body_text = clean_html(body_html)
    return body_html, body_text, pdf_url


def extract_links(html: str, context_text: str = "") -> list[Link]:
    soup = BeautifulSoup(html or "", "lxml")
    amend = bool(re.search(r"amend|modif|supersed|withdraw", context_text, re.I))
    seen, out = set(), []
    for a in soup.find_all("a", href=True):
        href = a["href"]
        m = _HREF_ID_RE.search(href)
        if not m:
            continue
        tgt_id = int(m.group(2))
        low = href.lower()
        if "bs_viewmasdirections" in low or "bs_viewmasterdirections" in low:
            tgt_type, ltype = "master_direction", ("modifies" if amend else "refers_to")
        elif "bs_viewmastercirculardetails" in low:
            tgt_type, ltype = "master_circular", "refers_to"
        elif "notificationuser" in low:
            tgt_type, ltype = "notification", "refers_to"
        else:
            continue
        key = (ltype, tgt_type, tgt_id)
        if key in seen:
            continue
        seen.add(key)
        out.append(Link(link_type=ltype, tgt_doc_type=tgt_type, tgt_source_id=tgt_id))
    return out


# ───────────────────────── pdf + ocr ─────────────────────────
def fetch_pdf(session: requests.Session, url: str) -> tuple[str, str, bool]:
    """Download PDF -> (text, sha256, from_ocr). OCR fallback for scans."""
    import fitz  # PyMuPDF

    r = polite_get(session, url, timeout=90)
    r.raise_for_status()
    data = r.content
    sha = hashlib.sha256(data).hexdigest()

    doc = fitz.open(stream=data, filetype="pdf")
    text = "\n".join(page.get_text() for page in doc)
    if len(text.strip()) >= PDF_MIN_CHARS:
        return text.strip(), sha, False

    # scanned -> OCR
    import pytesseract
    from PIL import Image
    import io

    pieces = []
    for page in doc:
        pix = page.get_pixmap(dpi=300)
        img = Image.open(io.BytesIO(pix.tobytes("png")))
        pieces.append(pytesseract.image_to_string(img, lang="eng"))
    return "\n".join(pieces).strip(), sha, True


# ───────────────────────── chunk + embed ─────────────────────────
def chunk_text(text: str, size: int = CHUNK_CHARS, overlap: int = CHUNK_OVERLAP) -> list[str]:
    text = (text or "").strip()
    if not text:
        return []
    paras = re.split(r"\n{2,}", text)
    chunks, buf = [], ""
    for p in paras:
        if len(buf) + len(p) + 2 <= size:
            buf = f"{buf}\n\n{p}" if buf else p
        else:
            if buf:
                chunks.append(buf)
            if len(p) <= size:
                buf = p
            else:  # hard-split an oversized paragraph
                for i in range(0, len(p), size - overlap):
                    chunks.append(p[i:i + size])
                buf = ""
    if buf:
        chunks.append(buf)
    # add overlap tail between adjacent chunks
    out = []
    for i, c in enumerate(chunks):
        if i and overlap:
            c = chunks[i - 1][-overlap:] + "\n" + c
        out.append(c)
    return out


_MODEL = None


def _model():
    global _MODEL
    if _MODEL is None:
        from sentence_transformers import SentenceTransformer  # lazy (cold-start cost)
        _MODEL = SentenceTransformer("all-MiniLM-L6-v2")
    return _MODEL


def embed(chunks: list[str]) -> list | None:
    if not EMBED_ENABLED or not chunks:
        return None
    return [v.tolist() for v in _model().encode(chunks, normalize_embeddings=True)]


# ───────────────────────── one document, end-to-end ─────────────────────────
def store_document(conn, session, doc: Doc, link_html: str = "") -> tuple[int, bool]:
    """Chunk + embed + upsert doc/chunks/links. Returns (document_id, changed)."""
    doc.body_text = doc.body_text or ""
    doc_id, changed = upsert_document(conn, doc)
    if changed:
        chunks = chunk_text(doc.body_text)
        upsert_chunks(conn, doc_id, chunks, embed(chunks))
    links = extract_links(link_html or doc.body_html or "", doc.title or doc.body_text)
    upsert_links(conn, doc_id, links)
    return doc_id, changed


def fetch_and_store_by_id(conn, session, doc_type: str, source_id: int) -> Optional[int]:
    """Fetch a single .aspx?Id=N page, parse, store. None if the id is a gap."""
    url = build_url(doc_type, source_id)
    resp = polite_get(session, url)
    if resp.status_code == 404:
        return None
    resp.raise_for_status()
    html = resp.text

    body_html, body_text, pdf_url = extract_body_from_aspx(html)
    from_ocr = False
    pdf_sha = None
    # Prefer inline body; fall back to the canonical PDF when the page is thin.
    if len(body_text) < PDF_MIN_CHARS and pdf_url:
        try:
            body_text, pdf_sha, from_ocr = fetch_pdf(session, pdf_url)
        except Exception:
            pass
    if len(body_text) < 40:  # nothing usable -> treat as gap
        return None

    rbi_ref, dept_ref, dept_code = parse_refs(body_text)
    title = None
    soup_title = BeautifulSoup(html, "lxml").find("title")
    if soup_title:
        title = soup_title.get_text(strip=True).replace(" - Reserve Bank of India", "").strip()

    doc = Doc(
        doc_type=doc_type, source_id=source_id, url=url, title=title,
        rbi_ref_no=rbi_ref, dept_ref_no=dept_ref, dept_code=dept_code,
        body_html=body_html, body_text=body_text,
        pdf_url=pdf_url, pdf_sha256=pdf_sha, from_ocr=from_ocr,
    )
    doc_id, _ = store_document(conn, session, doc, link_html=body_html)
    return doc_id
