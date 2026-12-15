"""find_articles.py — attach article-style lead columns to each executive-change row.

Lead columns (always populated from the 8-K filing itself):
    article_headline       — "{Company} - {Executive} - {EventLabel}" (client integration format)
    article_url            — the SEC 8-K filing URL (filing_url column)
    article_published_date — the SEC 8-K filing date (filing_date column)

Supplementary search (stored in trailing columns, does NOT override the lead columns):
    press_release_url  — URL of a corroborating press-release or news article, when found

For each unique 8-K filing (keyed by accession_number), the lookup tries:

    1. EDGAR exhibit (primary) — fetches the filing's index.json and looks for a
       press-release exhibit (filename contains "press" or matches ex-99* naming).
       The press release is already in the same filing on SEC's servers; no external
       API is needed. One lookup per accession covers all executives in that filing.

    2. Google News RSS (fallback) — free, no API key. Queries
       news.google.com/rss/search for "{executive_name} {company_name}" and returns
       the first result published within ±30 days of the filing date.

    3. LLM headline cleanup (optional, uses ARTICLE_AUTH_TOKEN from .env) — invoked
       only when the raw extracted headline looks like boilerplate (e.g. "Investor
       Relations | Press Release"). Sends a short text snippet to Claude via the
       configured LLM gateway and asks for a clean one-line headline. Disable with --no-llm.

Results are cached to data/.article_cache.json keyed by accession_number so re-runs
make zero live calls. All fetch errors are swallowed so a run never crashes on a
single bad URL.

Usage:
    python find_articles.py data/sec_exec_changes_..._enriched.csv
    python find_articles.py data/...enriched.csv --no-llm    # no LLM cleanup
    python find_articles.py data/...enriched.csv out.csv     # explicit output path

Output:
    <input_stem>_with_articles.csv  (or explicit output path)
"""

from __future__ import annotations

import argparse
import csv
import json
import re
import sys
import threading
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Optional
from xml.etree import ElementTree

import requests

from config import (
    ARTICLE_AUTH_TOKEN,
    ARTICLE_BASE_URL,
    LLM_ENABLED,
    LLM_MODEL,
    SEC_USER_AGENT,
)

# --- EDGAR constants (mirrors website_from_10k.py) ------------------------------------
EDGAR_INDEX_URL = "https://www.sec.gov/Archives/edgar/data/{cik}/{acc}/index.json"
EDGAR_DOC_URL = "https://www.sec.gov/Archives/edgar/data/{cik}/{acc}/{doc}"
EDGAR_REQUEST_DELAY = 0.12  # seconds between calls; SEC asks for < 10 req/s
MAX_WORKERS = 8             # concurrent EDGAR / Google News fetches
SEC_HEADERS = {
    "User-Agent": SEC_USER_AGENT,
    "Accept-Encoding": "gzip, deflate",
}

ARTICLE_CACHE_PATH = Path("data/.article_cache.json")

# Human-readable event-type labels for the client integration headline.
_EVENT_TYPE_LABELS: dict[str, str] = {
    "EXEC_APPOINTMENT": "Appointment",
    "EXEC_RESIGNATION": "Resignation",
    "EXEC_TRANSITION":  "Transition",
    "EXEC_RETIREMENT":  "Retirement",
    "EXEC_TERMINATION": "Termination",
}


def _format_headline(company: str, executive: str, event_type: str) -> str:
    """Return '<Company> - <Executive> - <Event Type>' for client integration.

    Unknown event_type codes are title-cased as a fallback.
    """
    label = _EVENT_TYPE_LABELS.get(
        (event_type or "").upper(),
        (event_type or "").replace("_", " ").title(),
    )
    return f"{company} - {executive} - {label}"

GOOGLE_NEWS_RSS = (
    "https://news.google.com/rss/search"
    "?q={query}&hl=en-US&gl=US&ceid=US:en"
)
NEWS_DATE_WINDOW_DAYS = 30  # only accept RSS results within ±N days of filing date

# Google News RSS source domains to skip. The <source url="..."> element on each
# RSS item carries the real publisher domain; any result whose source URL contains
# one of these strings is skipped and the next result is tried instead.
# Add more strings here (lowercase) to block additional sources.
NEWS_SOURCE_BLOCKLIST = {
    "stocktitan.net",
}

# Boilerplate headline patterns that warrant an LLM cleanup pass.
_BOILERPLATE_RE = re.compile(
    r"(investor\s+relations|press\s+release|news\s+release|"
    r"ir\.[\w.]+|globe\s+newswire|businesswire|prnewswire)",
    re.IGNORECASE,
)

_TAG_RE = re.compile(r"<[^>]+>")
_ENTITY_RE = re.compile(r"&(?:#\d+|[a-z]+);", re.IGNORECASE)
_WHITESPACE_RE = re.compile(r"\s+")


def _strip_html(html: str) -> str:
    text = _TAG_RE.sub(" ", html)
    text = _ENTITY_RE.sub(" ", text)
    return _WHITESPACE_RE.sub(" ", text).strip()


def _extract_headline(html: str) -> str:
    """Pull the best headline candidate from press-release HTML.

    Tries <title>, then <h1>, then <h2>, in order. Returns the first non-empty
    value found, stripped of HTML tags. Returns "" if nothing useful found.
    """
    for pattern in (
        r"<title[^>]*>(.*?)</title>",
        r"<h1[^>]*>(.*?)</h1>",
        r"<h2[^>]*>(.*?)</h2>",
    ):
        m = re.search(pattern, html, re.IGNORECASE | re.DOTALL)
        if m:
            text = _strip_html(m.group(1)).strip()
            if text:
                return text
    return ""


def _is_boilerplate(headline: str) -> bool:
    """Return True if the headline looks like a site/wire name rather than real content."""
    if not headline or len(headline) < 10:
        return True
    return bool(_BOILERPLATE_RE.search(headline))


class ArticleFinder:
    """Finds a corroborating press release or news article for each exec-change row.

    Results are keyed by accession_number (one per filing) so all executives within
    the same 8-K share the lookup. The cache persists between runs.
    """

    def __init__(self, use_llm: bool = True):
        self.use_llm = use_llm and LLM_ENABLED
        self._cache: dict[str, dict] = {}
        self._dirty = False
        self._llm_client = None
        self._llm_initialized = False
        self._lock = threading.Lock()
        # Run counters for the summary.
        self.exhibit_hits = 0
        self.news_hits = 0
        self.llm_cleanups = 0
        self.cache_hits = 0
        self.no_article = 0
        self._load_cache()

    # --- cache -----------------------------------------------------------------------

    def _load_cache(self) -> None:
        try:
            self._cache = json.loads(ARTICLE_CACHE_PATH.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            self._cache = {}

    def save(self) -> None:
        if not self._dirty:
            return
        try:
            ARTICLE_CACHE_PATH.parent.mkdir(parents=True, exist_ok=True)
            ARTICLE_CACHE_PATH.write_text(
                json.dumps(self._cache, ensure_ascii=False), encoding="utf-8"
            )
        except OSError as exc:
            print(f"  (warning: could not write article cache: {exc})")

    # --- EDGAR exhibit ---------------------------------------------------------------

    def _fetch_exhibit(self, cik: str, accession: str) -> Optional[dict]:
        """Try to find and fetch a press-release exhibit from the 8-K filing index.

        Returns {url, headline} or None if no exhibit found / fetch failed.
        """
        cik_int = int(re.sub(r"\D", "", cik or "0") or "0")
        if not cik_int:
            return None

        acc_no_dash = accession.replace("-", "")
        if len(acc_no_dash) != 18:
            return None

        index_url = EDGAR_INDEX_URL.format(cik=cik_int, acc=acc_no_dash)
        try:
            resp = requests.get(index_url, headers=SEC_HEADERS, timeout=20)
            time.sleep(EDGAR_REQUEST_DELAY)
            if resp.status_code != 200:
                return None
            items = resp.json().get("directory", {}).get("item", [])
        except (requests.RequestException, ValueError):
            time.sleep(EDGAR_REQUEST_DELAY)
            return None

        # Find a press-release exhibit: prefer "press" in the name, then ex-99*.
        candidates = [i.get("name", "") for i in items
                      if i.get("name", "").lower().endswith((".htm", ".html"))]
        press = next(
            (n for n in candidates if "press" in n.lower()), None
        ) or next(
            (n for n in candidates
             if re.match(r"ex-?99", n, re.IGNORECASE)), None
        )
        if not press:
            return None

        doc_url = EDGAR_DOC_URL.format(cik=cik_int, acc=acc_no_dash, doc=press)
        try:
            resp = requests.get(doc_url, headers=SEC_HEADERS, timeout=30)
            time.sleep(EDGAR_REQUEST_DELAY)
            if resp.status_code != 200:
                return None
            html = resp.text
        except requests.RequestException:
            time.sleep(EDGAR_REQUEST_DELAY)
            return None

        headline = _extract_headline(html)
        # Store a short text snippet for potential LLM cleanup.
        snippet = _strip_html(html)[:600]
        return {"url": doc_url, "headline": headline, "snippet": snippet}

    # --- Google News RSS fallback ----------------------------------------------------

    def _fetch_google_news(
        self, executive_name: str, company_name: str, filing_date_str: str
    ) -> Optional[dict]:
        """Query Google News RSS and return the first result within the date window."""
        query = urllib.parse.quote_plus(
            f'"{executive_name}" "{company_name}"'
        )
        url = GOOGLE_NEWS_RSS.format(query=query)
        try:
            resp = requests.get(
                url,
                headers={"User-Agent": SEC_USER_AGENT},
                timeout=20,
            )
            if resp.status_code != 200:
                return None
        except requests.RequestException:
            return None

        try:
            filing_dt = datetime.strptime(filing_date_str, "%Y-%m-%d").date()
        except ValueError:
            filing_dt = None

        try:
            root = ElementTree.fromstring(resp.content)
        except ElementTree.ParseError:
            return None

        for item in root.iter("item"):
            title_el = item.find("title")
            link_el  = item.find("link")
            pub_el   = item.find("pubDate")
            src_el   = item.find("source")  # <source url="https://...">Publisher</source>

            title   = (title_el.text or "").strip() if title_el is not None else ""
            link    = (link_el.text or "").strip()  if link_el  is not None else ""
            pub_raw = (pub_el.text or "").strip()   if pub_el   is not None else ""

            # Source URL is in the url attribute of <source>; fall back to link.
            src_url = ""
            if src_el is not None:
                src_url = (src_el.get("url") or src_el.text or "").strip().lower()

            if not title or not link:
                continue

            # Blocklist check — skip results from unwanted publishers.
            if any(blocked in src_url or blocked in link.lower()
                   for blocked in NEWS_SOURCE_BLOCKLIST):
                continue

            # Parse pub date once — used for the date-window filter and stored output.
            pub_date_iso = ""
            if pub_raw:
                try:
                    # RSS pubDate format: "Mon, 07 Jul 2026 12:00:00 GMT"
                    pub_dt = datetime.strptime(
                        pub_raw[:25].strip(), "%a, %d %b %Y %H:%M:%S"
                    ).date()
                    pub_date_iso = pub_dt.strftime("%Y-%m-%d")
                    if filing_dt and abs((pub_dt - filing_dt).days) > NEWS_DATE_WINDOW_DAYS:
                        continue
                except ValueError:
                    pass  # can't parse date — accept the result

            return {"url": link, "headline": title,
                    "source": "google_news", "publisher": src_url,
                    "published_date": pub_date_iso}

        return None

    # --- LLM headline cleanup --------------------------------------------------------

    def _get_llm_client(self):
        """Lazily build the Anthropic client for article-finder use (same gateway,
        separate token). Returns None if no credentials are configured.
        Thread-safe via double-checked locking."""
        if self._llm_initialized:      # fast path — no lock needed
            return self._llm_client
        with self._lock:
            if self._llm_initialized:  # re-check after acquiring the lock
                return self._llm_client
            self._llm_initialized = True
            if not self.use_llm:
                return None
            try:
                import anthropic
            except ImportError:
                self._llm_client = None
                return None
            kwargs: dict = {}
            if ARTICLE_BASE_URL:
                kwargs["base_url"] = ARTICLE_BASE_URL
            if ARTICLE_AUTH_TOKEN:
                self._llm_client = anthropic.Anthropic(
                    auth_token=ARTICLE_AUTH_TOKEN, **kwargs
                )
            else:
                self._llm_client = None
        return self._llm_client

    def _clean_headline_llm(self, raw_headline: str, snippet: str) -> Optional[str]:
        """Ask Claude to extract a clean headline from boilerplate-heavy text."""
        client = self._get_llm_client()
        if client is None:
            return None
        prompt = (
            "From the following press release excerpt, return ONLY a clean one-line "
            "headline describing the executive personnel change (appointment, resignation, "
            "retirement, etc.). No markdown, no quotes, no extra prose. "
            "If you cannot determine a headline, return the single word NONE.\n\n"
            f"Excerpt:\n{snippet[:600]}"
        )
        try:
            resp = client.messages.create(
                model=LLM_MODEL,
                max_tokens=80,
                messages=[{"role": "user", "content": prompt}],
            )
        except Exception:
            return None
        for block in getattr(resp, "content", []) or []:
            if getattr(block, "type", None) == "text":
                answer = (block.text or "").strip()
                if answer and not answer.upper().startswith("NONE"):
                    return answer
        return None

    # --- public API ------------------------------------------------------------------

    def find_for_accession(
        self,
        cik: str,
        accession: str,
        company_name: str,
        executive_name: str,
        filing_date: str,
    ) -> dict:
        """Return {url, headline, source} for a filing.

        Tries the EDGAR exhibit first, then Google News RSS. Uses the disk cache so
        the same accession is only looked up once across all rows and re-runs.
        Thread-safe: cache reads/writes and counter updates are lock-guarded; all
        network I/O runs outside the lock so threads don't block each other.
        """
        empty = {"url": "", "headline": "", "source": "", "publisher": "", "published_date": ""}

        cache_key = accession.strip() if accession else ""
        if not cache_key:
            return empty

        # ① Cache read — short critical section, release before any I/O.
        with self._lock:
            if cache_key in self._cache:
                self.cache_hits += 1
                return self._cache[cache_key]

        result = dict(empty)

        # ② Network I/O — no lock held.
        exhibit = self._fetch_exhibit(cik, accession)
        if exhibit:
            result["url"] = exhibit["url"]
            result["headline"] = exhibit["headline"]
            result["source"] = "8k_exhibit"
            snippet = exhibit.get("snippet", "")
            if _is_boilerplate(result["headline"]) and snippet:
                clean = self._clean_headline_llm(result["headline"], snippet)
                if clean:
                    result["headline"] = clean
                    with self._lock:
                        self.llm_cleanups += 1
            with self._lock:
                self.exhibit_hits += 1

        # ③ Fallback — also outside the lock.
        if not result["url"]:
            news = self._fetch_google_news(executive_name, company_name, filing_date)
            if news:
                result["url"] = news["url"]
                result["headline"] = news["headline"]
                result["source"] = "google_news"
                result["publisher"] = news.get("publisher", "")
                result["published_date"] = news.get("published_date", "")
                with self._lock:
                    self.news_hits += 1
            else:
                with self._lock:
                    self.no_article += 1

        # ④ Cache write — short critical section.
        with self._lock:
            self._cache[cache_key] = result
            self._dirty = True
        return result


def run(input_path: Path, output_path: Path, use_llm: bool) -> None:
    with input_path.open(newline="", encoding="utf-8-sig") as fh:
        reader = csv.DictReader(fh)
        in_fields = reader.fieldnames or []
        rows = list(reader)

    if not rows:
        sys.exit("Input CSV is empty.")

    required = {"company_name", "cik", "accession_number", "executive_name", "filing_date"}
    missing = required - set(in_fields)
    if missing:
        sys.exit(f"Input CSV missing required columns: {sorted(missing)}")

    # Lead columns (article_headline / article_url / article_published_date) always come
    # first — enforced by enforce_column_order(). All original filing columns follow.
    # Supplementary article-search results trail at the end.
    LEAD_COLS  = ["article_headline", "article_url", "article_published_date"]
    TRAIL_COLS = ["press_release_url", "article_source", "article_publisher"]
    out_fields = LEAD_COLS.copy()
    for col in in_fields:
        if col not in out_fields:
            out_fields.append(col)
    for col in TRAIL_COLS:
        if col not in out_fields:
            out_fields.append(col)
    from config import enforce_column_order
    out_fields = enforce_column_order(out_fields)
    for row in rows:
        row.setdefault("article_headline", "")
        row.setdefault("article_url", "")
        row.setdefault("article_published_date", "")
        row.setdefault("press_release_url", "")
        row.setdefault("article_source", "")
        row.setdefault("article_publisher", "")

    finder = ArticleFinder(use_llm=use_llm)

    # Group by accession so we do one lookup per filing (not per exec row).
    # Build accession -> first representative row for the lookup.
    accession_repr: dict[str, dict] = {}
    for row in rows:
        acc = row.get("accession_number", "").strip()
        if acc and acc not in accession_repr:
            accession_repr[acc] = row

    total_accessions = len(accession_repr)
    print(f"Input rows: {len(rows)}  |  Unique accessions: {total_accessions}")

    accession_result: dict[str, dict] = {}
    completed = 0
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        future_to_acc = {
            pool.submit(
                finder.find_for_accession,
                cik=repr_row.get("cik", ""),
                accession=acc,
                company_name=repr_row.get("company_name", ""),
                executive_name=repr_row.get("executive_name", ""),
                filing_date=repr_row.get("filing_date", ""),
            ): acc
            for acc, repr_row in accession_repr.items()
        }
        for future in as_completed(future_to_acc):
            acc = future_to_acc[future]
            accession_result[acc] = future.result()
            completed += 1
            if completed % 50 == 0 or completed == total_accessions:
                print(f"  [{completed}/{total_accessions}] accessions processed …")

    finder.save()

    # Apply results back to every row.
    for row in rows:
        acc = row.get("accession_number", "").strip()
        res = accession_result.get(acc, {"url": "", "headline": "", "source": ""})

        # Lead columns come from the 8-K filing itself — not from the external article.
        row["article_headline"]       = _format_headline(
            row.get("company_name", ""),
            row.get("executive_name", ""),
            row.get("event_type", ""),
        )
        row["article_url"]            = row.get("filing_url", "")
        row["article_published_date"] = row.get("filing_date", "")

        # Supplementary: store any found press-release / news-article URL separately.
        row["press_release_url"]      = res["url"]
        row["article_source"]         = res["source"]
        row["article_publisher"]      = res.get("publisher", "")

    with output_path.open("w", newline="", encoding="utf-8-sig") as fh:
        writer = csv.DictWriter(fh, fieldnames=out_fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)

    rows_with_filing_url   = sum(1 for r in rows if r.get("article_url"))
    rows_with_press_release = sum(1 for r in rows if r.get("press_release_url"))

    print(f"\n{'-' * 55}")
    print(f"  Rows in input                : {len(rows):>6}")
    print(f"  Unique accessions            : {total_accessions:>6}")
    print(f"  {'-' * 51}")
    print(f"  article_url = filing_url     : {rows_with_filing_url:>5}  (8-K filing URL)")
    print(f"  Press releases found (8-K)   : {finder.exhibit_hits:>5}")
    print(f"  Articles found (Google News) : {finder.news_hits:>5}")
    print(f"  LLM headline cleanups        : {finder.llm_cleanups:>5}")
    print(f"  Cache hits (skipped live)    : {finder.cache_hits:>5}")
    print(f"  No press release found       : {finder.no_article:>5}")
    print(f"  {'-' * 51}")
    print(f"  Rows with press_release_url  : {rows_with_press_release:>6}  of {len(rows)}")
    print(f"{'-' * 55}")
    print(f"  Wrote -> {output_path}\n")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Attach a press release or news article to each exec-change row."
    )
    parser.add_argument("input_csv", help="Enriched exec-changes CSV")
    parser.add_argument("output_csv", nargs="?", help="Output path (default: <input>_with_articles.csv)")
    parser.add_argument("--no-llm", dest="use_llm", action="store_false",
                        help="Disable LLM headline cleanup (EDGAR exhibit + Google News only)")
    args = parser.parse_args()

    input_path = Path(args.input_csv)
    if not input_path.exists():
        sys.exit(f"Input CSV not found: {input_path}")

    output_path = (
        Path(args.output_csv)
        if args.output_csv
        else input_path.with_name(input_path.stem + "_with_articles" + input_path.suffix)
    )

    run(input_path, output_path, args.use_llm)


if __name__ == "__main__":
    main()
