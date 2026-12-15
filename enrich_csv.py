"""enrich_csv.py — add company_id and website columns to a sec_exec_changes CSV.

Joins an exported (or cleaned) executive-changes CSV against a company index CSV
that maps a company -> company id + website.

With --tenk, the website is resolved from the company's latest SEC 10-K first (the
SEC-filed site is treated as the primary source), and the index then supplies
company_id and fills the website only for companies with no annual report on file.
Without --tenk, the website comes entirely from the index.

company_id (and, without --tenk, the website) is resolved via a fallback chain:

    1. SEC CIK (exact)  — only if the index has a CIK column
    2. normalized company name (uppercase, punctuation and common legal suffixes
       stripped) so SEC's filed names (e.g. "NEWMONT Corp /DE/") match the index
    3. ticker via SEC EDGAR — for rows still unmatched, the input row's CIK is
       looked up on the public EDGAR API to get its ticker(s), which are then
       matched against the index's ticker column. This bridges an index that has
       tickers but no CIK. EDGAR uses only public data (the CIK); nothing from
       the index leaves the machine. Disable with --no-edgar.

Usage:
    python enrich_csv.py <input.csv> <index.csv> [output.csv]
    python enrich_csv.py data/sec_exec_changes_..._clean.csv data/Company_Index.csv
    python enrich_csv.py in.csv index.csv --no-edgar          # fully offline, name-only
    python enrich_csv.py in.csv index.csv --tenk              # 10-K website first, index for the rest
    python enrich_csv.py in.csv index.csv --tenk --no-llm     # 10-K pass, regex extraction only
    python enrich_csv.py in.csv index.csv --tenk --snowflake  # resolve remaining company_id from Snowflake

    # override column detection if needed:
    python enrich_csv.py in.csv index.csv --name-col Company --id-col COMPANY_ID \
        --website-col Domain --cik-col SEC_CIK --ticker-col TICKER_SYMBOL

Output:
    <input_stem>_enriched.csv   (or the explicit output path)
    website_source records where each website came from ("10-K" or "index"); with
    --tenk a website_10k column carries the raw 10-K value for cross-checking. A
    summary of website sources and index matches is printed at the end.
"""

from __future__ import annotations

import argparse
import csv
import json
import re
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import requests

from config import SEC_USER_AGENT
from website_from_10k import _normalize_domain


# Column-name candidates for auto-detection (checked case-insensitively).
NAME_COL_CANDIDATES = ["sec_company_name", "company_name", "name", "company", "companyname", "display_name", "org", "organization"]
ID_COL_CANDIDATES = ["company_id", "id", "companyid"]
WEBSITE_COL_CANDIDATES = ["company_website", "website", "url", "domain", "web", "homepage", "site"]
CIK_COL_CANDIDATES = ["sec_cik", "cik", "cik_number", "ciknumber"]
TICKER_COL_CANDIDATES = ["ticker_symbol", "ticker", "symbol", "ticker_raw"]

# SEC EDGAR submissions API (public; keyed by CIK). Cached on disk between runs.
EDGAR_SUBMISSIONS_URL = "https://data.sec.gov/submissions/CIK{:010d}.json"
EDGAR_REQUEST_DELAY = 0.12  # seconds between calls; SEC asks for < 10 req/s
EDGAR_CACHE_PATH = Path("data/.edgar_ticker_cache.json")

# Legal-entity suffixes and filler tokens dropped during name normalization.
SUFFIX_TOKENS = {
    "inc", "incorporated", "corp", "corporation", "co", "company", "llc", "llp",
    "lp", "ltd", "limited", "plc", "pbc", "sa", "ag", "nv", "holdings", "holding",
    "group", "the", "trust", "and",
}

# Trailing state-of-incorporation markers SEC appends, e.g. "/DE/", "/CO/".
STATE_MARKER_RE = re.compile(r"/[A-Z]{2}/")


def normalize_name(name: str) -> str:
    """Normalize a company name for matching."""
    if not name:
        return ""
    n = STATE_MARKER_RE.sub(" ", name)
    n = n.replace("&", " and ")
    n = n.lower()
    n = re.sub(r"[^a-z0-9\s]", " ", n)          # drop punctuation
    tokens = [t for t in n.split() if t and t not in SUFFIX_TOKENS]
    return " ".join(tokens)


def normalize_cik(cik: str) -> str:
    """Normalize a CIK to a canonical form (digits only, no leading zeros)."""
    if not cik:
        return ""
    digits = re.sub(r"\D", "", cik)
    return digits.lstrip("0")


def normalize_ticker(ticker: str) -> str:
    """Normalize a ticker for matching (uppercase, trimmed)."""
    return (ticker or "").strip().upper()


class EdgarTickerLookup:
    """Maps a CIK -> ticker symbols via the public SEC EDGAR submissions API.

    Results are memoized in-process and persisted to a small on-disk JSON cache
    so repeated CIKs and re-runs don't re-hit SEC. Network errors are swallowed
    (the CIK simply resolves to no tickers) so a run never crashes on EDGAR.
    """

    def __init__(self, cache_path: Path = EDGAR_CACHE_PATH):
        self.cache_path = cache_path
        self.headers = {"User-Agent": SEC_USER_AGENT, "Accept-Encoding": "gzip, deflate"}
        self._cache: dict[str, list[str]] = {}
        self._dirty = False
        self._lock = threading.Lock()  # guards _cache writes and counters under parallelism
        self.calls = 0        # live EDGAR requests made this run
        self.cache_hits = 0   # served from cache
        self._load_cache()

    def _load_cache(self) -> None:
        try:
            self._cache = json.loads(self.cache_path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            self._cache = {}

    def save(self) -> None:
        if not self._dirty:
            return
        try:
            self.cache_path.parent.mkdir(parents=True, exist_ok=True)
            self.cache_path.write_text(json.dumps(self._cache), encoding="utf-8")
        except OSError as exc:
            print(f"  (warning: could not write EDGAR cache: {exc})")

    def tickers_for_cik(self, cik: str) -> list[str]:
        """Thread-safe CIK -> tickers lookup. Network I/O runs outside the lock."""
        key = normalize_cik(cik)
        if not key:
            return []
        with self._lock:
            if key in self._cache:
                self.cache_hits += 1
                return self._cache[key]

        tickers: list[str] = []
        url = EDGAR_SUBMISSIONS_URL.format(int(key))
        try:
            resp = requests.get(url, headers=self.headers, timeout=20)
            with self._lock:
                self.calls += 1
            if resp.status_code == 200:
                tickers = [normalize_ticker(t) for t in (resp.json().get("tickers") or []) if t]
        except (requests.RequestException, ValueError):
            tickers = []
        finally:
            time.sleep(EDGAR_REQUEST_DELAY)  # rate-limit even on error

        with self._lock:
            self._cache[key] = tickers
            self._dirty = True
        return tickers


def detect_column(fieldnames: list[str], candidates: list[str], label: str,
                  override: str | None, required: bool = True) -> str | None:
    """Return the column name to use, honoring an explicit override first.

    When ``required`` is False, returns None instead of exiting if nothing matches.
    """
    if override:
        if override not in fieldnames:
            sys.exit(f"Column {override!r} (for {label}) not found. Available: {fieldnames}")
        return override

    lowered = {re.sub(r"[\s_]+", "", f.lower()): f for f in fieldnames}
    for cand in candidates:
        cand_key = re.sub(r"[\s_]+", "", cand)
        if cand_key in lowered:
            return lowered[cand_key]

    if not required:
        return None

    sys.exit(
        f"Could not auto-detect the {label} column in the index.\n"
        f"  Available columns: {fieldnames}\n"
        f"  Pass it explicitly, e.g. --{label.replace('_', '-')}-col <column>"
    )


def load_index(index_path: Path, name_col: str | None, id_col: str | None,
               website_col: str | None, cik_col: str | None, ticker_col: str | None):
    """Load the company index into CIK-, name-, and ticker-keyed maps.

    Returns ``(by_cik, by_name, by_ticker)`` where each maps its key ->
    (company_id, website).
    """
    with index_path.open(newline="", encoding="utf-8-sig") as fh:
        reader = csv.DictReader(fh)
        fields = reader.fieldnames or []
        name_c = detect_column(fields, NAME_COL_CANDIDATES, "name", name_col)
        id_c = detect_column(fields, ID_COL_CANDIDATES, "id", id_col)
        web_c = detect_column(fields, WEBSITE_COL_CANDIDATES, "website", website_col)
        cik_c = detect_column(fields, CIK_COL_CANDIDATES, "cik", cik_col, required=False)
        tick_c = detect_column(fields, TICKER_COL_CANDIDATES, "ticker", ticker_col, required=False)

        print(f"Index columns -> name: {name_c!r}, id: {id_c!r}, "
              f"website: {web_c!r}, cik: {cik_c!r}, ticker: {tick_c!r}")

        by_cik: dict[str, tuple[str, str]] = {}
        by_name: dict[str, tuple[str, str]] = {}
        by_ticker: dict[str, tuple[str, str]] = {}
        name_collisions = 0
        for row in reader:
            value = ((row.get(id_c) or "").strip(), (row.get(web_c) or "").strip())

            if cik_c:
                cik_key = normalize_cik(row.get(cik_c, ""))
                if cik_key:
                    by_cik[cik_key] = value

            if tick_c:
                tick_key = normalize_ticker(row.get(tick_c, ""))
                if tick_key:
                    by_ticker[tick_key] = value

            name_key = normalize_name(row.get(name_c, ""))
            if name_key:
                if name_key in by_name and by_name[name_key] != value:
                    name_collisions += 1
                by_name[name_key] = value

    print(f"Loaded index: {len(by_cik)} by CIK, {len(by_name)} by name, {len(by_ticker)} by ticker"
          + (f" ({name_collisions} name collisions overwritten)" if name_collisions else ""))
    # index_meta carries the resolved column names/header and the set of website + ticker
    # keys already present, so the Snowflake pass can append newly-discovered companies
    # back to the CSV in the same shape without creating duplicates.
    website_keys = {
        _normalize_domain(w) for _, w in by_ticker.values() if w
    } | {_normalize_domain(w) for _, w in by_name.values() if w}
    website_keys.discard("")
    index_meta = {
        "fields": fields,
        "name_col": name_c, "id_col": id_c, "website_col": web_c,
        "cik_col": cik_c, "ticker_col": tick_c,
        "website_keys": website_keys,
        "ticker_keys": set(by_ticker.keys()),
    }
    return by_cik, by_name, by_ticker, index_meta


def _apply_index_hit(row: dict, hit: tuple[str, str]) -> None:
    """Apply an index match to a row.

    company_id always comes from the index. The website is only taken from the
    index when the row doesn't already have one from the (higher-priority) 10-K
    pass; in that case website_source is set to "index". Rows already carrying a
    10-K website keep it (source stays "10-K").
    """
    company_id, index_website = hit
    row["company_id"] = company_id
    if company_id:
        row["company_id_source"] = "index"
    if not row.get("website", "").strip() and index_website:
        row["website"] = index_website
        row["website_source"] = "index"


def _append_companies_to_index(index_path: Path, index_meta: dict,
                               companies) -> int:
    """Append Snowflake-discovered companies to the CSV index (append-only, de-duped).

    ``companies`` is an iterable of ``(company_id, name, website, ticker)`` tuples. Rows
    are written using the index's existing header/columns. De-duping is by normalized
    website and ticker, re-checked against the current file so repeated runs don't add
    duplicates even if index_meta is stale. Returns the number of rows appended.
    """
    companies = list(companies)
    if not companies:
        return 0

    fields = index_meta["fields"]
    id_c = index_meta["id_col"]
    name_c = index_meta["name_col"]
    web_c = index_meta["website_col"]
    tick_c = index_meta["ticker_col"]

    # Re-read existing keys from disk (authoritative; guards against stale index_meta and
    # concurrent runs) so we never write a website/ticker that's already present.
    existing_web: set[str] = set()
    existing_tick: set[str] = set()
    try:
        with index_path.open(newline="", encoding="utf-8-sig") as fh:
            for row in csv.DictReader(fh):
                if web_c:
                    w = _normalize_domain((row.get(web_c) or "").strip())
                    if w:
                        existing_web.add(w)
                if tick_c:
                    t = normalize_ticker(row.get(tick_c, ""))
                    if t:
                        existing_tick.add(t)
    except OSError:
        pass

    to_write: list[dict] = []
    for company_id, name, website, ticker in companies:
        web_key = _normalize_domain((website or "").strip())
        tick_key = normalize_ticker(ticker or "")
        if (web_key and web_key in existing_web) or (tick_key and tick_key in existing_tick):
            continue
        new_row = {f: "" for f in fields}
        if id_c:
            new_row[id_c] = company_id
        if name_c and name:
            new_row[name_c] = name
        if web_c and website:
            new_row[web_c] = website
        if tick_c and ticker:
            new_row[tick_c] = ticker
        to_write.append(new_row)
        if web_key:
            existing_web.add(web_key)   # guard against dupes within this same batch
        if tick_key:
            existing_tick.add(tick_key)

    if not to_write:
        return 0

    with index_path.open("a", newline="", encoding="utf-8-sig") as fh:
        writer = csv.DictWriter(fh, fieldnames=fields, extrasaction="ignore")
        writer.writerows(to_write)
    return len(to_write)


def enrich(input_path: Path, index_path: Path, output_path: Path,
           name_col: str | None, id_col: str | None, website_col: str | None,
           cik_col: str | None, ticker_col: str | None, use_edgar: bool,
           use_tenk: bool = False, use_llm: bool = True,
           use_snowflake: bool = False, sf_append: bool = True) -> None:
    by_cik, by_name, by_ticker, index_meta = load_index(
        index_path, name_col, id_col, website_col, cik_col, ticker_col)

    with input_path.open(newline="", encoding="utf-8-sig") as fh:
        reader = csv.DictReader(fh)
        in_fields = reader.fieldnames or []
        if "company_name" not in in_fields:
            sys.exit(f"Input CSV has no 'company_name' column. Columns: {in_fields}")
        has_cik = "cik" in in_fields
        rows = list(reader)

    out_fields = list(in_fields)
    # website_source records where each row's website came from (10-K vs index);
    # company_id_source records where company_id came from (index vs snowflake);
    # website_10k holds the raw 10-K-derived site (also kept for index-primary rows
    # so index vs 10-K can be compared). website_10k only added when --tenk is used.
    new_cols = ["company_id", "website", "website_source", "company_id_source"]
    if use_tenk:
        new_cols.append("website_10k")
    for col in new_cols:
        if col not in out_fields:
            out_fields.append(col)
    for row in rows:
        row.setdefault("company_id", "")
        row.setdefault("website", "")
        row.setdefault("website_source", "")
        row.setdefault("company_id_source", "")
        if use_tenk:
            row.setdefault("website_10k", "")

    # Pass 0: 10-K website lookup (opt-in via --tenk), run BEFORE index matching so
    # the SEC-filed website is the primary source. For every distinct CIK, find the
    # latest annual report on EDGAR and extract the website. The index passes below
    # then supply company_id and fill website only where the 10-K found nothing.
    tenk = None
    if use_tenk and has_cik:
        from website_from_10k import TenKWebsiteLookup

        tenk = TenKWebsiteLookup(use_llm=use_llm)
        distinct_ciks = {normalize_cik(r.get("cik", "")) for r in rows}
        distinct_ciks.discard("")
        cik_to_site: dict[str, dict] = {}

        # Resolve each CIK concurrently — network I/O dominates, so parallelism gives
        # an 8× speedup on cold cache with no quality impact. TenKWebsiteLookup is
        # thread-safe (lock-guarded cache writes and counters).
        with ThreadPoolExecutor(max_workers=8) as pool:
            future_to_cik = {pool.submit(tenk.website_for_cik, cik): cik
                             for cik in distinct_ciks}
            for future in as_completed(future_to_cik):
                cik_key = future_to_cik[future]
                try:
                    cik_to_site[cik_key] = future.result()
                except Exception:
                    cik_to_site[cik_key] = {"website": "", "accession": "", "doc_url": "", "source": ""}
        tenk.save()

        for row in rows:
            info = cik_to_site.get(normalize_cik(row.get("cik", "")))
            site = (info or {}).get("website", "")
            if site:
                row["website"] = site
                row["website_source"] = "10-K"
                row["website_10k"] = site

    matched_cik = 0
    matched_name = 0
    matched_ticker = 0
    unmatched: list[dict] = []   # rows whose company was not found in the index

    # Pass 1: exact CIK (if the index has one), then normalized name. Assigns
    # company_id; fills website (from the index) only when the 10-K left it blank.
    for row in rows:
        hit = None
        if has_cik and by_cik:
            cik_key = normalize_cik(row.get("cik", ""))
            if cik_key:
                hit = by_cik.get(cik_key)
                if hit:
                    matched_cik += 1

        if hit is None:
            name_key = normalize_name(row.get("company_name", ""))
            hit = by_name.get(name_key)
            if hit:
                matched_name += 1

        if hit:
            _apply_index_hit(row, hit)
        else:
            unmatched.append(row)

    # Pass 2: EDGAR ticker bridge for rows still unmatched in the index (input CIK ->
    # EDGAR ticker -> index ticker). Only worthwhile when the index has a ticker map.
    # cik_to_ticker records the EDGAR-resolved ticker for every unmatched CIK (even when
    # it wasn't in the index) so the Snowflake pass can reuse it without re-querying EDGAR.
    edgar = None
    cik_to_ticker: dict[str, str] = {}
    if use_edgar and has_cik and unmatched and (by_ticker or use_snowflake):
        edgar = EdgarTickerLookup()
        cik_to_hit: dict[str, tuple[str, str]] = {}
        distinct_ciks = {normalize_cik(r.get("cik", "")) for r in unmatched}
        distinct_ciks.discard("")

        # Resolve tickers concurrently. EdgarTickerLookup is thread-safe.
        def _resolve_ticker(cik_key: str) -> tuple[str, list[str]]:
            return cik_key, edgar.tickers_for_cik(cik_key)

        with ThreadPoolExecutor(max_workers=8) as pool:
            for cik_key, tickers in pool.map(_resolve_ticker, distinct_ciks):
                if tickers:
                    cik_to_ticker[cik_key] = tickers[0]
                for tkr in tickers:
                    if tkr in by_ticker:
                        cik_to_hit[cik_key] = by_ticker[tkr]
                        break
        edgar.save()

        still_unmatched: list[dict] = []
        for row in unmatched:
            hit = cik_to_hit.get(normalize_cik(row.get("cik", "")))
            if hit:
                _apply_index_hit(row, hit)
                matched_ticker += 1
            else:
                still_unmatched.append(row)
        unmatched = still_unmatched

    # Pass 3: Snowflake company lookup (opt-in via --snowflake). For rows still missing a
    # company_id, resolve it from the company's website (primary) or EDGAR ticker
    # (fallback) via filtered batched queries. Companies found in Snowflake but absent
    # from the CSV index are appended back to the CSV (unless --no-sf-append).
    sf = None
    sf_new_companies: dict[str, tuple[str, str, str, str]] = {}  # key -> (id, name, website, ticker)
    if use_snowflake and unmatched:
        from snowflake_index import SnowflakeCompanyLookup

        sf = SnowflakeCompanyLookup()
        # Gather the lookup keys for still-unmatched rows: 10-K website + EDGAR ticker.
        websites: set[str] = set()
        tickers: set[str] = set()
        for row in unmatched:
            site = (row.get("website_10k") or row.get("website") or "").strip()
            if site:
                websites.add(site)
            tkr = cik_to_ticker.get(normalize_cik(row.get("cik", "")))
            if tkr:
                tickers.add(tkr)

        by_website_sf, by_ticker_sf = sf.resolve(websites, tickers)

        still_unmatched: list[dict] = []
        for row in unmatched:
            site_key = _normalize_domain(
                (row.get("website_10k") or row.get("website") or "").strip())
            tkr_key = normalize_ticker(cik_to_ticker.get(normalize_cik(row.get("cik", "")), ""))

            hit = by_website_sf.get(site_key) if site_key else None
            if hit is None and tkr_key:
                hit = by_ticker_sf.get(tkr_key)

            if hit:
                company_id, sf_website = hit
                row["company_id"] = company_id
                row["company_id_source"] = "snowflake"
                if not row.get("website", "").strip() and sf_website:
                    row["website"] = sf_website
                    row["website_source"] = "snowflake"
                # Record for CSV write-back if this company isn't already in the index.
                site_present = site_key and site_key in index_meta["website_keys"]
                tick_present = tkr_key and tkr_key in index_meta["ticker_keys"]
                if company_id and not site_present and not tick_present:
                    dedupe_key = site_key or tkr_key or company_id
                    sf_new_companies[dedupe_key] = (
                        company_id,
                        row.get("company_name", "").strip(),
                        sf_website or row.get("website", "").strip(),
                        tkr_key,
                    )
            else:
                still_unmatched.append(row)
        unmatched = still_unmatched

        # Write newly-discovered companies back to the CSV index (append-only, de-duped).
        if sf_append and sf_new_companies:
            sf.rows_added_to_csv = _append_companies_to_index(
                index_path, index_meta, sf_new_companies.values())

        sf.close()

    unmatched_names = {r["company_name"] for r in unmatched if r.get("company_name")}

    with output_path.open("w", newline="", encoding="utf-8-sig") as fh:
        writer = csv.DictWriter(fh, fieldnames=out_fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)

    matched = matched_cik + matched_name + matched_ticker
    website_from_tenk = sum(1 for r in rows if r.get("website_source") == "10-K")
    website_from_index = sum(1 for r in rows if r.get("website_source") == "index")
    company_id_from_sf = sum(1 for r in rows if r.get("company_id_source") == "snowflake")
    rows_with_id = sum(1 for r in rows if r.get("company_id", "").strip())
    rows_with_website = sum(1 for r in rows if r.get("website", "").strip())

    # Summary
    print(f"\n{'-' * 55}")
    print(f"  Rows in input        : {len(rows):>6}")
    if tenk is not None:
        print(f"  Websites from 10-K (primary): {website_from_tenk:>4}")
        print(f"    resolved by regex       : {tenk.regex_hits:>6}")
        print(f"    resolved by Claude      : {tenk.llm_hits:>6}")
        print(f"  CIKs with no annual report: {tenk.no_10k:>6}")
        print(f"  10-K lookups (live)       : {tenk.calls:>6}  (CIK cache hits: {tenk.cache_hits})")
        print(f"  {'-' * 51}")
    print(f"  Rows matched (index) : {matched:>6}")
    print(f"    via CIK            : {matched_cik:>6}")
    print(f"    via name           : {matched_name:>6}")
    print(f"    via ticker (EDGAR) : {matched_ticker:>6}")
    print(f"  Rows unmatched (index): {len(rows) - matched:>5}")
    print(f"  Distinct unmatched companies: {len(unmatched_names)}")
    if edgar is not None:
        print(f"  EDGAR lookups (live) : {edgar.calls:>6}  (cache hits: {edgar.cache_hits})")
    if sf is not None:
        print(f"  {'-' * 51}")
        print(f"  Company IDs from Snowflake: {company_id_from_sf:>6}")
        print(f"    matched by website      : {sf.website_hits:>6}")
        print(f"    matched by ticker       : {sf.ticker_hits:>6}")
        print(f"  Snowflake queries (live)  : {sf.queries:>6}")
        print(f"  New companies appended to CSV: {sf.rows_added_to_csv:>3}")
    print(f"  {'-' * 51}")
    if tenk is not None:
        print(f"  Websites from index (fallback): {website_from_index:>3}")
    print(f"  Rows with a company_id    : {rows_with_id:>6}  of {len(rows)}")
    print(f"  Rows with a website (any) : {rows_with_website:>6}  of {len(rows)}")
    if unmatched_names:
        sample = sorted(unmatched_names)[:20]
        print("  Sample of unmatched company names:")
        for nm in sample:
            print(f"    - {nm}")
        if len(unmatched_names) > len(sample):
            print(f"    ... and {len(unmatched_names) - len(sample)} more")
    print("-" * 55)
    print(f"  Wrote -> {output_path}\n")


def main() -> None:
    parser = argparse.ArgumentParser(description="Add company_id and website to a sec_exec_changes CSV.")
    parser.add_argument("input_csv", help="The executive-changes CSV to enrich")
    parser.add_argument("index_csv", help="Company index CSV (name -> id + website)")
    parser.add_argument("output_csv", nargs="?", help="Output path (default: <input>_enriched.csv)")
    parser.add_argument("--name-col", help="Company-name column in the index")
    parser.add_argument("--id-col", help="Company-id column in the index")
    parser.add_argument("--website-col", help="Website column in the index")
    parser.add_argument("--cik-col", help="SEC CIK column in the index")
    parser.add_argument("--ticker-col", help="Ticker column in the index")
    parser.add_argument("--no-edgar", dest="use_edgar", action="store_false",
                        help="Disable the EDGAR ticker bridge (fully offline, name/CIK only)")
    parser.add_argument("--tenk", dest="use_tenk", action="store_true",
                        help="Enable the 10-K website pass: look up each CIK's latest annual "
                             "report on EDGAR and fill missing websites (adds website_source "
                             "and website_10k columns)")
    parser.add_argument("--no-llm", dest="use_llm", action="store_false",
                        help="With --tenk, disable the Claude fallback (regex extraction only)")
    parser.add_argument("--snowflake", dest="use_snowflake", action="store_true",
                        help="Enable the Snowflake pass: for rows the CSV index couldn't "
                             "match, resolve company_id from the company's website (primary) "
                             "or EDGAR ticker (fallback) via filtered Snowflake queries "
                             "(adds a company_id_source column)")
    parser.add_argument("--no-sf-append", dest="sf_append", action="store_false",
                        help="With --snowflake, don't append newly-discovered companies "
                             "back to the CSV index (lookup only)")
    args = parser.parse_args()

    input_path = Path(args.input_csv)
    index_path = Path(args.index_csv)
    if not input_path.exists():
        sys.exit(f"Input CSV not found: {input_path}")
    if not index_path.exists():
        sys.exit(f"Index CSV not found: {index_path}")

    output_path = (
        Path(args.output_csv)
        if args.output_csv
        else input_path.with_name(input_path.stem + "_enriched" + input_path.suffix)
    )

    enrich(input_path, index_path, output_path, args.name_col, args.id_col,
           args.website_col, args.cik_col, args.ticker_col, args.use_edgar,
           args.use_tenk, args.use_llm, args.use_snowflake, args.sf_append)


if __name__ == "__main__":
    main()
