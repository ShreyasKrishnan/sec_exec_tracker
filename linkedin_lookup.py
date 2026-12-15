"""linkedin_lookup.py — add linkedin_url and person_id to a sec_exec_changes CSV.

Pipeline for each executive row:

  Step 1 — Google search
      Query: site:linkedin.com/in "{executive_name}" "{company_name}"
      Extracts the LinkedIn profile URL from the top result.
      Results cached to disk so re-runs make zero Google API calls.

  Step 2 — Snowflake person lookup
      For all LinkedIn URLs found in Step 1, batch-query
      <PERSON_SF_DATABASE>.<PERSON_SF_SCHEMA>.<PERSON_SF_TABLE> WHERE LINKEDIN_URL IN (...)
      to resolve INDIVIDUAL_ID → person_id.

Output columns added (in this order):
    linkedin_url    — LinkedIn profile URL  (from Google)
    linkedin_source — "google_cse" | "google_cse_no_id" | ""
    person_id       — INDIVIDUAL_ID  (from Snowflake, via linkedin_url)

Usage:
    python linkedin_lookup.py data/sec_exec_changes_..._enriched.csv
    python linkedin_lookup.py data/...enriched.csv out.csv     # explicit output path
    python linkedin_lookup.py data/...enriched.csv --no-cache  # ignore disk cache

Config (.env):
    GOOGLE_CSE_API_KEY=...    # required
    GOOGLE_CSE_ID=...         # required — CSE restricted to linkedin.com/in

    PERSON_SF_DATABASE=<database>          # no defaults; all three required
    PERSON_SF_SCHEMA=<schema>
    PERSON_SF_TABLE=<table>
    # reuses SNOWFLAKE_ACCOUNT / USER / ROLE / WAREHOUSE / AUTHENTICATOR

Cache:
    data/.linkedin_cache.json
        "gs:{name_norm}:{co_norm}" → "<linkedin_url>" | null
"""

from __future__ import annotations

import argparse
import csv
import json
import re
import sys
import time
from pathlib import Path
from typing import Optional

import requests

from config import (
    GOOGLE_CSE_API_KEY,
    GOOGLE_CSE_ID,
    PERSON_SF_DATABASE,
    PERSON_SF_SCHEMA,
    PERSON_SF_TABLE,
    SNOWFLAKE_ACCOUNT,
    SNOWFLAKE_AUTHENTICATOR,
    SNOWFLAKE_PRIVATE_KEY_PASSPHRASE,
    SNOWFLAKE_PRIVATE_KEY_PATH,
    SNOWFLAKE_ROLE,
    SNOWFLAKE_USER,
    SNOWFLAKE_WAREHOUSE,
)

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

LINKEDIN_CACHE_PATH = Path("data/.linkedin_cache.json")
GOOGLE_CSE_URL      = "https://www.googleapis.com/customsearch/v1"
GOOGLE_CSE_DELAY    = 1.1   # seconds between calls — stay inside 100/day free tier
_IN_CHUNK           = 500   # max bind values per Snowflake IN (...)

_NAME_NOISE = {
    "jr", "sr", "ii", "iii", "iv", "v", "dr", "mr", "ms", "mrs",
    "md", "phd", "esq", "cpa", "cfa", "jd", "do",
}


# ---------------------------------------------------------------------------
# Name helpers
# ---------------------------------------------------------------------------

def _normalize_name_tokens(name: str) -> list[str]:
    cleaned = re.sub(r"[^a-z0-9\s]", " ", name.lower())
    return [t for t in cleaned.split() if t and t not in _NAME_NOISE]


# ---------------------------------------------------------------------------
# Disk cache
# ---------------------------------------------------------------------------

class LinkedInCache:
    """JSON cache for Google CSE results.

    Key: "gs:{name_norm}:{co_norm}" → LinkedIn URL string | null
    """

    def __init__(self, path: Path = LINKEDIN_CACHE_PATH, enabled: bool = True):
        self._path    = path
        self._enabled = enabled
        self._data: dict = {}
        self._dirty   = False
        if enabled:
            self._load()

    def _load(self) -> None:
        try:
            self._data = json.loads(self._path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            self._data = {}

    def get(self, key: str):
        return self._data.get(key)

    def set(self, key: str, value) -> None:
        if not self._enabled:
            return
        self._data[key] = value
        self._dirty = True

    def has(self, key: str) -> bool:
        return key in self._data

    def save(self) -> None:
        if not self._dirty:
            return
        try:
            self._path.parent.mkdir(parents=True, exist_ok=True)
            self._path.write_text(
                json.dumps(self._data, ensure_ascii=False, indent=2),
                encoding="utf-8",
            )
        except OSError as exc:
            print(f"  (warning: could not write LinkedIn cache: {exc})")


# ---------------------------------------------------------------------------
# Google Custom Search
# ---------------------------------------------------------------------------

_LINKEDIN_SLUG_RE = re.compile(r"linkedin\.com/in/([a-zA-Z0-9\-_%]+)", re.IGNORECASE)


def _normalize_linkedin_url(url: str) -> str:
    m = _LINKEDIN_SLUG_RE.search(url)
    if not m:
        return ""
    return f"https://www.linkedin.com/in/{m.group(1).lower().rstrip('/')}"


class GoogleCSELookup:
    """Finds a LinkedIn profile URL via Google Custom Search Engine.

    The CSE should be configured to search site:linkedin.com/in.
    Query: site:linkedin.com/in "{exec_name}" "{company_name}"
    """

    def __init__(self):
        self.calls = 0
        self.hits  = 0
        self._enabled = bool(GOOGLE_CSE_API_KEY and GOOGLE_CSE_ID)
        if not self._enabled:
            print(
                "  ERROR: GOOGLE_CSE_API_KEY and GOOGLE_CSE_ID must be set in .env\n"
                "  Create a Custom Search Engine at https://programmablesearchengine.google.com\n"
                "  restricted to linkedin.com/in, then add the keys to .env."
            )

    @property
    def enabled(self) -> bool:
        return self._enabled

    def find_linkedin_url(self, exec_name: str, company_name: str) -> Optional[str]:
        """Return the normalized LinkedIn /in/ URL, or None."""
        if not self._enabled:
            return None

        query  = f'site:linkedin.com/in "{exec_name}" "{company_name}"'
        params = {
            "q":   query,
            "cx":  GOOGLE_CSE_ID,
            "key": GOOGLE_CSE_API_KEY,
            "num": 3,
        }
        try:
            time.sleep(GOOGLE_CSE_DELAY)
            resp = requests.get(GOOGLE_CSE_URL, params=params, timeout=15)
            self.calls += 1
            if resp.status_code != 200:
                print(f"  (Google CSE: HTTP {resp.status_code} for {exec_name!r})")
                return None
            for item in (resp.json().get("items") or []):
                url = _normalize_linkedin_url(item.get("link", ""))
                if url:
                    self.hits += 1
                    return url
        except (requests.RequestException, ValueError) as exc:
            print(f"  (Google CSE: error — {exc})")
        return None


# ---------------------------------------------------------------------------
# Snowflake person lookup (LinkedIn URL → INDIVIDUAL_ID)
# ---------------------------------------------------------------------------

def _quote_ident(name: str) -> str:
    return '"' + str(name).replace('"', '""') + '"'


def _extract_id(val) -> str:
    """Safely extract a scalar string from a value that may be an ARRAY/VARIANT."""
    if val is None:
        return ""
    if isinstance(val, (list, tuple)):
        return str(val[0]) if val else ""
    s = str(val).strip()
    if s.startswith("["):
        try:
            parsed = json.loads(s)
            return str(parsed[0]) if parsed else ""
        except (ValueError, IndexError):
            pass
    return s


class SnowflakePersonLookup:
    """Resolves INDIVIDUAL_ID from a batch of LinkedIn URLs.

    Lazy connection — nothing imported or connected until first query.
    """

    def __init__(self):
        self._conn              = None
        self._connect_attempted = False
        self._connect_failed    = False
        self.url_hits           = 0   # rows resolved from Snowflake
        self.queries            = 0   # live SELECTs issued

    def _fq_table(self) -> str:
        parts = [p for p in (PERSON_SF_DATABASE, PERSON_SF_SCHEMA, PERSON_SF_TABLE) if p]
        return ".".join(_quote_ident(p) for p in parts)

    def _private_key_bytes(self) -> Optional[bytes]:
        if not SNOWFLAKE_PRIVATE_KEY_PATH:
            return None
        from cryptography.hazmat.backends import default_backend
        from cryptography.hazmat.primitives import serialization
        with open(SNOWFLAKE_PRIVATE_KEY_PATH, "rb") as fh:
            key = serialization.load_pem_private_key(
                fh.read(),
                password=(SNOWFLAKE_PRIVATE_KEY_PASSPHRASE.encode()
                          if SNOWFLAKE_PRIVATE_KEY_PASSPHRASE else None),
                backend=default_backend(),
            )
        return key.private_bytes(
            encoding=serialization.Encoding.DER,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        )

    def _connect(self):
        if self._conn is not None:
            return self._conn
        if self._connect_attempted:
            return None
        self._connect_attempted = True

        if not (SNOWFLAKE_ACCOUNT and SNOWFLAKE_USER and PERSON_SF_TABLE):
            print("  (Snowflake: SNOWFLAKE_ACCOUNT/USER or PERSON_SF_TABLE not set — skipping)")
            self._connect_failed = True
            return None

        try:
            import snowflake.connector as sf
        except ImportError:
            print("  (Snowflake: snowflake-connector-python not installed — skipping)")
            self._connect_failed = True
            return None

        kwargs = {"account": SNOWFLAKE_ACCOUNT, "user": SNOWFLAKE_USER}
        for key, val in (
            ("role",      SNOWFLAKE_ROLE),
            ("warehouse", SNOWFLAKE_WAREHOUSE),
            ("database",  PERSON_SF_DATABASE),
            ("schema",    PERSON_SF_SCHEMA),
        ):
            if val:
                kwargs[key] = val

        try:
            pk = self._private_key_bytes()
            if pk is not None:
                kwargs["private_key"] = pk
            elif SNOWFLAKE_AUTHENTICATOR:
                kwargs["authenticator"] = SNOWFLAKE_AUTHENTICATOR
            self._conn = sf.connect(**kwargs)
            self._activate_session()
        except Exception as exc:  # noqa: BLE001
            print(f"  (Snowflake: connection failed — {exc}; person_id will be empty)")
            self._connect_failed = True
            self._conn = None
        return self._conn

    def _activate_session(self) -> None:
        if self._conn is None:
            return
        for stmt in (
            (f"USE ROLE {SNOWFLAKE_ROLE}"           if SNOWFLAKE_ROLE      else None),
            (f"USE WAREHOUSE {SNOWFLAKE_WAREHOUSE}" if SNOWFLAKE_WAREHOUSE else None),
            (f"USE DATABASE {PERSON_SF_DATABASE}"   if PERSON_SF_DATABASE  else None),
            (f"USE SCHEMA {PERSON_SF_SCHEMA}"       if PERSON_SF_SCHEMA    else None),
        ):
            if not stmt:
                continue
            try:
                cur = self._conn.cursor()
                try:
                    cur.execute(stmt)
                finally:
                    cur.close()
            except Exception as exc:  # noqa: BLE001
                print(f"  (Snowflake: '{stmt}' failed — {exc})")

    def close(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:  # noqa: BLE001
                pass
            self._conn = None

    def resolve_by_linkedin_urls(self, urls: list[str]) -> dict[str, str]:
        """Batch lookup: linkedin_url → INDIVIDUAL_ID.

        Returns dict keyed by normalized URL → individual_id string.
        """
        if not urls:
            return {}

        conn = self._connect()
        if conn is None:
            return {}

        table  = self._fq_table()
        result: dict[str, str] = {}

        for start in range(0, len(urls), _IN_CHUNK):
            chunk        = urls[start:start + _IN_CHUNK]
            placeholders = ", ".join(["%s"] * len(chunk))
            sql = (
                f"SELECT INDIVIDUAL_ID, LINKEDIN_URL "
                f"FROM {table} "
                f"WHERE LINKEDIN_URL IN ({placeholders})"
            )
            try:
                cur = conn.cursor()
                try:
                    cur.execute(sql, chunk)
                    for individual_id, linkedin_url in cur.fetchall():
                        pid     = _extract_id(individual_id)
                        url_key = _normalize_linkedin_url(linkedin_url or "")
                        if pid and url_key:
                            result[url_key] = pid
                    self.queries   += 1
                    self.url_hits  += len(result)
                finally:
                    cur.close()
            except Exception as exc:  # noqa: BLE001
                print(f"  (Snowflake: query failed — {exc})")

        return result


# ---------------------------------------------------------------------------
# Snowflake-only person_id lookup (for rows already enriched with linkedin_url)
# ---------------------------------------------------------------------------

def run_person_id_lookup(input_path: Path, output_path: Path) -> int:
    """Add person_id to a pipeline CSV that already has a linkedin_url column.

    Reads *input_path*, batch-queries
    ``<PERSON_SF_DATABASE>.<PERSON_SF_SCHEMA>.<PERSON_SF_TABLE> WHERE LINKEDIN_URL IN (...)``
    to resolve ``INDIVIDUAL_ID -> person_id``, and writes *output_path* with
    the ``person_id`` column filled in.

    Returns the number of rows where person_id was resolved.
    Snowflake auth uses ``externalbrowser`` (SSO) -- a browser tab will open
    on first connection.
    """
    with input_path.open(newline="", encoding="utf-8-sig") as fh:
        reader = csv.DictReader(fh)
        fields: list[str] = list(reader.fieldnames or [])
        rows: list[dict]  = list(reader)

    if "person_id" not in fields:
        fields.append("person_id")
    for row in rows:
        row.setdefault("person_id", "")

    # Collect unique URLs that still need a person_id
    urls_to_check: list[str] = []
    for row in rows:
        url = _normalize_linkedin_url(row.get("linkedin_url", ""))
        if url and not row.get("person_id"):
            urls_to_check.append(url)

    unique_urls = list(set(urls_to_check))

    if not unique_urls:
        print("  No linkedin_url values found — person_id column will be blank.")
        output_path.parent.mkdir(parents=True, exist_ok=True)
        with output_path.open("w", newline="", encoding="utf-8-sig") as fh:
            writer = csv.DictWriter(fh, fieldnames=fields, extrasaction="ignore")
            writer.writeheader()
            writer.writerows(rows)
        return 0

    print(f"  Querying Snowflake for {len(unique_urls)} unique LinkedIn URLs ...")
    print("  (A browser tab will open for SSO authentication if not already authenticated)")

    sf = SnowflakePersonLookup()
    url_to_pid: dict[str, str] = sf.resolve_by_linkedin_urls(unique_urls)
    sf.close()

    resolved = 0
    for row in rows:
        if row.get("person_id"):
            continue
        url = _normalize_linkedin_url(row.get("linkedin_url", ""))
        pid = url_to_pid.get(url, "")
        if pid:
            row["person_id"] = pid
            resolved += 1

    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", newline="", encoding="utf-8-sig") as fh:
        writer = csv.DictWriter(fh, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)

    total_with_url = len(unique_urls)
    print(f"  person_id resolved : {resolved} / {total_with_url} unique URLs matched")
    print(f"  Wrote -> {output_path}")
    return resolved


# ---------------------------------------------------------------------------
# Core enrichment
# ---------------------------------------------------------------------------

def enrich(
    input_path: Path,
    output_path: Path,
    use_cache: bool = True,
    match_threshold: float = 1.0,
) -> None:
    """Add linkedin_url, linkedin_source, person_id columns to an enriched CSV."""

    with input_path.open(newline="", encoding="utf-8-sig") as fh:
        reader   = csv.DictReader(fh)
        in_fields = reader.fieldnames or []
        if "executive_name" not in in_fields:
            sys.exit(f"Input CSV has no 'executive_name' column. Columns: {in_fields}")
        rows = list(reader)

    # New columns appended in order: linkedin_url → linkedin_source → person_id.
    # enforce_column_order ensures article columns lead regardless of the input
    # file's column order (guards against files written before the fix).
    from config import enforce_column_order
    out_fields = list(in_fields)
    for col in ("linkedin_url", "linkedin_source", "person_id"):
        if col not in out_fields:
            out_fields.append(col)
    out_fields = enforce_column_order(out_fields)
    for row in rows:
        row.setdefault("linkedin_url",    "")
        row.setdefault("linkedin_source", "")
        row.setdefault("person_id",       "")

    cache = LinkedInCache(enabled=use_cache)
    gse   = GoogleCSELookup()
    sf    = SnowflakePersonLookup()

    if not gse.enabled:
        sys.exit(1)

    # -----------------------------------------------------------------
    # Step 1 — Google search → LinkedIn URL
    # -----------------------------------------------------------------
    # Dedupe by (exec_name, company_name) so the same person across
    # multiple filings only costs one Google query.
    seen_keys: dict[str, Optional[str]] = {}   # cache_key → linkedin_url | None

    total = len(rows)
    print(f"Rows to search: {total}")

    for i, row in enumerate(rows, 1):
        exec_name    = (row.get("executive_name") or "").strip()
        company_name = (row.get("company_name")   or "").strip()
        if not exec_name:
            continue

        name_norm = " ".join(_normalize_name_tokens(exec_name))
        co_norm   = " ".join(_normalize_name_tokens(company_name))
        key       = f"gs:{name_norm}:{co_norm}"

        if key in seen_keys:
            li_url = seen_keys[key]
        elif cache.has(key):
            li_url = cache.get(key)
            seen_keys[key] = li_url
        else:
            li_url = gse.find_linkedin_url(exec_name, company_name)
            cache.set(key, li_url)
            seen_keys[key] = li_url

        if li_url:
            row["linkedin_url"]    = li_url
            row["linkedin_source"] = "google_cse"

        if i % 50 == 0 or i == total:
            found = sum(1 for r in rows[:i] if r.get("linkedin_url"))
            print(f"  [{i}/{total}] Google calls={gse.calls}  URLs found={found}")

        # Save cache every 100 rows so a crash doesn't lose progress
        if i % 100 == 0:
            cache.save()

    cache.save()

    google_hits = sum(1 for r in rows if r.get("linkedin_url"))
    print(f"\nStep 1 complete — LinkedIn URLs found: {google_hits} / {total}")

    # -----------------------------------------------------------------
    # Step 2 — Snowflake: LinkedIn URL → INDIVIDUAL_ID (person_id)
    # -----------------------------------------------------------------
    unique_urls = sorted({
        r["linkedin_url"] for r in rows if r.get("linkedin_url")
    })
    print(f"Step 2 — resolving {len(unique_urls)} unique LinkedIn URLs via Snowflake ...")

    url_to_pid = sf.resolve_by_linkedin_urls(unique_urls)

    for row in rows:
        li_url = row.get("linkedin_url", "")
        if li_url:
            pid = url_to_pid.get(_normalize_linkedin_url(li_url), "")
            row["person_id"] = pid
            if not pid:
                row["linkedin_source"] = "google_cse_no_id"

    sf.close()

    # -----------------------------------------------------------------
    # Write output
    # -----------------------------------------------------------------
    with output_path.open("w", newline="", encoding="utf-8-sig") as fh:
        writer = csv.DictWriter(fh, fieldnames=out_fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)

    rows_with_url = sum(1 for r in rows if r.get("linkedin_url"))
    rows_with_pid = sum(1 for r in rows if r.get("person_id"))

    print(f"\n{'-' * 55}")
    print(f"  Rows in input               : {total:>6}")
    print(f"  LinkedIn URLs found (Google) : {rows_with_url:>6}  (calls: {gse.calls}  hits: {gse.hits})")
    print(f"  Person IDs resolved (SF)    : {rows_with_pid:>6}  (queries: {sf.queries})")
    print(f"  No person_id (URL not in person table): {rows_with_url - rows_with_pid:>6}")
    print(f"  No LinkedIn URL found       : {total - rows_with_url:>6}")
    print(f"{'-' * 55}")
    print(f"  Wrote -> {output_path}\n")


# ---------------------------------------------------------------------------
# Entry points
# ---------------------------------------------------------------------------

def run(input_path: Path, output_path: Path, use_cache: bool = True) -> None:
    """Entry point for run_full_pipeline.py."""
    enrich(input_path, output_path, use_cache=use_cache)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Add linkedin_url and person_id to a sec_exec_changes CSV via "
                    "Google search → Snowflake lookup."
    )
    parser.add_argument("input_csv",  help="Enriched executive-changes CSV")
    parser.add_argument("output_csv", nargs="?",
                        help="Output path (default: <input>_with_linkedin.csv)")
    parser.add_argument("--no-cache", dest="use_cache", action="store_false",
                        help="Ignore and overwrite the on-disk LinkedIn cache")
    args = parser.parse_args()

    input_path = Path(args.input_csv)
    if not input_path.exists():
        sys.exit(f"Input CSV not found: {input_path}")

    output_path = (
        Path(args.output_csv)
        if args.output_csv
        else input_path.with_name(input_path.stem + "_with_linkedin.csv")
    )

    enrich(input_path, output_path, use_cache=args.use_cache)


if __name__ == "__main__":
    main()
