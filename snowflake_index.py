"""snowflake_index.py — resolve company_id from a company's website or ticker via Snowflake.

`enrich_csv.py --snowflake` uses this to look up company_id for exec-change rows that the
static Company_Index.csv couldn't match. The company table in Snowflake is far too large
to load wholesale, so this issues **filtered, batched `IN (...)` queries** keyed on only
the websites/tickers present in the current batch.

    lookup = SnowflakeCompanyLookup()
    by_website, by_ticker = lookup.resolve({"www.axiscapital.com"}, {"AXS"})
    #   -> ({"www.axiscapital.com": ("11375697", "www.axiscapital.com")}, {...})
    lookup.close()

Website is the primary key (it comes from the company's 10-K); ticker (resolved upstream
via the EDGAR bridge) is the fallback for rows whose website didn't match.

Connection is lazy — nothing is imported or connected until the first `resolve()` call,
so runs without `--snowflake` pay no cost. Auth is key-pair (SNOWFLAKE_PRIVATE_KEY_PATH)
or SSO (SNOWFLAKE_AUTHENTICATOR=externalbrowser); see config.py. Connection/query errors
are swallowed (logged) so a run degrades to CSV-only rather than crashing.
"""

from __future__ import annotations

from typing import Optional

from config import (
    SNOWFLAKE_ACCOUNT,
    SNOWFLAKE_AUTHENTICATOR,
    SNOWFLAKE_DATABASE,
    SNOWFLAKE_ID_COL,
    SNOWFLAKE_NAME_COL,
    SNOWFLAKE_PRIVATE_KEY_PASSPHRASE,
    SNOWFLAKE_PRIVATE_KEY_PATH,
    SNOWFLAKE_ROLE,
    SNOWFLAKE_SCHEMA,
    SNOWFLAKE_TABLE,
    SNOWFLAKE_TICKER_COL,
    SNOWFLAKE_USER,
    SNOWFLAKE_WAREHOUSE,
    SNOWFLAKE_WEBSITE_COL,
)
from website_from_10k import _normalize_domain
from enrich_csv import normalize_ticker

# Max bind values per IN (...) query. Snowflake's hard limit is far higher, but chunking
# keeps individual statements small and predictable.
_IN_CHUNK = 1000


def _quote_ident(name: str) -> str:
    """Quote a SQL identifier defensively (double-quote, escape embedded quotes).

    Table/column names come from config, not user input, but quoting avoids surprises
    with reserved words or mixed-case Snowflake identifiers.
    """
    return '"' + str(name).replace('"', '""') + '"'


class SnowflakeCompanyLookup:
    """Resolves company_id for a batch of websites/tickers via filtered Snowflake queries.

    Lazily connects on first use. Mirrors the counter/lazy-init conventions of
    website_from_10k.TenKWebsiteLookup so enrich_csv can print a uniform summary.
    """

    def __init__(self):
        self._conn = None
        self._connect_attempted = False
        self._connect_failed = False
        # Run counters (for the enrich_csv summary).
        self.website_hits = 0     # rows resolved by website
        self.ticker_hits = 0      # rows resolved by ticker (website missed)
        self.queries = 0          # live SELECTs issued
        self.rows_added_to_csv = 0  # set by enrich_csv after write-back

    # --- connection ------------------------------------------------------------------
    def _fq_table(self) -> str:
        parts = [p for p in (SNOWFLAKE_DATABASE, SNOWFLAKE_SCHEMA, SNOWFLAKE_TABLE) if p]
        return ".".join(_quote_ident(p) for p in parts)

    def _private_key_bytes(self) -> Optional[bytes]:
        """Load and DER-encode the private key for key-pair auth, or None."""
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
        """Open the Snowflake connection once. Returns the connection or None on failure."""
        if self._conn is not None:
            return self._conn
        if self._connect_attempted:
            return None  # already tried and failed; don't hammer
        self._connect_attempted = True

        if not (SNOWFLAKE_ACCOUNT and SNOWFLAKE_USER and SNOWFLAKE_TABLE):
            print("  (Snowflake: SNOWFLAKE_ACCOUNT/USER/TABLE not set — skipping, CSV-only)")
            self._connect_failed = True
            return None

        try:
            import snowflake.connector as sf
        except ImportError:
            print("  (Snowflake: snowflake-connector-python not installed — skipping)")
            self._connect_failed = True
            return None

        kwargs = {
            "account": SNOWFLAKE_ACCOUNT,
            "user": SNOWFLAKE_USER,
        }
        for key, val in (
            ("role", SNOWFLAKE_ROLE),
            ("warehouse", SNOWFLAKE_WAREHOUSE),
            ("database", SNOWFLAKE_DATABASE),
            ("schema", SNOWFLAKE_SCHEMA),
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
        except Exception as exc:  # noqa: BLE001 — degrade to CSV-only on any auth/conn error
            print(f"  (Snowflake: connection failed — {exc}; continuing CSV-only)")
            self._connect_failed = True
            self._conn = None
        return self._conn

    def _activate_session(self) -> None:
        """Explicitly activate role/warehouse after connect.

        With SSO, passing warehouse/role as connect() kwargs does not reliably make
        them the *active* session context (CURRENT_WAREHOUSE() can be NULL), which then
        fails queries with "No active warehouse selected". Issuing USE statements fixes
        this. Each is best-effort so a missing grant doesn't abort the whole run.
        """
        if self._conn is None:
            return
        for stmt in (
            (f"USE ROLE {SNOWFLAKE_ROLE}" if SNOWFLAKE_ROLE else None),
            (f"USE WAREHOUSE {SNOWFLAKE_WAREHOUSE}" if SNOWFLAKE_WAREHOUSE else None),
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

    # --- lookup ----------------------------------------------------------------------
    def _query_in(self, select_cols: list[str], filter_col: str, filter_fn,
                  values: list[str]) -> list[tuple]:
        """Run `SELECT select_cols FROM table WHERE filter_fn(filter_col) IN (values)`.

        `filter_fn` wraps the column expression, e.g. lambda c: f"LOWER({c})". Values are
        passed as bind parameters and chunked. Returns the raw rows across all chunks.
        """
        conn = self._connect()
        if conn is None or not values:
            return []

        col_sql = ", ".join(_quote_ident(c) for c in select_cols)
        table = self._fq_table()
        filt = filter_fn(_quote_ident(filter_col))
        rows: list[tuple] = []
        for start in range(0, len(values), _IN_CHUNK):
            chunk = values[start:start + _IN_CHUNK]
            placeholders = ", ".join(["%s"] * len(chunk))
            sql = f"SELECT {col_sql} FROM {table} WHERE {filt} IN ({placeholders})"
            try:
                cur = conn.cursor()
                try:
                    cur.execute(sql, chunk)
                    rows.extend(cur.fetchall())
                    self.queries += 1
                finally:
                    cur.close()
            except Exception as exc:  # noqa: BLE001
                print(f"  (Snowflake: query failed — {exc})")
                break
        return rows

    def resolve(self, websites: set[str], tickers: set[str]):
        """Resolve company_id for a batch of websites and tickers.

        Returns ``(by_website, by_ticker)`` where each maps a normalized key ->
        ``(company_id, website)``. Only tickers whose company was not already found by
        website need be passed by the caller, but passing extras is harmless.
        """
        by_website: dict[str, tuple[str, str]] = {}
        by_ticker: dict[str, tuple[str, str]] = {}

        # Normalize + dedupe keys; keep a map back to the canonical key for lookup.
        web_keys = sorted({_normalize_domain(w) for w in websites if w})
        web_keys = [w for w in web_keys if w]
        if web_keys:
            rows = self._query_in(
                [SNOWFLAKE_ID_COL, SNOWFLAKE_WEBSITE_COL],
                SNOWFLAKE_WEBSITE_COL, lambda c: f"LOWER({c})", web_keys)
            for cid, web in rows:
                key = _normalize_domain(web or "")
                if key:
                    by_website[key] = (str(cid) if cid is not None else "", (web or "").strip())
            self.website_hits = len(by_website)

        tick_keys = sorted({normalize_ticker(t) for t in tickers if t})
        tick_keys = [t for t in tick_keys if t]
        if tick_keys:
            rows = self._query_in(
                [SNOWFLAKE_ID_COL, SNOWFLAKE_WEBSITE_COL, SNOWFLAKE_TICKER_COL],
                SNOWFLAKE_TICKER_COL, lambda c: f"UPPER({c})", tick_keys)
            for cid, web, tick in rows:
                key = normalize_ticker(tick or "")
                if key:
                    by_ticker[key] = (str(cid) if cid is not None else "", (web or "").strip())
            self.ticker_hits = len(by_ticker)

        return by_website, by_ticker
