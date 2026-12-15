"""website_from_10k.py — resolve a company's website from its latest 10-K filing.

For companies that aren't in the company index (so `enrich_csv.py` leaves their
`website` blank), the website can almost always be recovered from the company's most
recent annual report: a 10-K states its website on the cover page and in the Item 1
"Available Information" section (e.g. "We use our website (www.example.com) ...").

This module exposes `TenKWebsiteLookup`, keyed by SEC CIK, mirroring the caching and
rate-limiting of `enrich_csv.EdgarTickerLookup`:

    lookup = TenKWebsiteLookup()
    result = lookup.website_for_cik("0001214816")   # -> {"website": "www.axiscapital.com", ...}
    lookup.save()

Only public SEC data (the CIK) leaves the machine. Website extraction is regex-first;
a Claude fallback (reusing the credentials in `config.py`) is invoked only when the
regex heuristic is not confident, and can be disabled entirely.
"""

from __future__ import annotations

import json
import re
import threading
import time
from collections import Counter
from pathlib import Path
from typing import Optional

import requests

from config import (
    ANTHROPIC_API_KEY,
    ANTHROPIC_AUTH_TOKEN,
    ANTHROPIC_BASE_URL,
    LLM_ENABLED,
    LLM_MODEL,
    SEC_USER_AGENT,
)


# --- EDGAR endpoints & rate limiting (matches enrich_csv.py conventions) -------------
EDGAR_SUBMISSIONS_URL = "https://data.sec.gov/submissions/CIK{:010d}.json"
EDGAR_ARCHIVE_DOC_URL = "https://www.sec.gov/Archives/edgar/data/{cik}/{acc}/{doc}"
EDGAR_REQUEST_DELAY = 0.12  # seconds between calls; SEC asks for < 10 req/s
TENK_CACHE_PATH = Path("data/.edgar_10k_website_cache.json")

# 10-K variants, most-preferred first. 20-F / 40-F cover foreign private issuers that
# file an annual report instead of a 10-K.
ANNUAL_FORMS = ("10-K", "10-K405", "10-KSB", "10-KT", "20-F", "40-F")

# Domains that appear in virtually every 10-K but are never the company's own site:
# regulators, accounting-standard bodies, and filing infrastructure.
DOMAIN_DENYLIST = {
    "sec.gov", "www.sec.gov", "edgar.sec.gov",
    "fasb.org", "www.fasb.org", "fasab.gov",
    "xbrl.org", "www.xbrl.org", "xbrl.sec.gov",
    "irs.gov", "www.irs.gov",
    "gaap.gov",
    "nyse.com", "www.nyse.com", "nasdaq.com", "www.nasdaq.com",
    "dfinsolutions.com", "toppanmerrill.com", "workiva.com",
}

# Website-context anchor words: a candidate domain appearing near one of these is far
# more likely to be the company's own site (cover page / "Available Information").
_CONTEXT_WORDS_RE = re.compile(
    r"(website|web site|available information|internet address|internet website)",
    re.IGNORECASE,
)
_CONTEXT_WINDOW = 120  # chars on either side of a domain to scan for anchor words

# Matches www.foo.com and http(s)://foo.com/... — captures the host either way.
_URL_RE = re.compile(
    r"(?:https?://)?(www\.[a-z0-9\-]+(?:\.[a-z0-9\-]+)+|[a-z0-9\-]+(?:\.[a-z0-9\-]+)+)",
    re.IGNORECASE,
)
_TAG_RE = re.compile(r"<[^>]+>")
_ENTITY_RE = re.compile(r"&(?:#\d+|[a-z]+);", re.IGNORECASE)

# A domain must end in a plausible TLD to count (avoids matching "item.no" style noise).
_PLAUSIBLE_TLD_RE = re.compile(r"\.(com|net|org|io|co|inc|us|gov|edu|biz|info)$", re.IGNORECASE)


def _normalize_domain(host: str) -> str:
    """Lowercase, strip scheme/path/trailing punctuation from a host token."""
    h = host.strip().lower().rstrip("/.,;:)")
    h = re.sub(r"^https?://", "", h)
    h = h.split("/")[0]
    return h


def _strip_html(html: str) -> str:
    text = _TAG_RE.sub(" ", html)
    text = _ENTITY_RE.sub(" ", text)
    return text


def extract_website(html: str) -> tuple[Optional[str], bool]:
    """Extract the most likely company website from 10-K HTML.

    Returns ``(website, confident)``. ``website`` is a bare host like
    "www.example.com" (or None if nothing plausible was found). ``confident`` is
    True when there is a clear frequency/context winner; False signals the caller
    to try the LLM fallback.
    """
    text = _strip_html(html)

    # Score every candidate domain: frequency + a bonus for appearing near a
    # website-context anchor word.
    freq: Counter[str] = Counter()
    context_bonus: Counter[str] = Counter()

    for m in _URL_RE.finditer(text):
        host = _normalize_domain(m.group(1))
        if not host or "." not in host:
            continue
        if host in DOMAIN_DENYLIST:
            continue
        # Drop bare registrar/regulator second-level domains from the denylist even
        # when they appear without "www.".
        if host.split("www.")[-1] in DOMAIN_DENYLIST:
            continue
        if not _PLAUSIBLE_TLD_RE.search(host):
            continue
        freq[host] += 1
        window = text[max(0, m.start() - _CONTEXT_WINDOW): m.end() + _CONTEXT_WINDOW]
        if _CONTEXT_WORDS_RE.search(window):
            context_bonus[host] += 1

    if not freq:
        return None, False

    # Combined score: frequency plus a heavy weight on website-context proximity.
    scored = sorted(
        freq.keys(),
        key=lambda h: (context_bonus[h] * 5 + freq[h], context_bonus[h], freq[h]),
        reverse=True,
    )
    best = scored[0]

    # Confident when the winner is anchored by website-context, or clearly dominates
    # by frequency over the runner-up.
    runner_freq = freq[scored[1]] if len(scored) > 1 else 0
    confident = context_bonus[best] > 0 or freq[best] >= max(3, runner_freq * 2)
    return best, confident


class TenKWebsiteLookup:
    """Maps a CIK -> website resolved from its latest annual report.

    Results are persisted to a small on-disk JSON cache so repeated CIKs and re-runs
    don't re-hit SEC. Network errors are swallowed (the CIK resolves to no website)
    so a run never crashes on EDGAR. The Claude fallback is used only when the regex
    heuristic is not confident, and only if credentials are configured and enabled.
    """

    def __init__(self, cache_path: Path = TENK_CACHE_PATH, use_llm: bool = True):
        self.cache_path = cache_path
        self.use_llm = use_llm and LLM_ENABLED
        self.headers = {"User-Agent": SEC_USER_AGENT, "Accept-Encoding": "gzip, deflate"}
        self._cache: dict[str, dict] = {}
        self._dirty = False
        self._lock = threading.Lock()  # guards _cache writes and counters under parallelism
        self._llm_client = None
        self._llm_initialized = False
        # Run counters (for the enrich_csv summary).
        self.calls = 0          # live EDGAR requests (submissions + doc fetches)
        self.cache_hits = 0     # CIKs served from cache
        self.regex_hits = 0     # websites resolved by the regex heuristic
        self.llm_hits = 0       # websites resolved (or confirmed) by Claude
        self.no_10k = 0         # CIKs with no annual report on file
        self._load_cache()

    # --- cache -----------------------------------------------------------------------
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
            print(f"  (warning: could not write 10-K website cache: {exc})")

    @staticmethod
    def _normalize_cik(cik: str) -> str:
        digits = re.sub(r"\D", "", cik or "")
        return digits.lstrip("0")

    # --- EDGAR fetch -----------------------------------------------------------------
    def _latest_annual_filing(self, cik_int: int) -> Optional[tuple[str, str]]:
        """Return (accession_number, primary_document) of the newest annual report."""
        url = EDGAR_SUBMISSIONS_URL.format(cik_int)
        try:
            resp = requests.get(url, headers=self.headers, timeout=20)
            self.calls += 1
        except requests.RequestException:
            return None
        finally:
            time.sleep(EDGAR_REQUEST_DELAY)

        if resp.status_code != 200:
            return None
        try:
            recent = resp.json()["filings"]["recent"]
        except (ValueError, KeyError):
            return None

        forms = recent.get("form", [])
        accns = recent.get("accessionNumber", [])
        docs = recent.get("primaryDocument", [])
        dates = recent.get("filingDate", [])
        # filings.recent is newest-first; pick by ANNUAL_FORMS preference, then latest date.
        best_idx = None
        best_key = None  # (form_rank, filing_date)
        for i, form in enumerate(forms):
            if form not in ANNUAL_FORMS:
                continue
            rank = ANNUAL_FORMS.index(form)
            key = (-rank, dates[i] if i < len(dates) else "")
            if best_key is None or key > best_key:
                best_key, best_idx = key, i
        if best_idx is None:
            return None
        acc = accns[best_idx] if best_idx < len(accns) else ""
        doc = docs[best_idx] if best_idx < len(docs) else ""
        if not acc or not doc:
            return None
        return acc, doc

    def _fetch_doc(self, cik_int: int, accession: str, doc: str) -> Optional[str]:
        url = EDGAR_ARCHIVE_DOC_URL.format(
            cik=cik_int, acc=accession.replace("-", ""), doc=doc)
        try:
            resp = requests.get(url, headers=self.headers, timeout=30)
            self.calls += 1
        except requests.RequestException:
            return None
        finally:
            time.sleep(EDGAR_REQUEST_DELAY)
        return resp.text if resp.status_code == 200 else None

    # --- public API ------------------------------------------------------------------
    def website_for_cik(self, cik: str) -> dict:
        """Resolve a website for one CIK. Returns a dict with keys:
        website (str, may be ""), accession, doc_url, source ("regex"|"llm"|"").
        Thread-safe: the cache check/write and counter increments are locked so
        multiple workers can call this concurrently without races.
        """
        key = self._normalize_cik(cik)
        empty = {"website": "", "accession": "", "doc_url": "", "source": ""}
        if not key:
            return empty

        with self._lock:
            if key in self._cache:
                self.cache_hits += 1
                return self._cache[key]

        # Network I/O runs outside the lock so workers don't block each other.
        cik_int = int(key)
        result = dict(empty)

        annual = self._latest_annual_filing(cik_int)
        if annual is None:
            with self._lock:
                self.no_10k += 1
                self._cache[key] = result
                self._dirty = True
            return result

        accession, doc = annual
        doc_url = EDGAR_ARCHIVE_DOC_URL.format(
            cik=cik_int, acc=accession.replace("-", ""), doc=doc)
        result["accession"] = accession
        result["doc_url"] = doc_url

        html = self._fetch_doc(cik_int, accession, doc)
        if html:
            website, confident = extract_website(html)
            if website and confident:
                result["website"], result["source"] = website, "regex"
                with self._lock:
                    self.regex_hits += 1
            elif self.use_llm:
                llm_site = self._llm_website(html)
                if llm_site:
                    result["website"], result["source"] = llm_site, "llm"
                    with self._lock:
                        self.llm_hits += 1
                elif website:
                    result["website"], result["source"] = website, "regex"
                    with self._lock:
                        self.regex_hits += 1
            elif website:
                result["website"], result["source"] = website, "regex"
                with self._lock:
                    self.regex_hits += 1

        with self._lock:
            self._cache[key] = result
            self._dirty = True
        return result

    # --- Claude fallback -------------------------------------------------------------
    def _get_llm_client(self):
        """Lazily build a singleton Anthropic client (same pattern as
        src/extraction/llm_event_detector.py). Returns None if no credentials."""
        if self._llm_initialized:
            return self._llm_client
        self._llm_initialized = True
        try:
            import anthropic  # imported lazily so regex-only runs need no SDK
        except ImportError:
            self._llm_client = None
            return None
        kwargs: dict = {}
        if ANTHROPIC_BASE_URL:
            kwargs["base_url"] = ANTHROPIC_BASE_URL
        if ANTHROPIC_AUTH_TOKEN:
            self._llm_client = anthropic.Anthropic(auth_token=ANTHROPIC_AUTH_TOKEN, **kwargs)
        elif ANTHROPIC_API_KEY:
            self._llm_client = anthropic.Anthropic(api_key=ANTHROPIC_API_KEY, **kwargs)
        else:
            self._llm_client = None
        return self._llm_client

    def _llm_website(self, html: str) -> Optional[str]:
        """Ask Claude for the company's website, given a website-context snippet.

        Sends a trimmed window around website-context anchors (not the whole 10-K)
        to keep tokens small. Returns a bare host or None on any failure.
        """
        client = self._get_llm_client()
        if client is None:
            return None

        text = _strip_html(html)
        # Gather up to ~3 windows around website-context anchors; fall back to the head.
        snippets: list[str] = []
        for m in _CONTEXT_WORDS_RE.finditer(text):
            snippets.append(text[max(0, m.start() - 200): m.end() + 200])
            if len(snippets) >= 3:
                break
        snippet = re.sub(r"\s+", " ", " ... ".join(snippets) or text[:1500]).strip()[:4000]

        prompt = (
            "From the following excerpt of a company's SEC Form 10-K, return ONLY the "
            "company's own website as a bare host (e.g. www.example.com), with no scheme, "
            "path, prose, or markdown. If no company website is present, return the single "
            "word NONE.\n\nExcerpt:\n" + snippet
        )
        try:
            resp = client.messages.create(
                model=LLM_MODEL,
                max_tokens=40,
                messages=[{"role": "user", "content": prompt}],
            )
        except Exception:
            return None
        if getattr(resp, "stop_reason", None) == "refusal":
            return None
        for block in getattr(resp, "content", []) or []:
            if getattr(block, "type", None) == "text":
                answer = (block.text or "").strip()
                if not answer or answer.upper().startswith("NONE"):
                    return None
                host = _normalize_domain(answer.split()[0])
                if "." in host and _PLAUSIBLE_TLD_RE.search(host) and host not in DOMAIN_DENYLIST:
                    return host
                return None
        return None
