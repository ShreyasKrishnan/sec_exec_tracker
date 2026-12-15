"""
clean_csv.py — Post-export data quality cleaner for sec_exec_changes CSV files.

Applies five fixes identified in the data review:
  1. Drop XBRL / schema boilerplate rows (evidence_text contains XML taxonomy noise)
  2. Drop rows where executive_name is not a plausible human name
  3. Clean title fragment artifacts from old_title / new_title
  4. Deduplicate: per (cik, executive_name, event_type, event_date_raw), keep
     the row with the highest confidence_score and richest evidence
  5. Rename accession_number -> cik_source (the column stored the CIK, not an
     accession number); flag rows where confidence_score < 0.90 as "unverified"

Usage:
    python clean_csv.py                          # cleans the single CSV in data/
    python clean_csv.py data/my_file.csv         # explicit input
    python clean_csv.py data/in.csv data/out.csv # explicit input + output

Outputs:
    <stem>_clean.csv        — cleaned rows
    <stem>_rejected.csv     — dropped rows with a drop_reason column
"""

from __future__ import annotations

import csv
import re
import sys
from pathlib import Path


# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

CONFIDENCE_UNVERIFIED_THRESHOLD = 0.90

# XBRL / taxonomy patterns — any evidence_text matching one of these is noise
XBRL_PATTERNS = [
    re.compile(p, re.IGNORECASE)
    for p in [
        r"\bEX-101\.",
        r"\bXBRL\b",
        r"IDEA:\s*XBRL DOCUMENT",
        r"link:calculationLink",
        r"link:presentationLink",
        r"link:definitionLink",
        r"nsuri.*xbrl\.org",
        r"xbrltype.*ItemType",
        r"\"localname\":",
        r"Entity Central Index Key",
        r"Entity Emerging Growth Company",
        r"Entity Ex Transition Period",
        r"Entity File Number",
        r"Trading Symbol",
        r"Security 12b Title",
        r"Security Exchange Name",
        r"Written Communications",
        r"Soliciting Material",
        r"Pre.?Commencement Tender Offer",
        r"Taxonomy Extension",
        r"\.xsd\b",
        r"\bDEFINITION LINKBASE\b",
        r"\bLABEL LINKBASE\b",
        r"\bPRESENTATION LINKBASE\b",
        r"\+ References Reference",
        r"\+ Details Name: dei_",
        r"auth_ref.*r[0-9]",
        r"link:calculationLink",
        r"documentationIndicate if",
        r"Definition Indicate",
    ]
]

# Non-person name patterns — executive_name values that are definitely not humans
NON_PERSON_PATTERNS = [
    re.compile(p, re.IGNORECASE)
    for p in [
        # Document / legal artefact phrases
        r"^(Compensatory Arrangements?|Release Agreement|Consulting Agreement|"
        r"Current Report|Regulation S-K|Amended (and Restated )?Offer Letter|"
        r"Letter Agreement|Severance Agreement|Employment Agreement|"
        r"Registration Statement|Restated Employment Agreement|"
        r"Merger Agreement|Cooperation Agreement|Offer Letter|Good Reason|"
        r"Reedy|Lubow|Gorman|Brager)$",

        # Class / board size language
        r"^Class (I{1,3}|IV|V|VI|VII|VIII)\b",
        r"^(Non-Executive Chairman|Independent (Trustee|Director)|"
        r"Non-employee Director)$",

        # Committee / governance labels
        r"^(Audit Committee|Compensation Committee|Nominating|"
        r"Governance Committee|Board'?s? (Governance|Audit|Compensation))$",

        # FedEx / pension plan name artifacts
        r"FedEx Freight (Retirement|Employees)",
        r"Parity Plan",

        # XBRL / taxonomy entity names
        r"Entity (Central Index Key|Emerging Growth|Ex Transition|File Number|"
        r"Registrant|Incorporation|Tax Identification)",
        r"(References Reference|Definition Indicate|Document Quarterly Report|"
        r"Extended Transition Period|Document And Entity Information|"
        r"Amendment Flag (City Area|Amendment Flag)|"
        r"LINKBASE DOCUMENT Soliciting Material|Address Line Two Second)",

        # Sentence-fragment "names"
        r"^(United States( Delegate)?|Company'?s? (Common Stock|CEO|Agreement|"
        r"Registration Statement|Corporate Governance|Quarterly Report|"
        r"Executive Severance|General Counsel)|"
        r"(Flushing|New) Directors|Incoming Directors|"
        r"Investor Relations|Industrial Powertrain Solutions|"
        r"Security Bank|Management Organization|"
        r"Global Flexible Packaging Solutions|Amcor Flexibles North America|"
        r"Yost Letter Agreement|Existing Employment Agreement|General Release)$",

        # XBRL Cover page signatures that match FULL_NAME_PATTERN
        r"XBRL (LABEL|SCHEMA|PRESENTATION|TAXONOMY) FILE",
        r"Document (And Entity Information|Quarterly Report|Type Amendment Flag)",
        r"^(Samuel Gibson Chief Executive|Laura Marie Kalesnik Laura|"
        r"Lana Eddy Lana Eddy)$",

        # Catch-all: names that are ≥ 5 tokens (almost certainly phrases)
    ]
]

# Title fragment substrings that indicate old_title / new_title is a sentence
# fragment rather than an actual role title
TITLE_FRAGMENT_PATTERNS = [
    re.compile(p, re.IGNORECASE)
    for p in [
        r"\beffective as\b",
        r"\bpursuant to\b",
        r"\bfrom time to time\b",
        r"\bthe FedEx Freight\b",
        r"\bRetirement Savings Plan\b",
        r"\bInternal Revenue Code\b",
        r"\bplan II\b",
        r"\bcalendar year\b",
        r"\bfollowing the (Distribution|Spin-Off)\b",
        r"\bstockholders following\b",
    ]
]

# Minimum token count for a name to ever be valid (single-token names are junk)
MIN_NAME_TOKENS = 2
MAX_NAME_TOKENS = 5  # "John A. Smith Jr." is 4 tokens; anything longer is a phrase


# ---------------------------------------------------------------------------
# Filter functions
# ---------------------------------------------------------------------------

def is_xbrl_noise(evidence: str) -> bool:
    """Return True if evidence_text contains XBRL / taxonomy boilerplate."""
    if not evidence:
        return False
    for pat in XBRL_PATTERNS:
        if pat.search(evidence):
            return True
    return False


def is_valid_person_name(name: str) -> bool:
    """
    Return True only if name looks like a plausible human name.

    Rules (intentionally conservative — we prefer false-negatives over
    admitting junk):
      • 2–5 whitespace-separated tokens
      • Each token starts with an uppercase letter
      • Does not match any NON_PERSON_PATTERNS
      • Does not consist entirely of uppercase tokens (acronym / label)
      • At least one token has a lowercase character (i.e., not all-caps)
    """
    if not name or not name.strip():
        return False

    name = name.strip()

    for pat in NON_PERSON_PATTERNS:
        if pat.search(name):
            return False

    tokens = name.split()
    if len(tokens) < MIN_NAME_TOKENS or len(tokens) > MAX_NAME_TOKENS:
        return False

    # All tokens must start uppercase (filters "the Company", "a member", etc.)
    if not all(t[0].isupper() for t in tokens if t):
        return False

    # Reject all-caps strings like "LINKBASE DOCUMENT" or "United States"
    # exception: allow e.g. "II" as a suffix but not the whole name
    all_upper = all(t.isupper() for t in tokens)
    if all_upper:
        return False

    # Names should not be entirely role / legal keywords
    role_words = {
        "chief", "officer", "president", "director", "manager", "chair",
        "counsel", "treasurer", "secretary", "controller", "lead",
        "vice", "svp", "evp", "vp", "finance", "financial", "operations",
        "technology", "information", "marketing", "revenue", "accounting",
        "medical", "legal", "human", "resources", "development", "corporate",
        "independent", "senior", "executive", "business", "principal",
        "administrative", "people", "member", "board", "committee",
        "arrangements", "certain", "officers", "effective", "interim",
    }
    lower_tokens = {t.lower().rstrip(".,;:()") for t in tokens}
    if lower_tokens.issubset(role_words):
        return False

    # Reject if contains legal boilerplate words mid-name
    noise_words = {
        "agreement", "report", "plan", "policy", "statement", "act",
        "company", "inc", "corp", "holdings", "regulation", "securities",
        "exchange", "class", "annual", "meeting", "date", "release",
        "amendment", "restated", "transition", "pension", "salary",
        "stock", "equity", "retainer", "compensation", "committee",
        "linkbase", "taxonomy", "document", "entity", "xbrl",
        "closing", "merger", "separation", "retirement", "vesting",
        "listing", "index", "exhibit", "schedule", "section",
    }
    if lower_tokens & noise_words:
        return False

    return True


def clean_title(title: str | None) -> str | None:
    """
    Return None if title is a sentence fragment; otherwise return the title
    stripped of minor punctuation noise.
    """
    if not title or not title.strip():
        return None

    for pat in TITLE_FRAGMENT_PATTERNS:
        if pat.search(title):
            return None

    # Remove leading/trailing junk punctuation
    cleaned = title.strip().strip(".,;:")
    return cleaned if cleaned else None


# ---------------------------------------------------------------------------
# Deduplication
# ---------------------------------------------------------------------------

def _dedup_key(row: dict) -> tuple:
    """Group-by key for deduplication."""
    return (
        row.get("cik", "").strip(),
        (row.get("executive_name") or "").strip().lower(),
        (row.get("event_type") or "").strip(),
        (row.get("event_date_raw") or "").strip(),
    )


def _richness(row: dict) -> tuple:
    """
    Higher is richer. Used as a tiebreaker within a dedup group.
    We prefer: higher confidence, more populated title fields, longer evidence.
    """
    try:
        conf = float(row.get("confidence_score") or 0)
    except ValueError:
        conf = 0.0

    has_title = 1 if row.get("title") else 0
    has_old = 1 if row.get("old_title") else 0
    has_new = 1 if row.get("new_title") else 0
    ev_len = len(row.get("evidence_text") or "")

    return (conf, has_title + has_old + has_new, ev_len)


def deduplicate(rows: list[dict]) -> list[dict]:
    """
    Within each (cik, executive_name, event_type, event_date_raw) group, keep
    only the richest row (highest confidence, most title fields populated,
    longest evidence).
    """
    groups: dict[tuple, list[dict]] = {}
    for row in rows:
        key = _dedup_key(row)
        groups.setdefault(key, []).append(row)

    result = []
    for group_rows in groups.values():
        best = max(group_rows, key=_richness)
        result.append(best)

    return result


# ---------------------------------------------------------------------------
# Accession number fix
# ---------------------------------------------------------------------------

ACCESSION_NUMBER_RE = re.compile(r"^\d{10}-\d{2}-\d{6}$")


def looks_like_real_accession(value: str) -> bool:
    return bool(ACCESSION_NUMBER_RE.match((value or "").strip()))


# ---------------------------------------------------------------------------
# Main pipeline
# ---------------------------------------------------------------------------

def clean_file(input_path: Path, output_path: Path, rejected_path: Path) -> None:
    print(f"Reading  : {input_path}")

    with input_path.open(newline="", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        original_fieldnames = reader.fieldnames or []
        raw_rows = list(reader)

    total_in = len(raw_rows)
    kept_rows: list[dict] = []
    rejected_rows: list[dict] = []

    # ------------------------------------------------------------------
    # Fix 1 & 2: XBRL noise + non-person name filtering
    # ------------------------------------------------------------------
    for row in raw_rows:
        evidence = row.get("evidence_text", "")
        name = (row.get("executive_name") or "").strip()

        if is_xbrl_noise(evidence):
            row["drop_reason"] = "xbrl_noise_evidence"
            rejected_rows.append(row)
            continue

        if not is_valid_person_name(name):
            row["drop_reason"] = "invalid_executive_name"
            rejected_rows.append(row)
            continue

        kept_rows.append(row)

    after_noise_filter = len(kept_rows)

    # ------------------------------------------------------------------
    # Fix 3: Clean title fragments
    # ------------------------------------------------------------------
    for row in kept_rows:
        row["old_title"] = clean_title(row.get("old_title"))
        row["new_title"] = clean_title(row.get("new_title"))
        row["title"] = clean_title(row.get("title"))

    # ------------------------------------------------------------------
    # Fix 4: Deduplication
    # ------------------------------------------------------------------
    kept_rows = deduplicate(kept_rows)
    after_dedup = len(kept_rows)

    # ------------------------------------------------------------------
    # Fix 5a: Rename / flag accession_number column
    # ------------------------------------------------------------------
    # Check whether the column actually contains real accession numbers.
    # If none of the values look like real accession numbers, rename the column.
    sample = [r.get("accession_number", "") for r in kept_rows[:20]]
    real_accession_count = sum(1 for v in sample if looks_like_real_accession(v))
    rename_accession = real_accession_count == 0

    # Fix 5b: Flag low-confidence rows
    for row in kept_rows:
        try:
            conf = float(row.get("confidence_score") or 0)
        except ValueError:
            conf = 0.0
        row["verified"] = "yes" if conf >= CONFIDENCE_UNVERIFIED_THRESHOLD else "no"

    # ------------------------------------------------------------------
    # Build output fieldnames
    # ------------------------------------------------------------------
    out_fields = list(original_fieldnames)

    if rename_accession and "accession_number" in out_fields:
        out_fields = [
            "cik_source" if f == "accession_number" else f
            for f in out_fields
        ]
        for row in kept_rows:
            row["cik_source"] = row.pop("accession_number", "")

    if "verified" not in out_fields:
        out_fields.append("verified")

    # ------------------------------------------------------------------
    # Write cleaned output
    # ------------------------------------------------------------------
    with output_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=out_fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(kept_rows)

    # ------------------------------------------------------------------
    # Write rejection log
    # ------------------------------------------------------------------
    reject_fields = original_fieldnames + ["drop_reason"]
    with rejected_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=reject_fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rejected_rows)

    # ------------------------------------------------------------------
    # Summary
    # ------------------------------------------------------------------
    print(f"\n{'-'*55}")
    print(f"  Input rows           : {total_in:>6}")
    print(f"  After noise filter   : {after_noise_filter:>6}  "
          f"(dropped {total_in - after_noise_filter})")
    print(f"  After deduplication  : {after_dedup:>6}  "
          f"(merged {after_noise_filter - after_dedup})")
    print(f"  accession_number col : {'renamed -> cik_source' if rename_accession else 'kept (real accession numbers found)'}")
    unverified = sum(1 for r in kept_rows if r.get("verified") == "no")
    print(f"  Unverified (<0.90)   : {unverified:>6}  (flagged, not dropped)")
    print('-'*55)
    print(f'  Wrote clean  -> {output_path}')
    print(f'  Wrote reject -> {rejected_path}')
    print()


def main() -> None:
    args = sys.argv[1:]

    if len(args) >= 2:
        input_path = Path(args[0])
        output_path = Path(args[1])
    elif len(args) == 1:
        input_path = Path(args[0])
        output_path = input_path.with_name(input_path.stem + "_clean" + input_path.suffix)
    else:
        # Auto-detect: look for a CSV in data/ that isn't already cleaned
        data_dir = Path(__file__).parent / "data"
        candidates = [
            p for p in data_dir.glob("*.csv")
            if "_clean" not in p.stem and "_rejected" not in p.stem
            and "(1)" not in p.stem  # skip backup copies
        ]
        if not candidates:
            print("No CSV found in data/. Pass a file path as an argument.")
            sys.exit(1)
        if len(candidates) > 1:
            print(f"Multiple CSVs found in data/. Pass an explicit path.\n"
                  f"Found: {[p.name for p in candidates]}")
            sys.exit(1)
        input_path = candidates[0]
        output_path = input_path.with_name(input_path.stem + "_clean" + input_path.suffix)

    rejected_path = output_path.with_name(output_path.stem.replace("_clean", "") + "_rejected" + output_path.suffix)

    if not input_path.exists():
        print(f"File not found: {input_path}")
        sys.exit(1)

    clean_file(input_path, output_path, rejected_path)


if __name__ == "__main__":
    main()
