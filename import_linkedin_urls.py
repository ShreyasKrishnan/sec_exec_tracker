"""import_linkedin_urls.py — merge Parallel AI enriched LinkedIn URLs back into
the pipeline and re-consolidate the final output files.

Workflow:
    1. Parallel AI takes data/parallel_ai_input.csv (executive_name, company_name,
       job_title, company_domain) and returns a CSV with a linkedin_url column added.

    2. Save that file anywhere — pass its path as the first argument here.

    3. This script:
         a. Loads the LinkedIn URL map from the Parallel AI output.
         b. Merges the URLs into the pre-consolidation files for July and August.
         c. Re-runs consolidate_csv.py on each month to produce updated final outputs.

Usage:
    python import_linkedin_urls.py <parallel_ai_output.csv>
    python import_linkedin_urls.py <parallel_ai_output.csv> --dry-run   # preview only

The Parallel AI output CSV must have at least these columns (column names are
matched case-insensitively):
    executive_name   (or "full_name", "name", "contact_name")
    company_name     (or "company", "organization", "account_name")
    linkedin_url     (or "linkedin", "linkedin_profile", "profile_url")

All other columns in the file are ignored.
"""

from __future__ import annotations

import argparse
import csv
import re
import subprocess
import sys
from pathlib import Path

# ---------------------------------------------------------------------------
# Files to update (pre-consolidation, one row per executive)
# ---------------------------------------------------------------------------
PRE_CONSOL_FILES = [
    Path("data/2026-07/sec_exec_changes_2026-07-01_to_2026-07-31_enriched_with_articles_with_linkedin.csv"),
    Path("data/sec_exec_changes_2026-08-01_to_2026-08-18_enriched_with_articles_with_linkedin.csv"),
]

# Consolidated output targets: (pre_consol_file  →  consolidated_output)
CONSOL_TARGETS = [
    (
        Path("data/2026-07/sec_exec_changes_2026-07-01_to_2026-07-31_enriched_with_articles_with_linkedin.csv"),
        Path("data/2026-07/sec_exec_changes_2026-07-FINAL_consolidated.csv"),
    ),
    (
        Path("data/sec_exec_changes_2026-08-01_to_2026-08-18_enriched_with_articles_with_linkedin.csv"),
        Path("data/sec_exec_changes_2026-08-01_to_2026-08-18_enriched_with_articles_with_linkedin_consolidated.csv"),
    ),
]

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

_LINKEDIN_SLUG_RE = re.compile(r"linkedin\.com/in/([a-zA-Z0-9\-_%]+)", re.IGNORECASE)


def _normalize_linkedin_url(url: str) -> str:
    m = _LINKEDIN_SLUG_RE.search(url or "")
    if not m:
        return (url or "").strip()
    return f"https://www.linkedin.com/in/{m.group(1).lower().rstrip('/')}"


def _find_col(fieldnames: list[str], *candidates: str) -> str | None:
    """Return the first column name that matches any candidate (case-insensitive)."""
    lower = {f.lower(): f for f in fieldnames}
    for c in candidates:
        if c.lower() in lower:
            return lower[c.lower()]
    return None


def _normalize_key(name: str, company: str) -> tuple[str, str]:
    return name.strip().lower(), company.strip().lower()


# ---------------------------------------------------------------------------
# Load Parallel AI output
# ---------------------------------------------------------------------------

def load_enriched(path: Path) -> dict[tuple[str, str], dict]:
    """Return {(exec_name_lower, company_lower): {"url": ..., "confidence": ...}}."""
    with path.open(newline="", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        fields = reader.fieldnames or []

        name_col       = _find_col(fields, "executive_name", "full_name", "name", "contact_name")
        company_col    = _find_col(fields, "company_name", "company", "organization", "account_name")
        url_col        = _find_col(fields, "linkedin_url", "linkedin_profile_url", "linkedin", "linkedin_profile", "profile_url")
        confidence_col = _find_col(fields, "linkedin_confidence", "confidence")

        if not name_col or not company_col or not url_col:
            sys.exit(
                f"Could not find required columns in {path}.\n"
                f"  Name column found   : {name_col!r}\n"
                f"  Company column found: {company_col!r}\n"
                f"  LinkedIn column found: {url_col!r}\n"
                f"  Available columns   : {fields}"
            )

        result: dict[tuple[str, str], dict] = {}
        blank = 0
        for row in reader:
            li_url = _normalize_linkedin_url(row.get(url_col, ""))
            if not li_url:
                blank += 1
                continue
            key = _normalize_key(row.get(name_col, ""), row.get(company_col, ""))
            result[key] = {
                "url":        li_url,
                "confidence": (row.get(confidence_col, "") or "").strip().lower()
                              if confidence_col else "",
            }

        print(f"Loaded {len(result)} LinkedIn URLs from {path.name}  ({blank} blank rows skipped)")
        return result


# ---------------------------------------------------------------------------
# Merge into a pre-consolidation file
# ---------------------------------------------------------------------------

def merge_into_file(file_path: Path, li_map: dict, dry_run: bool) -> int:
    """Merge LinkedIn URLs from li_map into file_path. Returns count of updates."""
    if not file_path.exists():
        print(f"  SKIP (not found): {file_path}")
        return 0

    with file_path.open(newline="", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        fields = list(reader.fieldnames or [])
        rows   = list(reader)

    for col in ("linkedin_url", "linkedin_confidence", "linkedin_source", "person_id"):
        if col not in fields:
            fields.append(col)
    for row in rows:
        row.setdefault("linkedin_url",        "")
        row.setdefault("linkedin_confidence", "")
        row.setdefault("linkedin_source",     "")
        row.setdefault("person_id",           "")

    updated = 0
    for row in rows:
        # Skip rows that already have a URL
        if row.get("linkedin_url"):
            continue
        key   = _normalize_key(row.get("executive_name", ""), row.get("company_name", ""))
        entry = li_map.get(key)
        if entry:
            row["linkedin_url"]        = entry["url"]
            row["linkedin_confidence"] = entry["confidence"]
            row["linkedin_source"]     = "parallel_ai"
            updated += 1

    print(f"  {file_path.name}: {updated} rows updated  ({len(rows) - updated} unchanged)")

    if not dry_run:
        with file_path.open("w", newline="", encoding="utf-8-sig") as f:
            writer = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
            writer.writeheader()
            writer.writerows(rows)

    return updated


# ---------------------------------------------------------------------------
# Re-consolidate
# ---------------------------------------------------------------------------

def reconsolidate(pre_consol: Path, output: Path, dry_run: bool) -> None:
    if not pre_consol.exists():
        print(f"  SKIP consolidate (source not found): {pre_consol}")
        return
    if dry_run:
        print(f"  [dry-run] Would consolidate {pre_consol.name} -> {output.name}")
        return
    cmd = [sys.executable, "consolidate_csv.py", str(pre_consol), str(output)]
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.stdout:
        print(result.stdout.strip())
    if result.stderr:
        print(result.stderr.strip())


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(
        description="Merge Parallel AI enriched LinkedIn URLs back into pipeline files."
    )
    parser.add_argument("enriched_csv", help="Parallel AI output CSV with linkedin_url column")
    parser.add_argument("--dry-run", action="store_true",
                        help="Preview what would change — do not write any files")
    args = parser.parse_args()

    enriched_path = Path(args.enriched_csv)
    if not enriched_path.exists():
        sys.exit(f"File not found: {enriched_path}")

    print(f"\n{'=' * 60}")
    print(f"  Loading Parallel AI output …")
    li_map = load_enriched(enriched_path)

    if not li_map:
        sys.exit("No LinkedIn URLs found in the enriched file — nothing to do.")

    print(f"\n{'=' * 60}")
    print(f"  Merging into pre-consolidation files …")
    total_updated = 0
    for file_path in PRE_CONSOL_FILES:
        total_updated += merge_into_file(file_path, li_map, args.dry_run)

    print(f"\n  Total rows updated: {total_updated}")

    if total_updated == 0:
        print("  No new LinkedIn URLs matched — check that column names align.")
        return

    print(f"\n{'=' * 60}")
    print(f"  Re-consolidating …")
    for pre_consol, output in CONSOL_TARGETS:
        print(f"\n  {pre_consol.parent.name}/{pre_consol.name}")
        reconsolidate(pre_consol, output, args.dry_run)

    if args.dry_run:
        print("\n[dry-run] No files were written.")
    else:
        print("\nDone. Final outputs updated:")
        for _, output in CONSOL_TARGETS:
            if output.exists():
                print(f"  {output}")


if __name__ == "__main__":
    main()
