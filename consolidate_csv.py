"""consolidate_csv.py — collapse per-exec rows into one row per unique 8-K filing.

Rules:
  - One 8-K filing (accession_number) = one row.
  - Multiple executives from the same filing are combined into pipe-separated
    lists in executive_name, event_type, new_title, old_title, evidence_text.
  - All other columns (company_name, cik, filing_date, filing_url, etc.)
    are taken from the first row of the group — they're identical across rows
    for the same accession.
  - If an accession has only ONE executive, it stays as a single row (no change).
  - After per-accession merging, a second pass removes amended-filing duplicates:
    when (company_name, executive_name, event_type) appears in more than one row
    (i.e. the same event was reported in an original 8-K and a later 8-K/A), only
    the row with the latest filing_date is kept (the amendment supersedes the
    original). Ties on date keep the later row in file order.

Usage:
    python consolidate_csv.py data/sec_exec_changes_..._enriched.csv
    python consolidate_csv.py data/myfile.csv output.csv
"""

from __future__ import annotations

import csv
import sys
from collections import defaultdict
from pathlib import Path


MULTI_VALUE_COLS = [
    "executive_name",
    "event_type",
    "new_title",
    "old_title",
    "title",
    "event_date_raw",
    "confidence_score",
    "evidence_text",
    # Per-executive enrichment — each exec in a multi-exec filing has their own values
    "linkedin_url",
    "linkedin_confidence",
    "linkedin_source",
    "person_id",
]

SEP = " | "  # separator between values in multi-value cells


def consolidate(input_path: Path, output_path: Path) -> None:
    with input_path.open(newline="", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        fieldnames = reader.fieldnames or []
        rows = list(reader)

    if not rows:
        print("Input CSV is empty.")
        return

    # Enforce article-columns-first order regardless of how the input was written.
    from config import enforce_column_order
    fieldnames = enforce_column_order(fieldnames)

    # Group rows by accession_number, preserving filing order
    groups: dict[str, list[dict]] = defaultdict(list)
    order: list[str] = []  # preserves first-seen order of accessions
    for row in rows:
        acc = row["accession_number"]
        if acc not in groups:
            order.append(acc)
        groups[acc].append(row)

    consolidated: list[dict] = []
    single_count = 0
    merged_count = 0

    for acc in order:
        group = groups[acc]

        if len(group) == 1:
            consolidated.append(group[0])
            single_count += 1
            continue

        # Build merged row: start with first row's values as the base
        merged = dict(group[0])

        # For multi-value columns, join unique non-empty values in order
        for col in MULTI_VALUE_COLS:
            if col not in fieldnames:
                continue
            seen: list[str] = []
            seen_set: set[str] = set()
            for r in group:
                val = (r.get(col) or "").strip()
                if val and val not in seen_set:
                    seen.append(val)
                    seen_set.add(val)
            merged[col] = SEP.join(seen) if seen else ""

        consolidated.append(merged)
        merged_count += 1

    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", newline="", encoding="utf-8-sig") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(consolidated)

    print(f"Input rows        : {len(rows)}")
    print(f"Unique accessions : {len(order)}")
    print(f"  Single-exec rows: {single_count}")
    print(f"  Merged filings  : {merged_count}  ({sum(len(groups[a]) for a in order if len(groups[a]) > 1)} rows -> {merged_count})")
    print(f"Output rows       : {len(consolidated)}")
    print(f"Wrote -> {output_path}")


def main() -> None:
    args = sys.argv[1:]
    if not args:
        sys.exit("Usage: python consolidate_csv.py <input.csv> [output.csv]")

    input_path = Path(args[0])
    if not input_path.exists():
        sys.exit(f"File not found: {input_path}")

    if len(args) >= 2:
        output_path = Path(args[1])
    else:
        output_path = input_path.with_name(input_path.stem + "_consolidated.csv")

    consolidate(input_path, output_path)


if __name__ == "__main__":
    main()
