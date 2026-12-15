"""recondense_csv.py — Re-apply evidence_condenser to evidence_text in any exec-changes CSV.

Works on both plain and consolidated CSVs. In consolidated CSVs the
evidence_text (and executive_name) columns are pipe-separated; each
segment is condensed individually, paired with the name that appears
in that segment where possible.

A .bak copy of the original is kept alongside the output.

Usage:
    python recondense_csv.py data/sec_exec_changes_..._consolidated.csv
    python recondense_csv.py data/input.csv data/output.csv   # explicit output
"""

from __future__ import annotations

import csv
import shutil
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.extraction.evidence_condenser import condense

SEP = " | "   # must match consolidate_csv.py SEP


def _match_name(segment: str, names: list[str]) -> str | None:
    """Return the first name from *names* that appears verbatim in *segment*."""
    for name in names:
        if name and name in segment:
            return name
    return None


def recondense_cell(raw_evidence: str, raw_executive: str) -> str:
    """Condense each pipe-separated evidence segment, pairing it with its name."""
    if not raw_evidence:
        return raw_evidence

    segments = raw_evidence.split(SEP)
    names = [n.strip() for n in raw_executive.split(SEP)] if raw_executive else []

    condensed_segments: list[str] = []
    for seg in segments:
        seg = seg.strip()
        name = _match_name(seg, names)
        condensed_segments.append(condense(seg, name))

    return SEP.join(condensed_segments)


def recondense(input_path: Path, output_path: Path) -> None:
    with input_path.open(newline="", encoding="utf-8-sig") as fh:
        reader = csv.DictReader(fh)
        fieldnames = reader.fieldnames or []
        rows = list(reader)

    if not rows:
        sys.exit("Input CSV is empty.")

    if "evidence_text" not in fieldnames:
        sys.exit("Column 'evidence_text' not found in input CSV.")

    changed = 0
    for row in rows:
        original = row["evidence_text"]
        row["evidence_text"] = recondense_cell(
            original, row.get("executive_name", "")
        )
        if row["evidence_text"] != original:
            changed += 1

    # Keep a backup of the original before writing
    bak_path = output_path.with_suffix(output_path.suffix + ".bak")
    if input_path.resolve() == output_path.resolve():
        shutil.copy2(input_path, bak_path)
        print(f"Backup  -> {bak_path}")

    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", newline="", encoding="utf-8-sig") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)

    print(f"Rows processed : {len(rows)}")
    print(f"Rows changed   : {changed}")
    print(f"Output         -> {output_path}")


def main() -> None:
    args = sys.argv[1:]
    if not args:
        sys.exit(
            "Usage: python recondense_csv.py <input.csv> [output.csv]\n"
            "       Omit output to overwrite in place (a .bak is kept)."
        )

    input_path = Path(args[0])
    if not input_path.exists():
        sys.exit(f"File not found: {input_path}")

    output_path = Path(args[1]) if len(args) >= 2 else input_path

    recondense(input_path, output_path)


if __name__ == "__main__":
    main()
