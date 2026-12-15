"""enrich_linkedin_parallel_ai.py -- batch-enrich LinkedIn URLs via Parallel AI API.

Parallel AI's upload cap is 200 rows. This script splits the 2,039-row input file
into batches of <=200, calls the API for each batch, writes partial results to disk
as it goes (crash-safe), and merges everything into a single output file when done.

----------------------------------------------------------------
  SETUP (two things to fill in before running)
----------------------------------------------------------------
  1. Add to your .env file:
         PARALLEL_AI_API_KEY=<your key here>

  2. In the API INTEGRATION SECTION below, fill in:
         PARALLEL_AI_API_URL  -- the endpoint URL from their docs
         _call_api()          -- the actual HTTP call (3?5 lines)
----------------------------------------------------------------

Usage:
    python enrich_linkedin_parallel_ai.py
    python enrich_linkedin_parallel_ai.py --input data/parallel_ai_input.csv
    python enrich_linkedin_parallel_ai.py --resume   # skip already-completed batches
    python enrich_linkedin_parallel_ai.py --dry-run  # print what would be sent, no API calls

Output:
    data/parallel_ai_output.csv          -- merged final result (all batches combined)
    data/.parallel_ai_progress/          -- per-batch result files (used for resume)
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import re
import sys
import time
from pathlib import Path

import requests
from dotenv import load_dotenv

load_dotenv()

# -----------------------------------------------------------------------------
# CONFIG
# -----------------------------------------------------------------------------

INPUT_CSV    = Path("data/parallel_ai_input.csv")
OUTPUT_CSV   = Path("data/parallel_ai_output.csv")
PROGRESS_DIR = Path("data/.parallel_ai_progress")

BATCH_SIZE          = 200    # Parallel AI's upload limit
RETRY_ATTEMPTS      = 3      # retries per batch on transient errors
RETRY_DELAY_SECONDS = 5      # seconds to wait between retries

API_KEY = os.getenv("PARALLEL_API_KEY") or os.getenv("PARALLEL_AI_API_KEY", "")


# -----------------------------------------------------------------------------
# * API INTEGRATION SECTION -- fill this in once you have the docs *
# -----------------------------------------------------------------------------
#
# Replace the placeholder URL and the _call_api() body with the real call.
# The function receives a list of dicts (one per executive) and must return
# the same list with a "linkedin_url" key added to each dict.
#
# Common patterns:
#
#   A) POST JSON array -> JSON array back
#      resp = requests.post(PARALLEL_AI_API_URL,
#                           headers={"Authorization": f"Bearer {API_KEY}",
#                                    "Content-Type": "application/json"},
#                           json=batch_rows, timeout=120)
#      resp.raise_for_status()
#      return resp.json()   # list of enriched dicts
#
#   B) POST CSV bytes -> CSV bytes back
#      csv_bytes = _rows_to_csv_bytes(batch_rows)
#      resp = requests.post(PARALLEL_AI_API_URL,
#                           headers={"Authorization": f"Bearer {API_KEY}"},
#                           files={"file": ("batch.csv", csv_bytes, "text/csv")},
#                           timeout=120)
#      resp.raise_for_status()
#      return _csv_bytes_to_rows(resp.content)
#
#   C) Async / polling pattern (submit -> poll until ready -> download)
#      See the commented-out _call_api_async() skeleton further below.

# Output columns requested from Parallel AI.
# Format: "property_name (description used by the model)"
# The part before " (" becomes the key in the returned dict.
_OUTPUT_COLUMNS = [
    "linkedin_profile_url (The LinkedIn profile URL of the executive)",
    (
        "linkedin_confidence"
        " (Confidence level for the match."
        " Return 'high' when the name, company, and title all match clearly."
        " Return 'medium' when name and company match but other signals are uncertain."
        " Return 'low' when the match is a best guess with limited corroboration.)"
    ),
]

_PROCESSOR = "base"


def _call_api(batch_rows: list[dict], batch_index: int, tmp_dir: Path) -> list[dict]:
    """Call Parallel AI SDK for one batch. Returns enriched rows."""
    from parallel_web_tools import enrich_batch

    results = enrich_batch(
        inputs=batch_rows,
        output_columns=_OUTPUT_COLUMNS,
        api_key=API_KEY,
        processor=_PROCESSOR,
        timeout=600,
        include_basis=False,
    )

    enriched = []
    for row_in, row_out in zip(batch_rows, results):
        merged = dict(row_in)
        merged["linkedin_url"]        = _normalize_url(row_out.get("linkedin_profile_url", ""))
        merged["linkedin_confidence"] = (row_out.get("linkedin_confidence", "") or "").strip().lower()
        enriched.append(merged)

    return enriched


# Async / polling skeleton -- uncomment and adapt if Parallel AI uses a
# submit-then-poll pattern instead of a synchronous POST.
#
# def _call_api(batch_rows: list[dict]) -> list[dict]:
#     # 1. Submit the job
#     resp = requests.post(
#         PARALLEL_AI_API_URL + "/submit",
#         headers={"Authorization": f"Bearer {API_KEY}"},
#         json=batch_rows, timeout=60,
#     )
#     resp.raise_for_status()
#     job_id = resp.json()["job_id"]
#
#     # 2. Poll until complete
#     for _ in range(60):            # up to 10 minutes
#         time.sleep(10)
#         status = requests.get(
#             PARALLEL_AI_API_URL + f"/status/{job_id}",
#             headers={"Authorization": f"Bearer {API_KEY}"}, timeout=30,
#         ).json()
#         if status["status"] == "complete":
#             break
#
#     # 3. Download result
#     result = requests.get(
#         PARALLEL_AI_API_URL + f"/result/{job_id}",
#         headers={"Authorization": f"Bearer {API_KEY}"}, timeout=60,
#     )
#     result.raise_for_status()
#     return result.json()           # or parse CSV: _csv_bytes_to_rows(result.content)


# -----------------------------------------------------------------------------
# URL helpers
# -----------------------------------------------------------------------------

_LINKEDIN_SLUG_RE = re.compile(r"linkedin\.com/in/([a-zA-Z0-9\-_%]+)", re.IGNORECASE)


def _normalize_url(url: str) -> str:
    """Canonicalise any linkedin.com/in/? variant to https://www.linkedin.com/in/<slug>."""
    m = _LINKEDIN_SLUG_RE.search(url or "")
    if not m:
        return (url or "").strip()
    return f"https://www.linkedin.com/in/{m.group(1).lower().rstrip('/')}"


# -----------------------------------------------------------------------------
# CSV helpers
# -----------------------------------------------------------------------------

def _rows_to_csv_bytes(rows: list[dict]) -> bytes:
    """Serialise a list of dicts to UTF-8 CSV bytes (for multipart uploads)."""
    import io
    buf = io.StringIO()
    if not rows:
        return b""
    writer = csv.DictWriter(buf, fieldnames=list(rows[0].keys()))
    writer.writeheader()
    writer.writerows(rows)
    return buf.getvalue().encode("utf-8")


def _csv_bytes_to_rows(data: bytes) -> list[dict]:
    """Parse CSV bytes back to a list of dicts."""
    import io
    return list(csv.DictReader(io.StringIO(data.decode("utf-8-sig"))))


# -----------------------------------------------------------------------------
# Core batch logic
# -----------------------------------------------------------------------------

def _batch_path(batch_index: int) -> Path:
    return PROGRESS_DIR / f"batch_{batch_index:04d}.json"


def _load_batch_result(batch_index: int) -> list[dict] | None:
    p = _batch_path(batch_index)
    if not p.exists():
        return None
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def _save_batch_result(batch_index: int, rows: list[dict]) -> None:
    PROGRESS_DIR.mkdir(parents=True, exist_ok=True)
    _batch_path(batch_index).write_text(
        json.dumps(rows, ensure_ascii=False, indent=2), encoding="utf-8"
    )


def _call_api_with_retry(batch_rows: list[dict], batch_index: int, tmp_dir: Path) -> list[dict] | None:
    for attempt in range(1, RETRY_ATTEMPTS + 1):
        try:
            result = _call_api(batch_rows, batch_index, tmp_dir)
            return result
        except RuntimeError as exc:
            if attempt < RETRY_ATTEMPTS:
                print(f"    Error on attempt {attempt}/{RETRY_ATTEMPTS}: {exc} -- retrying in {RETRY_DELAY_SECONDS}s ?")
                time.sleep(RETRY_DELAY_SECONDS)
            else:
                print(f"    Failed after {RETRY_ATTEMPTS} attempts: {exc}")
                return None
        except Exception as exc:  # noqa: BLE001
            if attempt < RETRY_ATTEMPTS:
                print(f"    Error on attempt {attempt}/{RETRY_ATTEMPTS}: {exc} -- retrying in {RETRY_DELAY_SECONDS}s ?")
                time.sleep(RETRY_DELAY_SECONDS)
            else:
                print(f"    Failed after {RETRY_ATTEMPTS} attempts: {exc}")
                return None
    return None


# -----------------------------------------------------------------------------
# Pipeline-integration entry point
# -----------------------------------------------------------------------------

def run(
    pipeline_csv: Path,
    output_csv: Path,
    *,
    batch_size: int = BATCH_SIZE,
    resume: bool = False,
) -> int:
    """Enrich a pipeline CSV with linkedin_url + linkedin_confidence via Parallel AI.

    Reads *pipeline_csv*, finds rows with a blank ``linkedin_url``, submits
    them to Parallel AI in batches of <=*batch_size*, merges the results back
    in, and writes the enriched file to *output_csv*.

    Progress is saved per output-file under
    ``data/.parallel_ai_progress/<output_stem>/`` so ``resume=True`` skips
    already-completed batches after a crash or interruption.

    Returns the number of new LinkedIn URLs added.
    """
    if not pipeline_csv.exists():
        raise FileNotFoundError(f"Pipeline CSV not found: {pipeline_csv}")

    pdir    = PROGRESS_DIR / output_csv.stem
    tmp_dir = pdir / "tmp"
    tmp_dir.mkdir(parents=True, exist_ok=True)

    # -- Read pipeline CSV ----------------------------------------------------
    with pipeline_csv.open(newline="", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        fields: list[str] = list(reader.fieldnames or [])
        all_rows: list[dict] = list(reader)

    for col in ("linkedin_url", "linkedin_confidence"):
        if col not in fields:
            fields.append(col)
    for row in all_rows:
        row.setdefault("linkedin_url",        "")
        row.setdefault("linkedin_confidence", "")

    # -- Build Parallel AI input for rows that need enrichment ----------------
    # job_title: prefer new_title, fall back to old_title / title / job_title.
    # company_domain: populated by enrich_csv (step 3); may be blank here.
    needs: list[tuple[int, dict]] = []
    for i, row in enumerate(all_rows):
        if not row.get("linkedin_url"):
            pa_row = {
                "executive_name": row.get("executive_name", ""),
                "company_name":   (row.get("company_name", "")
                                   or row.get("sec_company_name", "")),
                "job_title":      (row.get("new_title",    "")
                                   or row.get("old_title", "")
                                   or row.get("title",     "")
                                   or row.get("job_title", "")),
                "company_domain": (row.get("company_domain", "")
                                   or row.get("website",      "")),
            }
            needs.append((i, pa_row))

    if not needs:
        print("  All rows already have linkedin_url -- nothing to enrich.")
        output_csv.parent.mkdir(parents=True, exist_ok=True)
        with output_csv.open("w", newline="", encoding="utf-8-sig") as f:
            writer = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
            writer.writeheader()
            writer.writerows(all_rows)
        return 0

    already = len(all_rows) - len(needs)
    print(f"  {len(needs)} rows to enrich"
          + (f"  ({already} already have linkedin_url)" if already else ""))

    # API key is only required when we actually have rows to enrich.
    if not API_KEY:
        raise RuntimeError(
            "PARALLEL_API_KEY is not set -- add it to your .env file.\n"
            "  (Also accepted: PARALLEL_AI_API_KEY)"
        )

    # -- Batch processing -----------------------------------------------------
    pa_rows = [r for _, r in needs]
    batches = [pa_rows[j:j + batch_size] for j in range(0, len(pa_rows), batch_size)]
    n_batches = len(batches)
    print(f"  {n_batches} batch(es) x <={batch_size} rows   (progress: {pdir})")

    completed = failed = 0
    for idx, batch in enumerate(batches):
        label       = f"Batch {idx+1:>3}/{n_batches}  ({len(batch)} rows)"
        cached_path = pdir / f"batch_{idx:04d}.json"

        if resume and cached_path.exists():
            try:
                json.loads(cached_path.read_text(encoding="utf-8"))
                print(f"  {label}  OK cached")
                continue
            except (OSError, ValueError):
                pass

        print(f"  {label}  -> calling API ?", end="", flush=True)
        result = _call_api_with_retry(batch, idx, tmp_dir)

        if result is None:
            print("  FAILED -- skipped")
            failed += 1
        else:
            cached_path.write_text(
                json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8"
            )
            completed += 1
            urls = sum(1 for r in result if r.get("linkedin_url"))
            print(f"  OK  {urls}/{len(batch)} URLs returned")

    if failed:
        print(f"\n  !!  {failed} batch(es) failed -- re-run with resume=True to retry.")

    # -- Build URL map from saved batch results -------------------------------
    li_map: dict[tuple[str, str], dict] = {}
    for idx in range(n_batches):
        cached_path = pdir / f"batch_{idx:04d}.json"
        if not cached_path.exists():
            continue
        try:
            result = json.loads(cached_path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        for r in result:
            name = (r.get("executive_name", "") or "").strip().lower()
            co   = (r.get("company_name",   "") or "").strip().lower()
            url  = _normalize_url(r.get("linkedin_url", ""))
            conf = (r.get("linkedin_confidence", "") or "").strip().lower()
            if url:
                li_map[(name, co)] = {"url": url, "confidence": conf}

    # -- Merge back into all_rows (high-confidence URLs only) -----------------
    urls_added = 0
    for orig_i, pa_row in needs:
        key   = (pa_row["executive_name"].strip().lower(),
                 pa_row["company_name"].strip().lower())
        entry = li_map.get(key)
        if entry:
            # Always record the confidence so callers can see what Parallel AI
            # returned, even when the URL is withheld due to low confidence.
            all_rows[orig_i]["linkedin_confidence"] = entry["confidence"]
            if entry["confidence"] == "high":
                all_rows[orig_i]["linkedin_url"] = entry["url"]
                urls_added += 1

    # -- Write output ---------------------------------------------------------
    output_csv.parent.mkdir(parents=True, exist_ok=True)
    with output_csv.open("w", newline="", encoding="utf-8-sig") as f:
        writer = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(all_rows)

    print(f"\n  LinkedIn URLs added (high confidence only) : {urls_added} / {len(needs)}")
    print(f"  Wrote -> {output_csv}")
    return urls_added


# -----------------------------------------------------------------------------
# Main
# -----------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(
        description="Batch-enrich LinkedIn URLs via Parallel AI API (200-row batches)."
    )
    parser.add_argument("--input",   default=str(INPUT_CSV),
                        help=f"Input CSV to enrich (default: {INPUT_CSV})")
    parser.add_argument("--output",  default=str(OUTPUT_CSV),
                        help=f"Merged output CSV (default: {OUTPUT_CSV})")
    parser.add_argument("--resume",  action="store_true",
                        help="Skip batches already saved in the progress directory")
    parser.add_argument("--dry-run", action="store_true",
                        help="Print what would be sent -- make no API calls")
    parser.add_argument("--batch-size", type=int, default=BATCH_SIZE,
                        help=f"Rows per batch (default: {BATCH_SIZE})")
    args = parser.parse_args()

    input_path  = Path(args.input)
    output_path = Path(args.output)
    batch_size  = args.batch_size

    if not input_path.exists():
        sys.exit(f"Input file not found: {input_path}")

    if not API_KEY and not args.dry_run:
        sys.exit("PARALLEL_API_KEY is not set -- add it to your .env file.")
    # Temp dir for per-batch CSV files passed to parallel-cli
    tmp_dir = PROGRESS_DIR / "tmp"
    tmp_dir.mkdir(parents=True, exist_ok=True)

    # Load input -- plain utf-8 read (input is written without BOM)
    with input_path.open(newline="", encoding="utf-8") as f:
        reader    = csv.DictReader(f)
        in_fields = list(reader.fieldnames or [])
        all_rows  = list(reader)

    total   = len(all_rows)
    batches = [all_rows[i:i + batch_size] for i in range(0, total, batch_size)]
    n_batches = len(batches)

    print(f"\nInput          : {input_path}  ({total} rows)")
    print(f"Batches        : {n_batches} x <={batch_size} rows")
    print(f"Progress dir   : {PROGRESS_DIR}")
    print(f"Output         : {output_path}")
    if args.dry_run:
        print("Mode           : DRY RUN -- no API calls will be made\n")
    elif args.resume:
        print("Mode           : RESUME -- skipping already-completed batches\n")

    # Process batches
    completed = 0
    skipped   = 0
    failed    = 0

    for i, batch in enumerate(batches):
        batch_label = f"Batch {i+1:>3}/{n_batches}  ({len(batch)} rows)"

        if args.resume and _load_batch_result(i) is not None:
            print(f"  {batch_label}  OK cached")
            skipped += 1
            continue

        if args.dry_run:
            print(f"  {batch_label}  [dry-run] would POST {len(batch)} rows")
            continue

        print(f"  {batch_label}  -> calling API ?", end="", flush=True)
        result = _call_api_with_retry(batch, i, tmp_dir)

        if result is None:
            print("  FAILED -- skipped (check errors above)")
            failed += 1
            continue

        _save_batch_result(i, result)
        completed += 1
        urls_found = sum(1 for r in result if r.get("linkedin_url"))
        print(f"  OK  {urls_found}/{len(batch)} URLs returned")

    if args.dry_run:
        print(f"\nDry run complete -- {n_batches} batches would be sent.\n")
        return

    print(f"\n{'-' * 55}")
    print(f"  Completed batches : {completed + skipped}")
    print(f"    Newly fetched   : {completed}")
    print(f"    From cache      : {skipped}")
    print(f"  Failed batches    : {failed}")

    if failed:
        print(f"\n  !!  {failed} batch(es) failed -- run with --resume to retry them.\n")

    # Merge all batch results into one output file
    out_fields = list(in_fields)
    if "linkedin_url" not in out_fields:
        out_fields.append("linkedin_url")
    if "linkedin_confidence" not in out_fields:
        out_fields.append("linkedin_confidence")

    merged: list[dict] = []
    for i in range(n_batches):
        result = _load_batch_result(i)
        if result is None:
            # batch failed -- fall back to input rows with blank linkedin columns
            fallback = [dict(r, linkedin_url="", linkedin_confidence="") for r in batches[i]]
            merged.extend(fallback)
        else:
            merged.extend(result)

    # Keep only high-confidence LinkedIn URLs; preserve linkedin_confidence so
    # callers can see what Parallel AI returned even when the URL is dropped.
    for row in merged:
        if (row.get("linkedin_confidence", "") or "").strip().lower() != "high":
            row["linkedin_url"] = ""

    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", newline="", encoding="utf-8-sig") as f:
        writer = csv.DictWriter(f, fieldnames=out_fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(merged)

    urls_found = sum(1 for r in merged if r.get("linkedin_url"))
    print(f"\n  LinkedIn URLs found (high confidence only) : {urls_found} / {len(merged)}")
    print(f"  Wrote -> {output_path}")
    print(f"\nNext step:")
    print(f"  python import_linkedin_urls.py {output_path}\n")


if __name__ == "__main__":
    main()
