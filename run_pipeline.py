"""run_pipeline.py — full SEC executive-change pipeline in one command.

Chains five steps:
  1. EDGAR fetch      — pull 8-K filings from SEC daily indexes → raw CSV
  2. LinkedIn         — Parallel AI enrichment → linkedin_url + linkedin_confidence
  3. Company/Person   — company_id & person_id lookup (Company_Index.csv + Snowflake)
  4. Articles         — attach corroborating press-release / news articles
  5. Consolidation    — one row per 8-K filing (merge multi-exec rows)

Usage:
    python run_pipeline.py --start 2026-08-01 --end 2026-08-18
    python run_pipeline.py --start 2026-08-01 --end 2026-08-18 --no-snowflake
    python run_pipeline.py --start 2026-08-01 --end 2026-08-18 --no-linkedin
    python run_pipeline.py --start 2026-08-01 --end 2026-08-18 --resume-linkedin
    python run_pipeline.py --start 2026-08-01 --end 2026-08-18 --no-articles
    python run_pipeline.py --start 2026-08-01 --end 2026-08-18 --no-consolidate
    python run_pipeline.py --start 2026-08-01 --end 2026-08-18 --fresh

Flags:
    --start             Start date inclusive (YYYY-MM-DD). Required.
    --end               End date inclusive (YYYY-MM-DD). Default: today.
    --fresh             Wipe the SQLite DB before running (start clean).
    --no-linkedin       Skip the Parallel AI LinkedIn enrichment step (step 2).
    --resume-linkedin   Resume a partially-completed LinkedIn enrichment (step 2).
    --no-snowflake      Skip Snowflake DWH lookup in step 3; use CSV index only.
    --no-articles       Skip the press-release / news-article step (step 4).
    --no-consolidate    Skip the final consolidation step (step 5).
    --no-llm            Disable LLM headline cleanup inside find_articles.
    --index             Path to Company_Index.csv (default: data/Company_Index.csv).

Intermediate outputs (written to the same directory as the raw CSV):
    step 1  sec_exec_changes_<start>_to_<end>.csv
    step 2  sec_exec_changes_<start>_to_<end>_with_linkedin.csv
    step 3  sec_exec_changes_<start>_to_<end>_with_linkedin_enriched.csv
    step 4  sec_exec_changes_<start>_to_<end>_with_linkedin_enriched_with_articles.csv
    step 5  sec_exec_changes_<start>_to_<end>_FINAL_consolidated.csv
"""

from __future__ import annotations

import argparse
import sys
from datetime import date, datetime
from pathlib import Path

# ---------------------------------------------------------------------------
# Bootstrap sys.path so this script works from any cwd
# ---------------------------------------------------------------------------
PROJECT_ROOT = Path(__file__).resolve().parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config import DATABASE_URL
from src.cli import freshen_database


def parse_args() -> argparse.Namespace:
    today = date.today()
    parser = argparse.ArgumentParser(
        description=(
            "Full SEC executive-change pipeline: "
            "fetch → linkedin → enrich → articles → consolidate."
        )
    )
    parser.add_argument("--start", required=True, metavar="YYYY-MM-DD",
                        help="Start date, inclusive.")
    parser.add_argument("--end", default=today.isoformat(), metavar="YYYY-MM-DD",
                        help=f"End date, inclusive (default: today = {today}).")
    parser.add_argument("--fresh", action="store_true",
                        help="Rename the existing SQLite DB aside before running.")
    parser.add_argument("--no-linkedin", action="store_true",
                        help="Skip Parallel AI LinkedIn enrichment (step 2).")
    parser.add_argument("--resume-linkedin", action="store_true",
                        help="Resume a partial LinkedIn enrichment run (step 2).")
    parser.add_argument("--no-snowflake", action="store_true",
                        help="Skip Snowflake DWH lookup in step 3; CSV index only.")
    parser.add_argument("--no-articles", action="store_true",
                        help="Skip press-release / news-article enrichment (step 4).")
    parser.add_argument("--no-consolidate", action="store_true",
                        help="Skip final consolidation (step 5).")
    parser.add_argument("--no-llm", action="store_true",
                        help="Disable LLM headline cleanup inside find_articles.")
    parser.add_argument("--index", default="data/Company_Index.csv", metavar="PATH",
                        help="Path to Company_Index.csv (default: data/Company_Index.csv).")
    args = parser.parse_args()

    try:
        args.start = datetime.strptime(args.start, "%Y-%m-%d").date()
        args.end   = datetime.strptime(args.end,   "%Y-%m-%d").date()
    except ValueError as exc:
        parser.error(str(exc))

    if args.start > args.end:
        parser.error(f"--start ({args.start}) must not be after --end ({args.end})")

    return args


def banner(step: str, title: str) -> None:
    line = "=" * 62
    print(f"\n{line}")
    print(f"  {step}  —  {title}")
    print(f"{line}\n")


def main() -> None:
    args = parse_args()

    N = 5   # total steps
    print("\n" + "=" * 62)
    print("  SEC Exec Tracker  —  Full Pipeline")
    print("=" * 62)
    print(f"  Date range  : {args.start}  →  {args.end}")
    print(f"  LinkedIn    : {'SKIP (--no-linkedin)'     if args.no_linkedin   else 'Parallel AI'}")
    print(f"  Snowflake   : {'disabled'                 if args.no_snowflake  else 'enabled'}")
    print(f"  Articles    : {'SKIP (--no-articles)'     if args.no_articles   else 'enabled'}")
    print(f"  Consolidate : {'SKIP (--no-consolidate)'  if args.no_consolidate else 'enabled'}")
    print(f"  LLM cleanup : {'disabled'                 if args.no_llm        else 'enabled'}")
    print()

    # ── Step 0: optionally wipe the DB ────────────────────────────────────────
    if args.fresh:
        freshen_database(DATABASE_URL)

    # ══════════════════════════════════════════════════════════════════════════
    # Step 1 — EDGAR fetch
    # ══════════════════════════════════════════════════════════════════════════
    banner(f"Step 1 / {N}", "EDGAR fetch — pulling SEC 8-K filings")

    import run_sec_daily_index_analysis as fetcher

    fetcher.MIN_DATE    = args.start
    fetcher.MAX_DATE    = args.end
    fetcher.OUTPUT_FILE = fetcher.dated_output_path(
        "sec_exec_changes", args.start, args.end
    )
    raw_csv: Path = fetcher.OUTPUT_FILE
    fetcher.run()

    if not raw_csv.exists():
        sys.exit(f"\n[pipeline] ERROR: raw CSV not found at {raw_csv}")

    # Guard: if the fetch returned 0 executive events there is nothing to enrich.
    with raw_csv.open(newline="", encoding="utf-8-sig") as _f:
        _row_count = sum(1 for _ in _f) - 1          # subtract header line
    if _row_count <= 0:
        sys.exit(
            "\n[pipeline] Step 1 produced 0 executive events.\n"
            "  Possible reasons:\n"
            "    • The date range is in the future (SEC hasn't published those indexes yet).\n"
            "    • No 8-K filings with executive changes were filed in that period.\n"
            "  Pipeline stopped — nothing to enrich."
        )

    print(f"\n[pipeline] Step 1 complete → {raw_csv}  ({_row_count} executive events)")

    # ══════════════════════════════════════════════════════════════════════════
    # Step 2 — Parallel AI LinkedIn enrichment
    # ══════════════════════════════════════════════════════════════════════════
    linkedin_csv = raw_csv.with_name(raw_csv.stem + "_with_linkedin.csv")

    if args.no_linkedin:
        banner(f"Step 2 / {N}", "LinkedIn enrichment — SKIPPED (--no-linkedin)")
        # Downstream steps receive the raw CSV as-is; linkedin columns will be blank.
        linkedin_csv = raw_csv
    else:
        banner(f"Step 2 / {N}", "LinkedIn enrichment via Parallel AI")

        from enrich_linkedin_parallel_ai import run as run_linkedin

        n_urls = run_linkedin(
            pipeline_csv=raw_csv,
            output_csv=linkedin_csv,
            resume=args.resume_linkedin,
        )

        if not linkedin_csv.exists():
            sys.exit(f"\n[pipeline] ERROR: LinkedIn CSV not found at {linkedin_csv}")

        print(f"\n[pipeline] Step 2 complete → {linkedin_csv}  ({n_urls} URLs added)")

    # ══════════════════════════════════════════════════════════════════════════
    # Step 3 — Company ID & Person ID lookup
    # ══════════════════════════════════════════════════════════════════════════
    banner(
        f"Step 3 / {N}",
        "Company ID & Person ID lookup"
        + (" + Snowflake" if not args.no_snowflake else " (CSV index only)"),
    )

    from enrich_csv import enrich

    enriched_csv = linkedin_csv.with_name(linkedin_csv.stem + "_enriched.csv")
    enrich(
        input_path=linkedin_csv,
        index_path=Path(args.index),
        output_path=enriched_csv,
        name_col=None,
        id_col=None,
        website_col=None,
        cik_col=None,
        ticker_col=None,
        use_edgar=True,
        use_tenk=False,
        use_llm=True,
        use_snowflake=not args.no_snowflake,
    )

    if not enriched_csv.exists():
        sys.exit(f"\n[pipeline] ERROR: enriched CSV not found at {enriched_csv}")

    print(f"\n[pipeline] Step 3a complete (company_id) -> {enriched_csv}")

    # Step 3b -- Person ID from Snowflake via linkedin_url
    if not args.no_snowflake:
        from linkedin_lookup import run_person_id_lookup

        n_persons = run_person_id_lookup(
            input_path=enriched_csv,
            output_path=enriched_csv,   # overwrite in-place
        )
        print(f"\n[pipeline] Step 3b complete (person_id) -> {n_persons} resolved")
    else:
        print("\n[pipeline] Step 3b skipped (--no-snowflake)")

    print(f"\n[pipeline] Step 3 complete -> {enriched_csv}")

    # ══════════════════════════════════════════════════════════════════════════
    # Step 4 — Article finding
    # ══════════════════════════════════════════════════════════════════════════
    if args.no_articles:
        banner(f"Step 4 / {N}", "Article finding — SKIPPED (--no-articles)")
        articles_csv = enriched_csv
    else:
        banner(f"Step 4 / {N}", "Article finding — attaching press releases & news")

        from find_articles import run as run_articles

        articles_csv = enriched_csv.with_name(enriched_csv.stem + "_with_articles.csv")
        run_articles(
            input_path=enriched_csv,
            output_path=articles_csv,
            use_llm=not args.no_llm,
        )

        if not articles_csv.exists():
            sys.exit(f"\n[pipeline] ERROR: articles CSV not found at {articles_csv}")

        print(f"\n[pipeline] Step 4 complete → {articles_csv}")

    # ══════════════════════════════════════════════════════════════════════════
    # Step 5 — Consolidation
    # ══════════════════════════════════════════════════════════════════════════
    if args.no_consolidate:
        banner(f"Step 5 / {N}", "Consolidation — SKIPPED (--no-consolidate)")
        final_csv = articles_csv
    else:
        banner(f"Step 5 / {N}", "Consolidation — one row per 8-K filing")

        from consolidate_csv import consolidate

        final_csv = raw_csv.with_name(
            f"sec_exec_changes_{args.start}_to_{args.end}_FINAL_consolidated.csv"
        )
        consolidate(input_path=articles_csv, output_path=final_csv)

        if not final_csv.exists():
            sys.exit(f"\n[pipeline] ERROR: consolidated CSV not found at {final_csv}")

        print(f"\n[pipeline] Step 5 complete → {final_csv}")

    # ── Done ──────────────────────────────────────────────────────────────────
    print("\n" + "=" * 62)
    print("  Pipeline complete!")
    print("=" * 62)
    print(f"  Final output : {final_csv}")
    print()


if __name__ == "__main__":
    main()
