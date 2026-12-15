"""run_full_pipeline.py — full SEC executive-change pipeline in one command.

Chains five steps automatically:
  1. Fetch 8-K filings from SEC daily indexes → raw CSV
  2. Enrich with company_id / website (Company_Index.csv + optional Snowflake)
  3. Attach corroborating press-release / news articles
  4. LinkedIn URL lookup via Parallel AI + person_id via Snowflake
  5. Consolidate — one row per unique 8-K filing

Usage (natural language style):
    python run_full_pipeline.py from 16/7/2026 to 29/7/2026
    python run_full_pipeline.py from 16/07/26 to today
    python run_full_pipeline.py from July 16 2026 to July 29 2026
    python run_full_pipeline.py from 2026-07-16 to 2026-07-29

Usage (flag style):
    python run_full_pipeline.py --start 2026-07-16 --end 2026-07-29

Optional flags (append to any of the above):
    --no-snowflake   Skip Snowflake DWH lookup (CSV index only)
    --no-articles    Skip the press-release / news-article step
    --no-llm         Disable LLM headline cleanup in find_articles
    --no-linkedin    Skip the LinkedIn enrichment step entirely
    --resume-linkedin  Resume a previously interrupted Parallel AI batch run (skips
                     already-completed batches saved in data/.parallel_ai_progress/)
    --fresh          Wipe the SQLite DB before running (start clean)
    --index PATH     Path to Company_Index.csv (default: data/Company_Index.csv)

Accepted date formats:
    DD/MM/YYYY     16/7/2026  or  16/07/2026
    DD/MM/YY       16/7/26    or  16/07/26
    YYYY-MM-DD     2026-07-16
    Month DD YYYY  July 16 2026
    today          (resolves to today's date)

Output (all written to data/):
    sec_exec_changes_<start>_to_<end>.csv
    sec_exec_changes_<start>_to_<end>_enriched.csv
    sec_exec_changes_<start>_to_<end>_enriched_with_articles.csv
    sec_exec_changes_<start>_to_<end>_enriched_with_articles_with_linkedin.csv
    sec_exec_changes_<start>_to_<end>_enriched_with_articles_with_linkedin_consolidated.csv
"""

from __future__ import annotations

import re
import sys
import time
from datetime import date, datetime
from pathlib import Path

# ---------------------------------------------------------------------------
# Bootstrap sys.path so this script works from any cwd
# ---------------------------------------------------------------------------
PROJECT_ROOT = Path(__file__).resolve().parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))


# ---------------------------------------------------------------------------
# Flexible date parser
# ---------------------------------------------------------------------------

_MONTH_MAP = {
    "jan": 1, "feb": 2, "mar": 3, "apr": 4,  "may": 5,  "jun": 6,
    "jul": 7, "aug": 8, "sep": 9, "oct": 10, "nov": 11, "dec": 12,
    "january": 1, "february": 2, "march": 3, "april": 4, "june": 6,
    "july": 7, "august": 8, "september": 9, "october": 10,
    "november": 11, "december": 12,
}

_FORMATS = [
    "%Y-%m-%d",   # 2026-07-16
    "%d/%m/%Y",   # 16/7/2026  or  16/07/2026
    "%d/%m/%y",   # 16/7/26    or  16/07/26
    "%d-%m-%Y",   # 16-7-2026
    "%d-%m-%y",   # 16-7-26
    "%B %d %Y",   # July 16 2026
    "%b %d %Y",   # Jul 16 2026
    "%d %B %Y",   # 16 July 2026
    "%d %b %Y",   # 16 Jul 2026
]


def parse_date(token: str) -> date:
    """Parse a date string in any supported format. Raises ValueError on failure."""
    token = token.strip()

    if token.lower() == "today":
        return date.today()

    # Try standard strptime formats first
    for fmt in _FORMATS:
        try:
            return datetime.strptime(token, fmt).date()
        except ValueError:
            continue

    # "July 16, 2026" — month-name with comma
    m = re.fullmatch(
        r"([A-Za-z]+)\s+(\d{1,2}),?\s+(\d{2,4})", token
    )
    if m:
        month_name, day, year = m.group(1).lower(), int(m.group(2)), int(m.group(3))
        month = _MONTH_MAP.get(month_name)
        if month:
            if year < 100:
                year += 2000
            return date(year, month, day)

    raise ValueError(f"Cannot parse date: {token!r}")


# ---------------------------------------------------------------------------
# Argument parsing — handles both natural-language and --flag styles
# ---------------------------------------------------------------------------

def parse_args():
    """
    Supports:
      python run_full_pipeline.py from 16/7/2026 to 29/7/2026 [flags]
      python run_full_pipeline.py --start 2026-07-16 --end 2026-07-29 [flags]
    """
    argv = sys.argv[1:]

    # Pull out known flags first so they don't confuse date parsing
    flags = {
        "--no-snowflake":    False,
        "--no-articles":     False,
        "--no-llm":          False,
        "--fresh":           False,
        "--no-consolidate":  False,
        "--no-linkedin":     False,
        "--resume-linkedin": False,
    }
    index_path = "data/Company_Index.csv"
    positional = []

    i = 0
    while i < len(argv):
        arg = argv[i]
        if arg in flags:
            flags[arg] = True
        elif arg == "--index" and i + 1 < len(argv):
            index_path = argv[i + 1]
            i += 1
        elif arg in ("--start", "--end") and i + 1 < len(argv):
            positional.append(argv[i])
            positional.append(argv[i + 1])
            i += 1
        else:
            positional.append(arg)
        i += 1

    start: date | None = None
    end: date | None   = None

    # --flag style: --start X --end Y
    if "--start" in positional:
        idx = positional.index("--start")
        try:
            start = parse_date(positional[idx + 1])
        except (IndexError, ValueError) as exc:
            _die(f"Bad --start value: {exc}")
    if "--end" in positional:
        idx = positional.index("--end")
        try:
            end = parse_date(positional[idx + 1])
        except (IndexError, ValueError) as exc:
            _die(f"Bad --end value: {exc}")

    # Natural-language style: from X to Y  (or just X  or  X to Y)
    if start is None:
        # strip leading "from" keyword if present
        date_tokens = [t for t in positional if not t.startswith("--")]
        if date_tokens and date_tokens[0].lower() == "from":
            date_tokens = date_tokens[1:]

        # Try to split on the word "to"
        if "to" in [t.lower() for t in date_tokens]:
            to_idx = next(i for i, t in enumerate(date_tokens) if t.lower() == "to")
            start_tokens = date_tokens[:to_idx]
            end_tokens   = date_tokens[to_idx + 1:]
        else:
            start_tokens = date_tokens
            end_tokens   = []

        if not start_tokens:
            _die(
                "No date range provided.\n\n"
                "  Example: python run_full_pipeline.py from 16/7/2026 to 29/7/2026"
            )

        # Dates can be single tokens (16/7/2026) or multi-token (July 16 2026)
        start = _try_parse_tokens(start_tokens, "start")
        if end_tokens:
            end = _try_parse_tokens(end_tokens, "end")

    if end is None:
        end = date.today()

    if start > end:
        _die(f"Start date ({start}) must not be after end date ({end}).")

    class Args:
        pass

    a = Args()
    a.start         = start
    a.end           = end
    a.no_snowflake   = flags["--no-snowflake"]
    a.no_articles    = flags["--no-articles"]
    a.no_llm         = flags["--no-llm"]
    a.fresh          = flags["--fresh"]
    a.no_consolidate = flags["--no-consolidate"]
    a.no_linkedin    = flags["--no-linkedin"]
    a.resume_linkedin = flags["--resume-linkedin"]
    a.index          = index_path
    return a


def _try_parse_tokens(tokens: list[str], label: str) -> date:
    """Try parsing 1-, 2-, or 3-token date strings (e.g. ['July', '16', '2026'])."""
    # Try joining all tokens as one string
    joined = " ".join(tokens)
    try:
        return parse_date(joined)
    except ValueError:
        pass
    # Try each token individually (e.g. single token like '16/7/2026')
    for tok in tokens:
        try:
            return parse_date(tok)
        except ValueError:
            continue
    _die(f"Cannot parse {label} date from: {' '.join(tokens)!r}")


def _die(msg: str) -> None:
    print(f"\nERROR: {msg}\n", file=sys.stderr)
    sys.exit(1)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def banner(title: str) -> None:
    line = "=" * 60
    print(f"\n{line}")
    print(f"  {title}")
    print(f"{line}\n")


def format_duration(seconds: float) -> str:
    """Format a duration in seconds as e.g. '23m 50s' or '1h 4m 12s'."""
    total = int(round(seconds))
    hours, remainder = divmod(total, 3600)
    minutes, secs = divmod(remainder, 60)
    if hours:
        return f"{hours}h {minutes}m {secs}s"
    if minutes:
        return f"{minutes}m {secs}s"
    return f"{secs}s"


# ---------------------------------------------------------------------------
# Main pipeline
# ---------------------------------------------------------------------------

def main() -> None:
    args = parse_args()

    pipeline_start = time.monotonic()
    pipeline_start_wall = datetime.now()

    banner("SEC Exec Tracker — Full Pipeline")
    print(f"  Started at  : {pipeline_start_wall:%Y-%m-%d %H:%M:%S}")
    print(f"  Date range  : {args.start}  →  {args.end}")
    print(f"  Snowflake   : {'disabled' if args.no_snowflake   else 'enabled'}")
    print(f"  Articles    : {'disabled' if args.no_articles    else 'enabled'}")
    print(f"  LLM cleanup : {'disabled' if args.no_llm         else 'enabled'}")
    print(f"  LinkedIn    : {'disabled' if args.no_linkedin    else 'Parallel AI + Snowflake'}")
    print(f"  Consolidate : {'disabled' if args.no_consolidate else 'enabled'}")
    print()

    from config import DATABASE_URL
    from src.cli import freshen_database

    # ------------------------------------------------------------------
    # Step 0: optionally wipe the DB
    # ------------------------------------------------------------------
    if args.fresh:
        freshen_database(DATABASE_URL)

    # ------------------------------------------------------------------
    # Step 1: Fetch SEC daily index filings → raw CSV
    # ------------------------------------------------------------------
    banner("Step 1 / 5 — Fetching SEC 8-K filings")
    step_start = time.monotonic()

    import run_sec_daily_index_analysis as fetcher
    from src.cli import dated_output_path

    fetcher.MIN_DATE    = args.start
    fetcher.MAX_DATE    = args.end
    fetcher.OUTPUT_FILE = dated_output_path("sec_exec_changes", args.start, args.end)

    raw_csv: Path = fetcher.OUTPUT_FILE
    fetcher.run()

    if not raw_csv.exists():
        _die(f"Expected raw CSV not found at {raw_csv}")

    print(f"\n[pipeline] ✓ Step 1 complete ({format_duration(time.monotonic() - step_start)}) → {raw_csv}")

    # ------------------------------------------------------------------
    # Step 2: Enrich with company_id / website (+ optional Snowflake)
    # ------------------------------------------------------------------
    banner(
        "Step 2 / 5 — Enriching with company index"
        + (" + Snowflake" if not args.no_snowflake else "")
    )
    step_start = time.monotonic()

    from enrich_csv import enrich

    index_path   = Path(args.index)
    enriched_csv = raw_csv.with_name(raw_csv.stem + "_enriched.csv")

    enrich(
        input_path=raw_csv,
        index_path=index_path,
        output_path=enriched_csv,
        name_col=None,    # auto-detect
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
        _die(f"Enriched CSV not found at {enriched_csv}")

    print(f"\n[pipeline] ✓ Step 2 complete ({format_duration(time.monotonic() - step_start)}) → {enriched_csv}")

    # ------------------------------------------------------------------
    # Step 3: Attach press-release / news articles
    # ------------------------------------------------------------------
    if args.no_articles:
        banner("Step 3 / 5 — Skipped (--no-articles)")
        pre_linkedin_csv = enriched_csv
    else:
        banner("Step 3 / 5 — Attaching press releases & news articles")
        step_start = time.monotonic()

        from find_articles import run as run_articles

        articles_csv = enriched_csv.with_name(enriched_csv.stem + "_with_articles.csv")
        run_articles(
            input_path=enriched_csv,
            output_path=articles_csv,
            use_llm=not args.no_llm,
        )

        if not articles_csv.exists():
            _die(f"Articles CSV not found at {articles_csv}")

        print(f"\n[pipeline] ✓ Step 3 complete ({format_duration(time.monotonic() - step_start)}) → {articles_csv}")
        pre_linkedin_csv = articles_csv

    # ------------------------------------------------------------------
    # Step 4: LinkedIn enrichment (Parallel AI → linkedin_url, Snowflake → person_id)
    # ------------------------------------------------------------------
    if args.no_linkedin:
        banner("Step 4 / 5 — Skipped (--no-linkedin)")
        pre_consolidate_csv = pre_linkedin_csv
    else:
        banner("Step 4 / 5 — LinkedIn enrichment (Parallel AI + Snowflake person_id)")
        step_start = time.monotonic()

        from enrich_linkedin_parallel_ai import run as run_parallel_ai
        from linkedin_lookup import run_person_id_lookup

        linkedin_csv = pre_linkedin_csv.with_name(
            pre_linkedin_csv.stem + "_with_linkedin.csv"
        )

        # Sub-step 4a: Parallel AI → linkedin_url + linkedin_confidence
        run_parallel_ai(
            pipeline_csv=pre_linkedin_csv,
            output_csv=linkedin_csv,
            resume=args.resume_linkedin,
        )

        if not linkedin_csv.exists():
            _die(f"LinkedIn CSV not found at {linkedin_csv}")

        # Sub-step 4b: Snowflake → person_id  (reads then overwrites linkedin_csv in place)
        run_person_id_lookup(input_path=linkedin_csv, output_path=linkedin_csv)

        print(f"\n[pipeline] ✓ Step 4 complete ({format_duration(time.monotonic() - step_start)}) → {linkedin_csv}")
        pre_consolidate_csv = linkedin_csv

    # ------------------------------------------------------------------
    # Step 5: Consolidate — one row per unique 8-K filing
    # ------------------------------------------------------------------
    if args.no_consolidate:
        banner("Step 5 / 5 — Skipped (--no-consolidate)")
        final_csv = pre_consolidate_csv
    else:
        banner("Step 5 / 5 — Consolidating to one row per filing")
        step_start = time.monotonic()

        from consolidate_csv import consolidate

        final_csv = pre_consolidate_csv.with_name(
            pre_consolidate_csv.stem + "_consolidated.csv"
        )
        consolidate(input_path=pre_consolidate_csv, output_path=final_csv)

        if not final_csv.exists():
            _die(f"Consolidated CSV not found at {final_csv}")

        print(f"\n[pipeline] ✓ Step 5 complete ({format_duration(time.monotonic() - step_start)}) → {final_csv}")

    # ------------------------------------------------------------------
    # Done
    # ------------------------------------------------------------------
    total_elapsed = time.monotonic() - pipeline_start
    pipeline_end_wall = datetime.now()

    banner("Pipeline complete!")
    print(f"  Final output : {final_csv}")
    print(f"  Started at   : {pipeline_start_wall:%Y-%m-%d %H:%M:%S}")
    print(f"  Finished at  : {pipeline_end_wall:%Y-%m-%d %H:%M:%S}")
    print(f"  Total time   : {format_duration(total_elapsed)}")
    print()


if __name__ == "__main__":
    main()
