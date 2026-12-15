"""run_daily.py — daily scheduler entry point for the SEC executive-change tracker.

Runs automatically at 4:00 AM IST via Windows Task Scheduler (see setup_scheduler.ps1).
Processes 8-K filings for the previous calendar day, writes a dated CSV, and emails a
summary report to the configured recipient list.

Usage (manual / ad-hoc):
    python run_daily.py               # process yesterday
    python run_daily.py --date 2026-07-18   # reprocess a specific date
    python run_daily.py --dry-run     # run pipeline but skip sending the email
"""

from __future__ import annotations

import argparse
import csv
import os
import sys
import time
import re
import threading
import requests
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, date, timedelta, UTC
from pathlib import Path

# ---------------------------------------------------------------------------
# Bootstrap: ensure the project root is on sys.path even when launched from
# a different working directory (e.g. Task Scheduler runs with SYSTEM cwd).
# ---------------------------------------------------------------------------
PROJECT_ROOT = Path(__file__).resolve().parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config import DATABASE_URL
from src.storage.db import Base, engine, SessionLocal
from src.storage.models import Filing, ExecutiveEvent
from src.download.filing_downloader import FilingDownloader
from src.parsing.item_502_extractor import extract_item_502
from src.extraction.event_detector import extract_events_auto

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

KEEP_EVENT_TYPES = {
    "EXEC_APPOINTMENT",
    "EXEC_TRANSITION",
    "EXEC_RESIGNATION",
    "EXEC_RETIREMENT",
    "EXEC_TERMINATION",
}

SEC_HEADERS = {
    "User-Agent": os.getenv("SEC_USER_AGENT", "SEC Exec Tracker your.name@example.com"),
    "Accept": "text/plain, text/html, application/json, */*",
}

DAILY_INDEX_URL_TEMPLATE = (
    "https://www.sec.gov/Archives/edgar/daily-index/"
    "{year}/QTR{quarter}/master.{yyyymmdd}.idx"
)

ACCESSION_RE = re.compile(r"(\d{10}-\d{2}-\d{6})")
ACCESSION_NO_DASH_RE = re.compile(r"^(\d{18})$")

MAX_WORKERS = 8   # concurrent SEC downloads; lower to 5 if you see 429 errors

# ---------------------------------------------------------------------------
# Helpers (self-contained so run_daily has no import deps on the range script)
# ---------------------------------------------------------------------------

def _quarter(dt: date) -> int:
    return ((dt.month - 1) // 3) + 1


def _fetch_daily_index(dt: date) -> str | None:
    quarter = _quarter(dt)
    yyyymmdd = dt.strftime("%Y%m%d")
    url = DAILY_INDEX_URL_TEMPLATE.format(year=dt.year, quarter=quarter, yyyymmdd=yyyymmdd)
    print(f"[daily] Fetching index: {url}")
    resp = requests.get(url, headers=SEC_HEADERS, timeout=60)
    if resp.status_code == 404:
        print(f"[daily] No index file found for {dt} (market holiday / weekend?)")
        return None
    resp.raise_for_status()
    return resp.text


def _parse_master_idx(idx_text: str) -> list[dict]:
    data_lines, collecting = [], False
    for line in idx_text.splitlines():
        if collecting:
            if line.strip():
                data_lines.append(line)
        elif line.startswith("-----"):
            collecting = True

    filings = []
    for line in data_lines:
        parts = line.split("|")
        if len(parts) != 5:
            continue
        cik, company_name, form_type, filing_date, file_name = parts
        if form_type not in {"8-K", "8-K/A"}:
            continue
        filings.append({
            "cik": cik.zfill(10),
            "company_name": company_name,
            "form_type": form_type,
            "filing_date": filing_date,
            "file_name": file_name,
        })
    return filings


def _accession_from_filename(file_name: str) -> str:
    match = ACCESSION_RE.search(file_name)
    if match:
        return match.group(1)
    for part in file_name.split("/"):
        part = part.split(".")[0]
        if ACCESSION_NO_DASH_RE.match(part):
            return f"{part[:10]}-{part[10:12]}-{part[12:]}"
    return file_name


def _resolve_primary_url(cik: str, accession_number: str, fallback_url: str) -> str:
    accession_no_dash = accession_number.replace("-", "")
    if not cik or len(accession_no_dash) != 18:
        return fallback_url
    index_url = (
        f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/"
        f"{accession_no_dash}/index.json"
    )
    try:
        resp = requests.get(index_url, headers=SEC_HEADERS, timeout=30)
        resp.raise_for_status()
        items = resp.json().get("directory", {}).get("item", [])
    except (requests.RequestException, ValueError):
        return fallback_url
    names = [item.get("name", "") for item in items]
    candidates = [
        n for n in names
        if n.lower().endswith((".htm", ".html"))
        and "index" not in n.lower()
        and not re.match(r"^r\d+\.htm", n.lower())
        and n.lower() != "filingsummary.xml"
    ]
    if not candidates:
        return fallback_url
    eight_k = [n for n in candidates if re.search(r"8-?k", n, re.IGNORECASE)]
    primary = (eight_k or candidates)[0]
    return (
        f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/"
        f"{accession_no_dash}/{primary}"
    )


def _filing_index_url(cik: str, accession_number: str) -> str:
    if not cik or not accession_number:
        return ""
    acc = accession_number.replace("-", "")
    if len(acc) != 18:
        return ""
    return (
        f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/{acc}/{accession_number}-index.htm"
    )


def _save_filing_if_new(session, filing: dict, raw_text: str,
                         item_502_text: str, primary_doc_url: str):
    existing = (
        session.query(Filing)
        .filter(Filing.accession_number == filing["accession_number"])
        .first()
    )
    if existing:
        return existing
    row = Filing(
        accession_number=filing["accession_number"],
        cik=filing["cik"],
        company_name=filing["company_name"],
        form_type=filing["form_type"],
        filing_date=datetime.strptime(filing["filing_date"].strip(), "%Y-%m-%d").date(),
        primary_doc_url=primary_doc_url,
        raw_text=raw_text,
        item_502_text=item_502_text,
        created_at=datetime.now(UTC),
    )
    session.add(row)
    session.commit()
    session.refresh(row)
    return row


def _save_event_if_new(session, filing_row, filing: dict, event: dict):
    existing = (
        session.query(ExecutiveEvent)
        .filter(
            ExecutiveEvent.accession_number == filing["accession_number"],
            ExecutiveEvent.executive_name == event["executive_name"],
            ExecutiveEvent.event_type == event["event_type"],
            ExecutiveEvent.old_title == event.get("old_title"),
            ExecutiveEvent.new_title == event.get("new_title"),
            ExecutiveEvent.event_date_raw == event["event_date_raw"],
        )
        .first()
    )
    if existing:
        return existing
    row = ExecutiveEvent(
        filing_id=filing_row.id,
        accession_number=filing["accession_number"],
        cik=filing["cik"],
        company_name=filing["company_name"],
        filing_date=filing_row.filing_date,
        executive_name=event["executive_name"],
        event_type=event["event_type"],
        title=event["title"],
        old_title=event.get("old_title"),
        new_title=event.get("new_title"),
        event_date_raw=event["event_date_raw"],
        evidence_text=event["evidence_text"],
        confidence_score=event["confidence_score"],
        created_at=datetime.now(UTC),
    )
    session.add(row)
    session.flush()   # assigns row.id without committing; caller batches the commit


def _save_event_if_new_flush(session, filing_row, filing: dict, event: dict):
    """Like _save_event_if_new but without commit — caller does one batch commit."""
    existing = (
        session.query(ExecutiveEvent)
        .filter(
            ExecutiveEvent.accession_number == filing["accession_number"],
            ExecutiveEvent.executive_name   == event["executive_name"],
            ExecutiveEvent.event_type       == event["event_type"],
            ExecutiveEvent.old_title        == event.get("old_title"),
            ExecutiveEvent.new_title        == event.get("new_title"),
            ExecutiveEvent.event_date_raw   == event["event_date_raw"],
        )
        .first()
    )
    if existing:
        return existing
    row = ExecutiveEvent(
        filing_id        = filing_row.id,
        accession_number = filing["accession_number"],
        cik              = filing["cik"],
        company_name     = filing["company_name"],
        filing_date      = filing_row.filing_date,
        executive_name   = event["executive_name"],
        event_type       = event["event_type"],
        title            = event["title"],
        old_title        = event.get("old_title"),
        new_title        = event.get("new_title"),
        event_date_raw   = event["event_date_raw"],
        evidence_text    = event["evidence_text"],
        confidence_score = event["confidence_score"],
        created_at       = datetime.now(UTC),
    )
    session.add(row)


# ---------------------------------------------------------------------------
# Concurrent filing worker
# ---------------------------------------------------------------------------

def _process_one_daily(downloader: FilingDownloader, filing: dict, sem: threading.Semaphore) -> dict:
    """Download and parse one filing for the daily runner. Never raises."""
    sub_url = f"https://www.sec.gov/Archives/{filing['file_name']}"
    filing["accession_number"] = _accession_from_filename(filing["file_name"])

    with sem:
        try:
            raw_text = downloader.fetch_filing_text(sub_url)
        except Exception as exc:
            return {"skip": True, "company": filing["company_name"], "reason": str(exc)}

    item_502_text = extract_item_502(raw_text)

    doc_url = sub_url
    events: list[dict] = []
    if item_502_text:
        events = extract_events_auto(item_502_text, filing["filing_date"])
        events = [e for e in events if e["event_type"] in KEEP_EVENT_TYPES]
        if events:
            with sem:
                doc_url = _resolve_primary_url(
                    filing["cik"], filing["accession_number"], sub_url
                )

    return {
        "skip": False,
        "filing": filing,
        "raw_text": raw_text,
        "item_502_text": item_502_text,
        "doc_url": doc_url,
        "events": events,
    }


# ---------------------------------------------------------------------------
# Core pipeline — processes a single date
# ---------------------------------------------------------------------------

def run_for_date(target_date: date) -> tuple[Path | None, dict]:
    """Process all 8-K filings for *target_date*.

    Returns (csv_path, stats_dict).  csv_path is None when no events were found.
    """
    Base.metadata.create_all(bind=engine)
    downloader = FilingDownloader()

    stats = {
        "date": target_date.isoformat(),
        "filings_found": 0,
        "filings_processed": 0,
        "events_extracted": 0,
        "events_by_type": {},
        "no_index": False,
    }

    try:
        idx_text = _fetch_daily_index(target_date)
    except Exception as exc:
        print(f"[daily] ERROR fetching index for {target_date}: {exc}")
        stats["no_index"] = True
        return None, stats

    if not idx_text:
        stats["no_index"] = True
        return None, stats

    filings = _parse_master_idx(idx_text)
    print(f"[daily] {target_date}: {len(filings)} 8-K / 8-K/A filings in index")
    stats["filings_found"] = len(filings)

    events_for_day: list[dict] = []

    # ── parallel download + parse ────────────────────────────────────────
    sem = threading.Semaphore(MAX_WORKERS)
    day_results: list[dict] = []

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures = {
            pool.submit(_process_one_daily, downloader, f, sem): f
            for f in filings
        }
        for future in as_completed(futures):
            result = future.result()
            if result.get("skip"):
                print(f"[daily] SKIP {result['company'][:40]}: {result['reason']}")
                continue
            day_results.append(result)

    # ── batch DB write + single commit ───────────────────────────────────
    with SessionLocal() as session:
        for result in day_results:
            filing_row = _save_filing_if_new(
                session, result["filing"], result["raw_text"],
                result["item_502_text"], result["doc_url"]
            )
            stats["filings_processed"] += 1

            for event in result["events"]:
                _save_event_if_new_flush(session, filing_row, result["filing"], event)
                stats["events_extracted"] += 1
                stats["events_by_type"][event["event_type"]] = (
                    stats["events_by_type"].get(event["event_type"], 0) + 1
                )
                events_for_day.append({
                    "company_name":     result["filing"]["company_name"],
                    "cik":              result["filing"]["cik"],
                    "filing_date":      target_date.isoformat(),
                    "accession_number": result["filing"]["accession_number"],
                    "executive_name":   event["executive_name"],
                    "event_type":       event["event_type"],
                    "title":            event["title"],
                    "old_title":        event.get("old_title", ""),
                    "new_title":        event.get("new_title", ""),
                    "event_date_raw":   event["event_date_raw"],
                    "confidence_score": event["confidence_score"],
                    "evidence_text":    event["evidence_text"],
                    "filing_url":       result["doc_url"],
                    "filing_index_url": _filing_index_url(
                        result["filing"]["cik"], result["filing"]["accession_number"]
                    ),
                })
                print(
                    f"  -> {event['executive_name']} | {event['event_type']} | "
                    f"old={event.get('old_title')} | new={event.get('new_title')}"
                )

        session.commit()

    if not events_for_day:
        print(f"[daily] No executive events found for {target_date}.")
        return None, stats

    # Write daily CSV — folder is data/daily/ by default, or DAILY_OUTPUT_DIR from .env
    _raw_out_dir = os.getenv("DAILY_OUTPUT_DIR", "").strip()
    out_dir = Path(_raw_out_dir) if _raw_out_dir else PROJECT_ROOT / "data" / "daily"
    out_dir.mkdir(parents=True, exist_ok=True)
    csv_path = out_dir / f"sec_exec_changes_{target_date.isoformat()}.csv"

    fieldnames = [
        "company_name", "cik", "filing_date", "accession_number",
        "executive_name", "event_type", "title", "old_title", "new_title",
        "event_date_raw", "confidence_score", "evidence_text",
        "filing_url", "filing_index_url",
    ]
    with csv_path.open("w", newline="", encoding="utf-8-sig") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(events_for_day)

    print(f"[daily] Wrote {len(events_for_day)} events -> {csv_path}")
    return csv_path, stats


# ---------------------------------------------------------------------------
# CLI entry point
# ---------------------------------------------------------------------------

def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Daily SEC executive-change pipeline + email notification."
    )
    parser.add_argument(
        "--date",
        metavar="YYYY-MM-DD",
        help="Target filing date (default: yesterday in IST)",
    )
    return parser.parse_args()


def main() -> None:
    args = _parse_args()

    if args.date:
        try:
            target_date = datetime.strptime(args.date, "%Y-%m-%d").date()
        except ValueError:
            sys.exit(f"Invalid --date value: {args.date!r}; expected YYYY-MM-DD")
    else:
        # 4 AM IST = 22:30 UTC the previous day.
        # datetime.now(UTC) at 4 AM IST is 22:30 UTC, so "yesterday" in UTC
        # maps to the correct local IST filing date.
        target_date = datetime.now(UTC).date() - timedelta(days=1)

    print(f"\n{'=' * 60}")
    print(f"  SEC Exec Tracker — Daily Run")
    print(f"  Filing date : {target_date}")
    print(f"  Launched at : {datetime.now(UTC).isoformat()} UTC")
    print(f"{'=' * 60}\n")

    csv_path, stats = run_for_date(target_date)

    print(f"\n[daily] Summary: {stats}")

    if csv_path:
        print(f"\n{'=' * 60}")
        print(f"  Output saved to: {csv_path}")
        print(f"{'=' * 60}\n")


if __name__ == "__main__":
    main()
