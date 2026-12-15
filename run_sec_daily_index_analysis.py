import csv
import os
import re
import time
import threading
import requests
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, date, timedelta, UTC
from pathlib import Path

from config import DATABASE_URL
from src.cli import resolve_args, dated_output_path, freshen_database
from src.storage.db import Base, engine, SessionLocal
from src.storage.models import Filing, ExecutiveEvent
from src.download.filing_downloader import FilingDownloader
from src.parsing.item_502_extractor import extract_item_502
from src.extraction.event_detector import extract_events_auto

MIN_DATE = date(2026, 6, 15)
MAX_DATE = date(2026, 6, 30)

# Keep executive-only events for this analysis
KEEP_EVENT_TYPES = {
    "EXEC_APPOINTMENT",
    "EXEC_TRANSITION",
    "EXEC_RESIGNATION",
    "EXEC_RETIREMENT",
    "EXEC_TERMINATION",
}

OUTPUT_FILE = Path("data/sec_exec_changes_2026-06-15_to_2026-06-30.csv")

SEC_HEADERS = {
    "User-Agent": os.getenv("SEC_USER_AGENT", "SEC Exec Tracker your.name@example.com"),
    "Accept": "text/plain, text/html, application/json, */*",
}

DAILY_INDEX_URL_TEMPLATE = (
    "https://www.sec.gov/Archives/edgar/daily-index/"
    "{year}/QTR{quarter}/master.{yyyymmdd}.idx"
)


def init_db():
    Base.metadata.create_all(bind=engine)
def parse_filing_date(date_str: str) -> date:
    date_str = date_str.strip()

    if "-" in date_str:
        return datetime.strptime(date_str, "%Y-%m-%d").date()

    return datetime.strptime(date_str, "%Y%m%d").date()

def daterange(start_date: date, end_date: date):
    current = start_date
    while current <= end_date:
        yield current
        current += timedelta(days=1)


def get_quarter(dt: date) -> int:
    return ((dt.month - 1) // 3) + 1


def fetch_daily_index(dt: date) -> str | None:
    quarter = get_quarter(dt)
    yyyymmdd = dt.strftime("%Y%m%d")
    url = DAILY_INDEX_URL_TEMPLATE.format(
        year=dt.year,
        quarter=quarter,
        yyyymmdd=yyyymmdd,
    )

    print(f"Fetching daily index: {url}")

    response = requests.get(url, headers=SEC_HEADERS, timeout=60)

    if response.status_code == 404:
        print(f"No index file found for {dt}")
        return None

    if response.status_code == 403:
        # SEC returns 403 for dates that haven't been published yet (future dates
        # or days for which the index hasn't been generated).  Treat as "not available".
        print(f"Index not yet available for {dt} (403 — date may be in the future)")
        return None

    response.raise_for_status()
    return response.text


def parse_master_idx(idx_text: str) -> list[dict]:
    lines = idx_text.splitlines()

    data_lines = []
    start_collecting = False

    for line in lines:
        if start_collecting:
            if line.strip():
                data_lines.append(line)
        elif line.startswith("-----"):
            start_collecting = True

    filings = []
    for line in data_lines:
        parts = line.split("|")
        if len(parts) != 5:
            continue

        cik, company_name, form_type, filing_date, file_name = parts

        if form_type not in {"8-K", "8-K/A"}:
            continue

        filings.append(
            {
                "cik": cik.zfill(10),
                "company_name": company_name,
                "form_type": form_type,
                "filing_date": filing_date,
                "file_name": file_name,
            }
        )

    return filings


def build_filing_document_url(file_name: str) -> str:
    # Example file_name:
    # edgar/data/789019/000119312526258667/d26760d8k.htm
    return f"https://www.sec.gov/Archives/{file_name}"


def resolve_primary_8k_url(cik: str, accession_number: str, submission_txt_url: str) -> str:
    """Return the URL of the human-readable primary 8-K document.

    The daily-index master file only points at the full submission .txt (a raw
    dump of every document). This looks up the filing's index.json and picks the
    primary 8-K .htm so the exported link opens the rendered filing directly.
    Falls back to the submission .txt URL on any failure.
    """
    accession_no_dash = accession_number.replace("-", "")
    if not cik or len(accession_no_dash) != 18:
        return submission_txt_url

    index_url = (
        f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/"
        f"{accession_no_dash}/index.json"
    )

    try:
        response = requests.get(index_url, headers=SEC_HEADERS, timeout=30)
        response.raise_for_status()
        items = response.json().get("directory", {}).get("item", [])
    except (requests.RequestException, ValueError):
        return submission_txt_url

    names = [item.get("name", "") for item in items]

    # Candidate documents: HTML files that aren't the index pages, XBRL viewer
    # reports (R1.htm, R2.htm...), or filing summaries.
    candidates = [
        n for n in names
        if n.lower().endswith((".htm", ".html"))
        and "index" not in n.lower()
        and not re.match(r"^r\d+\.htm", n.lower())
        and n.lower() != "filingsummary.xml"
    ]
    if not candidates:
        return submission_txt_url

    # Prefer the file whose name marks it as the 8-K itself; exhibits ("ex")
    # sort behind it.
    eight_k = [n for n in candidates if re.search(r"8-?k", n, re.IGNORECASE)]
    primary = (eight_k or candidates)[0]

    return (
        f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/"
        f"{accession_no_dash}/{primary}"
    )


ACCESSION_RE = re.compile(r"(\d{10}-\d{2}-\d{6})")
ACCESSION_NO_DASH_RE = re.compile(r"^(\d{18})$")

MAX_WORKERS = 8   # concurrent SEC downloads; lower to 5 if you see 429 errors


def accession_from_filename(file_name: str) -> str:
    """Extract the dashed accession number from a daily-index file path.

    The daily master.idx points at the full submission text file, e.g.
        edgar/data/1214816/0001214816-26-000189.txt
    whose last segment is the already-dashed accession plus ".txt". Some paths
    instead carry an 18-digit undashed accession folder, e.g.
        edgar/data/789019/000119312526258667/d26760d8k.htm
    Handle both, always returning the canonical NNNNNNNNNN-NN-NNNNNN form.
    """
    # First choice: a dashed accession already present anywhere in the path.
    match = ACCESSION_RE.search(file_name)
    if match:
        return match.group(1)

    # Fallback: an 18-digit undashed accession segment.
    for part in file_name.split("/"):
        part = part.split(".")[0]
        if ACCESSION_NO_DASH_RE.match(part):
            return f"{part[:10]}-{part[10:12]}-{part[12:]}"

    return file_name


def _process_one(downloader: FilingDownloader, filing: dict, sem: threading.Semaphore) -> dict:
    """Download and parse one filing. Returns a result dict; never raises."""
    sub_url = build_filing_document_url(filing["file_name"])
    filing["accession_number"] = accession_from_filename(filing["file_name"])

    with sem:
        try:
            raw_text = downloader.fetch_filing_text(sub_url)
        except Exception as exc:
            return {"skip": True, "company": filing["company_name"], "reason": str(exc)}

    item_502_text = extract_item_502(raw_text)

    # Only resolve the human-readable URL when there are exec events —
    # skips ~80% of the extra index.json round-trips.
    doc_url = sub_url
    events: list[dict] = []
    if item_502_text:
        events = extract_events_auto(item_502_text, filing["filing_date"])
        events = [e for e in events if e["event_type"] in KEEP_EVENT_TYPES]
        if events:
            with sem:
                doc_url = resolve_primary_8k_url(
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


def save_filing_if_new(session, filing: dict, raw_text: str, item_502_text: str, primary_doc_url: str):
    existing = (
        session.query(Filing)
        .filter(Filing.accession_number == filing["accession_number"])
        .first()
    )
    if existing:
        return existing

    filing_row = Filing(
        accession_number=filing["accession_number"],
        cik=filing["cik"],
        company_name=filing["company_name"],
        form_type=filing["form_type"],
        filing_date=parse_filing_date(filing["filing_date"]),
        primary_doc_url=primary_doc_url,
        raw_text=raw_text,
        item_502_text=item_502_text,
        created_at=datetime.now(UTC),
    )
    session.add(filing_row)
    session.flush()   # assigns filing_row.id without committing; caller batches the commit
    session.refresh(filing_row)
    return filing_row


def save_event_if_new(session, filing_row, filing: dict, event: dict):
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

    event_row = ExecutiveEvent(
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
    session.add(event_row)
    # No commit here — caller does a single batch commit per day.


def filing_index_url(cik: str, accession_number: str) -> str:
    """Human-friendly EDGAR filing-index landing page for a filing."""
    if not cik or not accession_number:
        return ""
    accession_no_dash = accession_number.replace("-", "")
    if len(accession_no_dash) != 18:
        return ""
    return (
        f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/"
        f"{accession_no_dash}/{accession_number}-index.htm"
    )


def export_events_to_csv(session):
    events = (
        session.query(ExecutiveEvent, Filing.primary_doc_url)
        .join(Filing, ExecutiveEvent.filing_id == Filing.id)
        .filter(
            ExecutiveEvent.filing_date >= MIN_DATE,
            ExecutiveEvent.filing_date <= MAX_DATE,
        )
        .order_by(ExecutiveEvent.filing_date, ExecutiveEvent.company_name)
        .all()
    )

    OUTPUT_FILE.parent.mkdir(parents=True, exist_ok=True)

    with open(OUTPUT_FILE, "w", newline="", encoding="utf-8-sig") as f:
        writer = csv.writer(f)
        writer.writerow([
            "company_name",
            "cik",
            "filing_date",
            "accession_number",
            "executive_name",
            "event_type",
            "title",
            "old_title",
            "new_title",
            "event_date_raw",
            "confidence_score",
            "evidence_text",
            "filing_url",
            "filing_index_url",
        ])

        for e, primary_doc_url in events:
            writer.writerow([
                e.company_name,
                e.cik,
                e.filing_date,
                e.accession_number,
                e.executive_name,
                e.event_type,
                e.title,
                e.old_title,
                e.new_title,
                e.event_date_raw,
                e.confidence_score,
                e.evidence_text,
                primary_doc_url,
                filing_index_url(e.cik, e.accession_number),
            ])

    print(f"\nExported {len(events)} executive events to: {OUTPUT_FILE}")


def run():
    init_db()
    downloader = FilingDownloader()

    print(f"Date range: {MIN_DATE} to {MAX_DATE}")
    print(f"Output file: {OUTPUT_FILE}\n")

    total_8k_filings = 0
    total_processed = 0
    total_events = 0

    for dt in daterange(MIN_DATE, MAX_DATE):
        try:
            idx_text = fetch_daily_index(dt)
        except Exception as e:
            print(f"Failed to fetch index for {dt}: {e}")
            continue

        if not idx_text:
            continue

        filings = parse_master_idx(idx_text)
        print(f"{dt}: found {len(filings)} 8-K / 8-K/A filings")
        total_8k_filings += len(filings)

        # ── parallel download + parse ────────────────────────────────
        sem = threading.Semaphore(MAX_WORKERS)
        day_results: list[dict] = []

        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
            futures = {
                pool.submit(_process_one, downloader, f, sem): f
                for f in filings
            }
            for future in as_completed(futures):
                result = future.result()
                if result.get("skip"):
                    print(f"  SKIP {result['company'][:40]}: {result['reason']}")
                    continue
                day_results.append(result)

        # ── batch DB write + single commit per day ───────────────────
        with SessionLocal() as session:
            for result in day_results:
                filing_row = save_filing_if_new(
                    session=session,
                    filing=result["filing"],
                    raw_text=result["raw_text"],
                    item_502_text=result["item_502_text"],
                    primary_doc_url=result["doc_url"],
                )
                total_processed += 1

                for event in result["events"]:
                    save_event_if_new(session, filing_row, result["filing"], event)
                    total_events += 1
                    print(
                        f"  -> {event['executive_name']} | {event['event_type']} | "
                        f"old={event.get('old_title')} | new={event.get('new_title')} | "
                        f"date={event['event_date_raw']}"
                    )

            session.commit()

    with SessionLocal() as session:
        export_events_to_csv(session)

    print("\nRun complete.")
    print(f"Total 8-K filings found: {total_8k_filings}")
    print(f"Total filings processed: {total_processed}")
    print(f"Total executive events extracted: {total_events}")


if __name__ == "__main__":
    args = resolve_args(
        description="Sweep SEC daily indexes for 8-K executive changes over a date range.",
        default_start=MIN_DATE,
        default_end=MAX_DATE,
    )

    if args.fresh:
        freshen_database(DATABASE_URL)

    MIN_DATE = args.start
    MAX_DATE = args.end
    OUTPUT_FILE = dated_output_path("sec_exec_changes", MIN_DATE, MAX_DATE)

    run()
