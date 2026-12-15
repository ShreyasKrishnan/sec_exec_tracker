import csv
from datetime import datetime, date, UTC
from pathlib import Path

from config import DATABASE_URL
from src.cli import resolve_args, dated_output_path, freshen_database
from src.storage.db import Base, engine, SessionLocal
from src.storage.models import Filing, ExecutiveEvent
from src.discovery.sec_index_client import SECSubmissionsClient
from src.download.filing_downloader import FilingDownloader
from src.parsing.item_502_extractor import extract_item_502
from src.extraction.event_detector import extract_events_auto

MIN_DATE = date(2026, 6, 1)
MAX_DATE = date(2026, 6, 30)

# Executive-only event types for manager analysis
KEEP_EVENT_TYPES = {
    "EXEC_APPOINTMENT",
    "EXEC_TRANSITION",
    "EXEC_RESIGNATION",
    "EXEC_RETIREMENT",
    "EXEC_TERMINATION",
}

# Replace this with your broader CIK universe
WATCHLIST_CIKS = [
    "320193",   # Apple
    "789019",   # Microsoft
    "1652044",  # Alphabet
    "1018724",  # Amazon
    "1326801",  # Meta
    "1045810",  # Nvidia
    "1318605",  # Tesla
    "1403161",  # Visa
    "59478",    # Eli Lilly
    "200406",   # Johnson & Johnson
]

OUTPUT_FILE = Path("data/executive_changes_2026-06-01_to_2026-06-30.csv")


def init_db():
    Base.metadata.create_all(bind=engine)


def parse_date(date_str: str) -> date:
    return datetime.strptime(date_str, "%Y-%m-%d").date()


def filing_in_range(filing_date_str: str) -> bool:
    filing_dt = parse_date(filing_date_str)
    return MIN_DATE <= filing_dt <= MAX_DATE


def get_filings_for_date_range(sec_client: SECSubmissionsClient, cik: str) -> list[dict]:
    filings = sec_client.get_recent_8k_filings(cik)
    return [f for f in filings if filing_in_range(f["filing_date"])]


def save_filing_if_new(session, filing: dict, raw_text: str, item_502_text: str):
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
        filing_date=parse_date(filing["filing_date"]),
        primary_doc_url=filing["primary_doc_url"],
        raw_text=raw_text,
        item_502_text=item_502_text,
        created_at=datetime.now(UTC),
    )
    session.add(filing_row)
    session.commit()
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
    session.commit()
    return event_row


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

    print(f"Date range: {MIN_DATE} to {MAX_DATE}")
    print(f"Output file: {OUTPUT_FILE}\n")

    sec_client = SECSubmissionsClient()
    downloader = FilingDownloader()

    total_filings_seen = 0
    total_filings_processed = 0
    total_events_saved = 0

    with SessionLocal() as session:
        for cik in WATCHLIST_CIKS:
            print(f"\nChecking CIK: {cik}")
            try:
                filings = get_filings_for_date_range(sec_client, cik)
            except Exception as e:
                print(f"Failed to fetch filings for CIK {cik}: {e}")
                continue

            if not filings:
                print("No 8-K filings in date range.")
                continue

            print(f"Found {len(filings)} filing(s) in range.")
            total_filings_seen += len(filings)

            for filing in filings:
                print(f"Downloading: {filing['primary_doc_url']}")

                try:
                    raw_text = downloader.fetch_filing_text(filing["primary_doc_url"])
                    item_502_text = extract_item_502(raw_text)
                except Exception as e:
                    print(f"Failed to download/parse filing {filing['accession_number']}: {e}")
                    continue

                filing_row = save_filing_if_new(session, filing, raw_text, item_502_text)
                total_filings_processed += 1

                if not item_502_text:
                    print("No Item 5.02 found.")
                    continue

                events = extract_events_auto(item_502_text, filing["filing_date"])
                events = [e for e in events if e["event_type"] in KEEP_EVENT_TYPES]

                if not events:
                    print("No executive-only events detected.")
                    continue

                print("Detected executive events:")
                for event in events:
                    save_event_if_new(session, filing_row, filing, event)
                    total_events_saved += 1
                    print(
                        f"- {event['executive_name']} | {event['event_type']} | "
                        f"old={event.get('old_title')} | new={event.get('new_title')} | "
                        f"date={event['event_date_raw']}"
                    )

        export_events_to_csv(session)

    print("\nRun complete.")
    print(f"Filings found in range: {total_filings_seen}")
    print(f"Filings processed: {total_filings_processed}")
    print(f"Executive events saved: {total_events_saved}")


if __name__ == "__main__":
    args = resolve_args(
        description="Fetch 8-K executive changes for a watchlist of CIKs over a date range.",
        default_start=MIN_DATE,
        default_end=MAX_DATE,
    )

    if args.fresh:
        freshen_database(DATABASE_URL)

    MIN_DATE = args.start
    MAX_DATE = args.end
    OUTPUT_FILE = dated_output_path("executive_changes", MIN_DATE, MAX_DATE)

    run()
