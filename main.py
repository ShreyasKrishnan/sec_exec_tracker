from datetime import datetime, UTC

from src.storage.db import Base, engine, SessionLocal
from src.storage.models import Filing, ExecutiveEvent
from src.discovery.sec_index_client import SECSubmissionsClient
from src.download.filing_downloader import FilingDownloader
from src.parsing.item_502_extractor import extract_item_502
from src.extraction.event_detector import extract_events_auto

WATCHLIST_CIKS = [
    "320193",   # Apple
    "789019",   # Microsoft
]

def init_db():
    Base.metadata.create_all(bind=engine)

def run():
    init_db()

    sec_client = SECSubmissionsClient()
    downloader = FilingDownloader()

    with SessionLocal() as session:
        for cik in WATCHLIST_CIKS:
            print(f"\nChecking CIK: {cik}")
            filings = sec_client.get_recent_8k_filings(cik)

            if not filings:
                print("No recent 8-K filings found.")
                continue

            for filing in filings[:3]:
                exists = (
                    session.query(Filing)
                    .filter(Filing.accession_number == filing["accession_number"])
                    .first()
                )

                if exists:
                    print(f"Skipping existing filing: {filing['accession_number']}")
                    continue

                print(f"Downloading: {filing['primary_doc_url']}")
                raw_text = downloader.fetch_filing_text(filing["primary_doc_url"])
                item_502_text = extract_item_502(raw_text)

                filing_row = Filing(
                    accession_number=filing["accession_number"],
                    cik=filing["cik"],
                    company_name=filing["company_name"],
                    form_type=filing["form_type"],
                    filing_date=datetime.strptime(filing["filing_date"], "%Y-%m-%d").date(),
                    primary_doc_url=filing["primary_doc_url"],
                    raw_text=raw_text,
                    item_502_text=item_502_text,
                    created_at=datetime.now(UTC),
                )

                session.add(filing_row)
                session.commit()
                session.refresh(filing_row)

                print("=" * 100)
                print(f"Company: {filing['company_name']}")
                print(f"Accession: {filing['accession_number']}")
                print(f"Form: {filing['form_type']}")
                print(f"Filing Date: {filing['filing_date']}")
                print(f"URL: {filing['primary_doc_url']}")
                print("-" * 100)
                print((item_502_text or "No Item 5.02 found")[:3000])
                print("=" * 100)

                events = extract_events_auto(item_502_text, filing["filing_date"])

                if not events:
                    print("No structured events detected.")
                    continue

                print("\nDetected Events:")
                for event in events:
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

                    print(
                        f"- name={event['executive_name']}, "
                        f"type={event['event_type']}, "
                        f"old_title={event.get('old_title')}, "
                        f"new_title={event.get('new_title')}, "
                        f"title={event['title']}, "
                        f"date={event['event_date_raw']}, "
                        f"confidence={event['confidence_score']}"
                    )

                session.commit()

if __name__ == "__main__":
    run()
