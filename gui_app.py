"""gui_app.py — SEC Executive Change Tracker desktop application.

A self-contained Tkinter GUI that wraps the existing pipeline.
Teammates double-click SecExecTracker.exe — no Python, no terminal needed.

Features:
  - Date range picker (start / end) with calendar popups
  - Custom output filename (auto-appends .csv)
  - Folder chooser (defaults to Desktop)
  - Live log output in scrollable text box
  - Cancel mid-run
  - "Open in Excel" button after a successful run
"""

from __future__ import annotations

import csv
import os
import re
import sys
import threading
import time
import tkinter as tk
import requests
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, date, timedelta, UTC
from pathlib import Path
from tkinter import filedialog, messagebox, scrolledtext, ttk

from tkcalendar import DateEntry

# ---------------------------------------------------------------------------
# Path bootstrap — works both running from source and as a PyInstaller .exe
# ---------------------------------------------------------------------------

if getattr(sys, "frozen", False):
    # Running inside PyInstaller bundle
    PROJECT_ROOT = Path(sys.executable).parent
    # Add the bundled src/ to path
    sys.path.insert(0, str(PROJECT_ROOT))
else:
    PROJECT_ROOT = Path(__file__).resolve().parent
    sys.path.insert(0, str(PROJECT_ROOT))

# Load .env before importing config-dependent modules
from dotenv import load_dotenv
load_dotenv(PROJECT_ROOT / ".env")

# Fix SQLite path: always use an absolute path next to the .exe / project root.
# The default DATABASE_URL is sqlite:///data/... (relative), which breaks when
# the exe's working directory is not the project root (common with PyInstaller).
_db_dir = PROJECT_ROOT / "data"
_db_dir.mkdir(parents=True, exist_ok=True)
os.environ["DATABASE_URL"] = f"sqlite:///{_db_dir / 'sec_exec_tracker.db'}"

from src.storage.db import Base, engine, SessionLocal
from src.storage.models import Filing, ExecutiveEvent
from src.download.filing_downloader import FilingDownloader
from src.parsing.item_502_extractor import extract_item_502
from src.extraction.event_detector import extract_events_auto

# ---------------------------------------------------------------------------
# Pipeline constants
# ---------------------------------------------------------------------------

KEEP_EVENT_TYPES = {
    "EXEC_APPOINTMENT",
    "EXEC_TRANSITION",
    "EXEC_RESIGNATION",
    "EXEC_RETIREMENT",
    "EXEC_TERMINATION",
}

SEC_HEADERS = {
    "User-Agent": os.getenv("SEC_USER_AGENT", "SEC Exec Tracker tracker@example.com"),
    "Accept": "text/plain, text/html, application/json, */*",
}

DAILY_INDEX_URL = (
    "https://www.sec.gov/Archives/edgar/daily-index/"
    "{year}/QTR{quarter}/master.{yyyymmdd}.idx"
)

ACCESSION_RE         = re.compile(r"(\d{10}-\d{2}-\d{6})")
ACCESSION_NODASH_RE  = re.compile(r"^(\d{18})$")

MAX_WORKERS = 8   # concurrent SEC downloads; lower to 5 if you see 429 errors

CSV_FIELDNAMES = [
    "company_name", "cik", "filing_date", "accession_number",
    "executive_name", "event_type", "title", "old_title", "new_title",
    "event_date_raw", "confidence_score", "evidence_text",
    "filing_url", "filing_index_url",
]

# ---------------------------------------------------------------------------
# Pipeline helpers (identical logic to run_daily.py / run_sec_daily_index_analysis.py)
# ---------------------------------------------------------------------------

def _quarter(dt: date) -> int:
    return ((dt.month - 1) // 3) + 1


def _fetch_daily_index(dt: date) -> str | None:
    quarter  = _quarter(dt)
    yyyymmdd = dt.strftime("%Y%m%d")
    url = DAILY_INDEX_URL.format(year=dt.year, quarter=quarter, yyyymmdd=yyyymmdd)
    resp = requests.get(url, headers=SEC_HEADERS, timeout=60)
    if resp.status_code == 404:
        return None
    resp.raise_for_status()
    return resp.text


def _parse_master_idx(idx_text: str) -> list[dict]:
    collecting, data_lines = False, []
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
            "filing_date": filing_date.strip(),
            "file_name": file_name.strip(),
        })
    return filings


def _parse_filing_date(date_str: str) -> date:
    """Accept both '2026-07-17' (dashed) and '20260717' (compact) formats."""
    date_str = date_str.strip()
    if "-" in date_str:
        return datetime.strptime(date_str, "%Y-%m-%d").date()
    return datetime.strptime(date_str, "%Y%m%d").date()


def _accession_from_filename(file_name: str) -> str:
    m = ACCESSION_RE.search(file_name)
    if m:
        return m.group(1)
    for part in file_name.split("/"):
        p = part.split(".")[0]
        if ACCESSION_NODASH_RE.match(p):
            return f"{p[:10]}-{p[10:12]}-{p[12:]}"
    return file_name


def _resolve_primary_url(cik: str, accession: str, fallback: str) -> str:
    acc_nd = accession.replace("-", "")
    if not cik or len(acc_nd) != 18:
        return fallback
    index_url = (
        f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/{acc_nd}/index.json"
    )
    try:
        resp = requests.get(index_url, headers=SEC_HEADERS, timeout=30)
        resp.raise_for_status()
        items = resp.json().get("directory", {}).get("item", [])
    except (requests.RequestException, ValueError):
        return fallback
    names      = [i.get("name", "") for i in items]
    candidates = [
        n for n in names
        if n.lower().endswith((".htm", ".html"))
        and "index" not in n.lower()
        and not re.match(r"^r\d+\.htm", n.lower())
    ]
    if not candidates:
        return fallback
    eight_k = [n for n in candidates if re.search(r"8-?k", n, re.IGNORECASE)]
    primary = (eight_k or candidates)[0]
    return f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/{acc_nd}/{primary}"


def _filing_index_url(cik: str, accession: str) -> str:
    acc_nd = accession.replace("-", "")
    if not cik or len(acc_nd) != 18:
        return ""
    return (
        f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/{acc_nd}/{accession}-index.htm"
    )


def _save_filing_if_new(session, filing: dict, raw_text: str, item_502: str, doc_url: str):
    existing = (
        session.query(Filing)
        .filter(Filing.accession_number == filing["accession_number"])
        .first()
    )
    if existing:
        return existing
    row = Filing(
        accession_number = filing["accession_number"],
        cik              = filing["cik"],
        company_name     = filing["company_name"],
        form_type        = filing["form_type"],
        filing_date      = _parse_filing_date(filing["filing_date"]),
        primary_doc_url  = doc_url,
        raw_text         = raw_text,
        item_502_text    = item_502,
        created_at       = datetime.now(UTC),
    )
    session.add(row)
    session.flush()   # assigns row.id without committing; caller does the commit
    session.refresh(row)
    return row


def _save_event_if_new(session, filing_row, filing: dict, event: dict):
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
    # No commit here — the caller flushes everything in one batch commit per day.


# ---------------------------------------------------------------------------
# Concurrent filing worker
# ---------------------------------------------------------------------------

def _process_one(
    downloader: FilingDownloader,
    filing: dict,
    cancel_event: threading.Event,
    sem: threading.Semaphore,
) -> dict | None:
    """Download and parse one filing in a worker thread.

    Returns a result dict on success, a skip-dict on network error, or None
    if the cancel flag is set before any work begins.
    """
    if cancel_event.is_set():
        return None

    sub_url = f"https://www.sec.gov/Archives/{filing['file_name']}"
    filing["accession_number"] = _accession_from_filename(filing["file_name"])

    with sem:
        try:
            raw_text = downloader.fetch_filing_text(sub_url)
        except Exception as exc:
            return {"skip": True, "company": filing["company_name"], "reason": str(exc)}

    item_502 = extract_item_502(raw_text)

    # Only resolve the human-readable URL when we actually found exec events —
    # this eliminates ~80 % of the index.json round-trips.
    doc_url = sub_url
    events: list[dict] = []
    if item_502:
        events = extract_events_auto(item_502, filing["filing_date"])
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
        "item_502": item_502,
        "doc_url": doc_url,
        "events": events,
    }


# ---------------------------------------------------------------------------
# GUI Application
# ---------------------------------------------------------------------------

class App(tk.Tk):
    def __init__(self):
        super().__init__()
        self.title("SEC Executive Change Tracker")
        self.resizable(True, True)
        self.minsize(560, 560)

        self._cancel_event  = threading.Event()
        self._last_csv_path: Path | None = None

        self._build_ui()
        self._center_window(600, 620)

    # ── window helpers ───────────────────────────────────────────────────────

    def _center_window(self, w: int, h: int) -> None:
        self.update_idletasks()
        sw = self.winfo_screenwidth()
        sh = self.winfo_screenheight()
        x  = (sw - w) // 2
        y  = (sh - h) // 2
        self.geometry(f"{w}x{h}+{x}+{y}")

    # ── UI construction ──────────────────────────────────────────────────────

    def _build_ui(self) -> None:
        PAD = {"padx": 14, "pady": 5}

        # ── Header ──────────────────────────────────────────────────────────
        hdr = tk.Frame(self, bg="#0a2540")
        hdr.pack(fill="x")
        tk.Label(
            hdr,
            text="📋  SEC Executive Change Tracker",
            bg="#0a2540", fg="white",
            font=("Segoe UI", 13, "bold"),
            anchor="w", padx=14, pady=10,
        ).pack(fill="x")

        # ── Form frame ──────────────────────────────────────────────────────
        form = ttk.LabelFrame(self, text=" Settings ", padding=12)
        form.pack(fill="x", padx=14, pady=(12, 4))
        form.columnconfigure(1, weight=1)

        yesterday = date.today() - timedelta(days=1)
        week_ago  = date.today() - timedelta(days=7)

        # Start date
        ttk.Label(form, text="Start Date").grid(row=0, column=0, sticky="w", pady=4)
        self.start_entry = DateEntry(
            form, width=14, date_pattern="yyyy-mm-dd",
            year=week_ago.year, month=week_ago.month, day=week_ago.day,
            maxdate=yesterday,
        )
        self.start_entry.grid(row=0, column=1, sticky="w", padx=(8, 0), pady=4)

        # End date
        ttk.Label(form, text="End Date").grid(row=1, column=0, sticky="w", pady=4)
        self.end_entry = DateEntry(
            form, width=14, date_pattern="yyyy-mm-dd",
            year=yesterday.year, month=yesterday.month, day=yesterday.day,
            maxdate=yesterday,
        )
        self.end_entry.grid(row=1, column=1, sticky="w", padx=(8, 0), pady=4)

        # Output filename
        ttk.Label(form, text="Output filename").grid(row=2, column=0, sticky="w", pady=4)
        fn_frame = ttk.Frame(form)
        fn_frame.grid(row=2, column=1, sticky="ew", padx=(8, 0), pady=4)
        self.filename_var = tk.StringVar(value="sec_exec_changes")
        ttk.Entry(fn_frame, textvariable=self.filename_var, width=24).pack(side="left")
        ttk.Label(fn_frame, text=".csv", foreground="gray").pack(side="left", padx=(2, 0))

        # Save folder
        ttk.Label(form, text="Save to folder").grid(row=3, column=0, sticky="w", pady=4)
        folder_frame = ttk.Frame(form)
        folder_frame.grid(row=3, column=1, sticky="ew", padx=(8, 0), pady=4)
        folder_frame.columnconfigure(0, weight=1)
        self.folder_var = tk.StringVar(value=str(Path.home() / "Desktop"))
        ttk.Entry(folder_frame, textvariable=self.folder_var).grid(row=0, column=0, sticky="ew")
        ttk.Button(folder_frame, text="📁", width=3,
                   command=self._browse_folder).grid(row=0, column=1, padx=(4, 0))

        # ── Buttons ─────────────────────────────────────────────────────────
        btn_frame = ttk.Frame(self)
        btn_frame.pack(pady=10)

        self.run_btn = ttk.Button(
            btn_frame, text="▶  Run Pipeline",
            command=self._start_pipeline, width=20,
        )
        self.run_btn.grid(row=0, column=0, padx=6)

        self.cancel_btn = ttk.Button(
            btn_frame, text="✕  Cancel",
            command=self._cancel_pipeline, width=12, state="disabled",
        )
        self.cancel_btn.grid(row=0, column=1, padx=6)

        # ── Progress bar ─────────────────────────────────────────────────────
        self.progress = ttk.Progressbar(self, mode="indeterminate", length=400)
        self.progress.pack(pady=(0, 6))

        # ── Log output ───────────────────────────────────────────────────────
        log_frame = ttk.LabelFrame(self, text=" Log ", padding=6)
        log_frame.pack(fill="both", expand=True, padx=14, pady=(0, 4))

        self.log_box = scrolledtext.ScrolledText(
            log_frame, height=12, state="disabled",
            font=("Consolas", 9), wrap="word",
            bg="#f8f9fa", relief="flat",
        )
        self.log_box.pack(fill="both", expand=True)

        # Tag colours
        self.log_box.tag_config("info",    foreground="#333")
        self.log_box.tag_config("success", foreground="#1a7f4b")
        self.log_box.tag_config("warning", foreground="#c0392b")
        self.log_box.tag_config("dim",     foreground="#888")

        # ── Bottom bar ───────────────────────────────────────────────────────
        bottom = ttk.Frame(self)
        bottom.pack(fill="x", padx=14, pady=(0, 10))

        self.open_btn = ttk.Button(
            bottom, text="📂  Open output file",
            command=self._open_output, state="disabled",
        )
        self.open_btn.pack(side="right")

        self._log("Ready. Select a date range and click Run.", "dim")

    # ── helpers ──────────────────────────────────────────────────────────────

    def _browse_folder(self) -> None:
        chosen = filedialog.askdirectory(
            title="Choose output folder",
            initialdir=self.folder_var.get(),
        )
        if chosen:
            self.folder_var.set(chosen)

    def _log(self, msg: str, tag: str = "info") -> None:
        """Thread-safe log write."""
        def _write():
            self.log_box.configure(state="normal")
            self.log_box.insert("end", msg + "\n", tag)
            self.log_box.see("end")
            self.log_box.configure(state="disabled")
        self.after(0, _write)

    def _set_running(self, running: bool) -> None:
        def _update():
            if running:
                self.run_btn.configure(state="disabled")
                self.cancel_btn.configure(state="normal")
                self.open_btn.configure(state="disabled")
                self.progress.start(12)
            else:
                self.run_btn.configure(state="normal")
                self.cancel_btn.configure(state="disabled")
                self.progress.stop()
        self.after(0, _update)

    def _open_output(self) -> None:
        if self._last_csv_path and self._last_csv_path.exists():
            os.startfile(str(self._last_csv_path))

    def _cancel_pipeline(self) -> None:
        self._cancel_event.set()
        self._log("⚠ Cancel requested — stopping after current filing…", "warning")
        self.cancel_btn.configure(state="disabled")

    # ── validation ───────────────────────────────────────────────────────────

    def _validate_inputs(self) -> tuple[date, date, Path] | None:
        try:
            start = self.start_entry.get_date()
            end   = self.end_entry.get_date()
        except Exception:
            messagebox.showerror("Invalid date", "Please enter valid dates.")
            return None

        if start > end:
            messagebox.showerror("Invalid range", "Start date must be before or equal to end date.")
            return None
        if end >= date.today():
            messagebox.showerror("Invalid date", "End date must be before today (SEC only publishes previous-day filings).")
            return None

        filename = self.filename_var.get().strip()
        if not filename:
            messagebox.showerror("Missing filename", "Please enter an output filename.")
            return None
        # Sanitise filename
        filename = re.sub(r'[<>:"/\\|?*]', "_", filename)
        if not filename.endswith(".csv"):
            filename += ".csv"

        folder = Path(self.folder_var.get().strip())
        if not folder.exists():
            try:
                folder.mkdir(parents=True, exist_ok=True)
            except OSError as exc:
                messagebox.showerror("Folder error", f"Cannot create folder:\n{exc}")
                return None

        return start, end, folder / filename

    # ── pipeline runner (called in a background thread) ──────────────────────

    def _start_pipeline(self) -> None:
        result = self._validate_inputs()
        if result is None:
            return
        start, end, csv_path = result

        self._cancel_event.clear()
        self._last_csv_path = None
        self._set_running(True)
        self._log(f"\n{'─' * 52}", "dim")
        self._log(f"  Date range : {start}  →  {end}", "info")
        self._log(f"  Output     : {csv_path}", "info")
        self._log(f"{'─' * 52}", "dim")

        thread = threading.Thread(
            target=self._run_pipeline,
            args=(start, end, csv_path),
            daemon=True,
        )
        thread.start()

    def _run_pipeline(self, start: date, end: date, csv_path: Path) -> None:
        try:
            Base.metadata.create_all(bind=engine)
            downloader = FilingDownloader()

            all_events: list[dict] = []
            current = start

            while current <= end:
                if self._cancel_event.is_set():
                    self._log("⚠ Cancelled by user.", "warning")
                    break

                self._log(f"\n[{current}] Fetching SEC daily index…", "dim")

                try:
                    idx_text = _fetch_daily_index(current)
                except Exception as exc:
                    self._log(f"  ERROR fetching index: {exc}", "warning")
                    current += timedelta(days=1)
                    continue

                if not idx_text:
                    self._log(f"  No index file (weekend / holiday — skipping)", "dim")
                    current += timedelta(days=1)
                    continue

                filings = _parse_master_idx(idx_text)
                self._log(f"  {len(filings)} 8-K / 8-K/A filings found", "info")

                # ── parallel download + parse ────────────────────────────────
                sem = threading.Semaphore(MAX_WORKERS)
                day_results: list[dict] = []

                with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
                    futures = {
                        pool.submit(_process_one, downloader, f, self._cancel_event, sem): f
                        for f in filings
                    }
                    for future in as_completed(futures):
                        result = future.result()
                        if result is None:
                            continue  # cancelled
                        if result.get("skip"):
                            self._log(
                                f"  SKIP {result['company'][:40]}: {result['reason']}", "dim"
                            )
                            continue
                        day_results.append(result)

                # ── batch DB write (single commit per day) ───────────────────
                with SessionLocal() as session:
                    for result in day_results:
                        filing_row = _save_filing_if_new(
                            session,
                            result["filing"],
                            result["raw_text"],
                            result["item_502"],
                            result["doc_url"],
                        )
                        for event in result["events"]:
                            _save_event_if_new(session, filing_row, result["filing"], event)
                            all_events.append({
                                "company_name":     result["filing"]["company_name"],
                                "cik":              result["filing"]["cik"],
                                "filing_date":      current.isoformat(),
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
                                    result["filing"]["cik"],
                                    result["filing"]["accession_number"],
                                ),
                            })
                            self._log(
                                f"  → {event['executive_name']} | {event['event_type']} "
                                f"| {result['filing']['company_name'][:35]}",
                                "info",
                            )
                    session.commit()

                current += timedelta(days=1)

            # Write CSV
            if all_events:
                csv_path.parent.mkdir(parents=True, exist_ok=True)
                with csv_path.open("w", newline="", encoding="utf-8-sig") as fh:
                    writer = csv.DictWriter(fh, fieldnames=CSV_FIELDNAMES, extrasaction="ignore")
                    writer.writeheader()
                    writer.writerows(all_events)

                self._log(f"\n✓ Done — {len(all_events)} events saved to:", "success")
                self._log(f"  {csv_path}", "success")
                self._last_csv_path = csv_path
                self.after(0, lambda: self.open_btn.configure(state="normal"))
            else:
                if not self._cancel_event.is_set():
                    self._log("\n  No executive events found for this date range.", "warning")

        except Exception as exc:
            self._log(f"\n  UNEXPECTED ERROR: {exc}", "warning")
        finally:
            self._set_running(False)


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main() -> None:
    app = App()
    app.mainloop()


if __name__ == "__main__":
    main()
