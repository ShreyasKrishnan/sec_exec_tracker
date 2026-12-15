# SEC Exec Tracker

Finds executive and board changes (appointments, resignations, retirements,
transitions, terminations) by reading **Item 5.02** of SEC 8-K filings from EDGAR,
and exports them to CSV.

## Setup
```
python -m venv venv
venv\Scripts\activate
pip install -r requirements.txt
copy .env.example .env      # then fill in your own values
```

## Usage
```
python run_full_pipeline.py from 2026-07-16 to 2026-07-29
python run_full_pipeline.py from 16/7/2026 to today --no-linkedin --no-snowflake
python run_daily.py --date 2026-07-18
python app.py --host 127.0.0.1 --port 5000      # web dashboard
python gui_app.py                               # desktop app
```

Optional services (LLM extraction, Parallel AI, Snowflake, Google CSE) are enabled
only when their credentials are set in `.env`. Without any, the tool uses the regex
extractor and skips the enrichment steps that need them (`--no-snowflake`,
`--no-linkedin`).

Snowflake lookups also need a company index CSV at `data/Company_Index.csv` with
columns such as `COMPANY_ID, DISPLAY_NAME, TICKER_SYMBOL, COMPANY_WEBSITE`.
