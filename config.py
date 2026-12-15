import os
from dotenv import load_dotenv

load_dotenv()

SEC_USER_AGENT = os.getenv("SEC_USER_AGENT", "SEC Exec Tracker your.name@example.com")
DATABASE_URL = os.getenv("DATABASE_URL", "sqlite:///data/sec_exec_tracker.db")

# LLM event extraction (Claude via Anthropic SDK). Set a token in .env to enable;
# when unset or on any API error the pipeline falls back to the regex extractor.
#
# Direct Anthropic:  ANTHROPIC_API_KEY=<your key>                LLM_MODEL=claude-haiku-4-5
# Custom gateway:    ANTHROPIC_AUTH_TOKEN=<gateway token>
#                    ANTHROPIC_BASE_URL=<your gateway URL>
#                    ANTHROPIC_MODEL=<model name on that gateway>
#
# ANTHROPIC_AUTH_TOKEN (Bearer auth) takes precedence over ANTHROPIC_API_KEY (x-api-key).
# ANTHROPIC_MODEL is the gateway convention; LLM_MODEL is the fallback name.
ANTHROPIC_API_KEY = os.getenv("ANTHROPIC_API_KEY")
ANTHROPIC_AUTH_TOKEN = os.getenv("ANTHROPIC_AUTH_TOKEN")
ANTHROPIC_BASE_URL = os.getenv("ANTHROPIC_BASE_URL")  # None = talk to api.anthropic.com
LLM_MODEL = os.getenv("ANTHROPIC_MODEL") or os.getenv("LLM_MODEL", "claude-haiku-4-5")
LLM_ENABLED = os.getenv("LLM_ENABLED", "true").lower() == "true"

# Article-finder LLM (find_articles.py). Uses the same gateway base URL as
# the main ANTHROPIC_* credentials, but with a separate auth token. Falls back to
# ANTHROPIC_AUTH_TOKEN if ARTICLE_AUTH_TOKEN is not set.
ARTICLE_AUTH_TOKEN = os.getenv("ARTICLE_AUTH_TOKEN") or os.getenv("ANTHROPIC_AUTH_TOKEN")
ARTICLE_BASE_URL = os.getenv("ARTICLE_BASE_URL") or os.getenv("ANTHROPIC_BASE_URL")

SEC_HEADERS = {
    "User-Agent": SEC_USER_AGENT,
    "Accept-Encoding": "gzip, deflate",
    "Host": "data.sec.gov",
}

# Snowflake company lookup (enrich_csv.py --snowflake). Used to resolve company_id
# from a company's website (primary) or ticker (fallback) via filtered IN (...) queries,
# instead of the static Company_Index.csv. All values come from .env; leave unset to
# keep runs CSV-only.
#
# Auth is either key-pair (set SNOWFLAKE_PRIVATE_KEY_PATH, plus a passphrase if the key
# is encrypted) or SSO (set SNOWFLAKE_AUTHENTICATOR=externalbrowser). Key-pair wins if
# both are set.
SNOWFLAKE_ACCOUNT = os.getenv("SNOWFLAKE_ACCOUNT")
SNOWFLAKE_USER = os.getenv("SNOWFLAKE_USER")
SNOWFLAKE_ROLE = os.getenv("SNOWFLAKE_ROLE")
SNOWFLAKE_WAREHOUSE = os.getenv("SNOWFLAKE_WAREHOUSE")
SNOWFLAKE_DATABASE = os.getenv("SNOWFLAKE_DATABASE")
SNOWFLAKE_SCHEMA = os.getenv("SNOWFLAKE_SCHEMA")
SNOWFLAKE_TABLE = os.getenv("SNOWFLAKE_TABLE")

SNOWFLAKE_PRIVATE_KEY_PATH = os.getenv("SNOWFLAKE_PRIVATE_KEY_PATH")
SNOWFLAKE_PRIVATE_KEY_PASSPHRASE = os.getenv("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE")
SNOWFLAKE_AUTHENTICATOR = os.getenv("SNOWFLAKE_AUTHENTICATOR")  # e.g. "externalbrowser"

# Column names in the Snowflake company table (override to match your schema).
SNOWFLAKE_ID_COL = os.getenv("SNOWFLAKE_ID_COL", "COMPANY_ID")
SNOWFLAKE_WEBSITE_COL = os.getenv("SNOWFLAKE_WEBSITE_COL", "COMPANY_WEBSITE")
SNOWFLAKE_TICKER_COL = os.getenv("SNOWFLAKE_TICKER_COL", "TICKER_SYMBOL")
SNOWFLAKE_NAME_COL = os.getenv("SNOWFLAKE_NAME_COL", "DISPLAY_NAME")


# ---------------------------------------------------------------------------
# Column-order helpers
# ---------------------------------------------------------------------------

# These three article columns always lead the output in every CSV that has them.
ARTICLE_LEAD_COLS = ["article_headline", "article_url", "article_published_date"]


def enforce_column_order(fields: list) -> list:
    """Return fields with ARTICLE_LEAD_COLS moved to the front (when present).

    All other columns follow in their original relative order. Columns not in
    ARTICLE_LEAD_COLS that are already present are preserved unchanged.
    """
    present_lead = [c for c in ARTICLE_LEAD_COLS if c in fields]
    if not present_lead:
        return list(fields)
    lead_set = set(present_lead)
    return present_lead + [c for c in fields if c not in lead_set]

# Snowflake person table (linkedin_lookup.py). Same account/auth as above; different
# database + schema. No defaults: set all three in .env, otherwise the Snowflake
# person lookup is skipped.
PERSON_SF_DATABASE = os.getenv("PERSON_SF_DATABASE", "")
PERSON_SF_SCHEMA   = os.getenv("PERSON_SF_SCHEMA",   "")
PERSON_SF_TABLE    = os.getenv("PERSON_SF_TABLE",    "")

# Google Custom Search Engine (linkedin_lookup.py --google-cse). Optional.
# Create a CSE restricted to linkedin.com/in at https://programmablesearchengine.google.com
GOOGLE_CSE_API_KEY = os.getenv("GOOGLE_CSE_API_KEY", "")
GOOGLE_CSE_ID      = os.getenv("GOOGLE_CSE_ID",      "")
