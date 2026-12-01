import os
from dotenv import load_dotenv

load_dotenv()


def _env_bool(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in ("true", "1", "yes", "on")


def _env_csv(name: str, default: str = "") -> list[str]:
    raw = os.getenv(name, default)
    return [item.strip() for item in raw.split(",") if item.strip()]


# Database
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = int(os.getenv("DB_PORT", "5432"))
DB_NAME = os.getenv("DB_NAME", "dwh_saham")
DB_USER = os.getenv("DB_USER", "postgres")
DB_PASS = os.getenv("DB_PASS", "postgres")

# Auth & Token
STOCKBIT_TOKEN = os.getenv("STOCKBIT_TOKEN", "").strip().strip('"').strip("'")
AUTH_POLL_SEC = float(os.getenv("AUTH_POLL_SEC", "15"))
AUTH_MAX_WAIT_SEC = float(os.getenv("AUTH_MAX_WAIT_SEC", "900"))

# Scheduler Gates (default OFF to protect demo quota)
SCHEDULER_ENABLED = _env_bool("SCHEDULER_ENABLED", False)
ORDERBOOK_SCHEDULER_ENABLED = _env_bool("ORDERBOOK_SCHEDULER_ENABLED", False)

# Async Worker Pool & Rate Limiter
WORKERS = int(os.getenv("WORKERS", "5"))
RATE_LIMIT_RPS = float(os.getenv("RATE_LIMIT_RPS", "6.0"))
JITTER_MIN_MS = int(os.getenv("JITTER_MIN_MS", "30"))
JITTER_MAX_MS = int(os.getenv("JITTER_MAX_MS", "100"))
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "10"))

# Retries, Backoff & Resilience
MAX_RETRIES = int(os.getenv("MAX_RETRIES", "3"))
BACKOFF_BASE_SEC = float(os.getenv("BACKOFF_BASE_SEC", "2"))
HTTP_TIMEOUT_SEC = float(os.getenv("HTTP_TIMEOUT_SEC", "15"))

# Soft-throttle & Circuit Breakers
SOFT_THROTTLE_COOLDOWN_SEC = float(os.getenv("SOFT_THROTTLE_COOLDOWN_SEC", "22"))
SOFT_THROTTLE_STREAK = int(os.getenv("SOFT_THROTTLE_STREAK", "3"))
EMPTY_MAX_ATTEMPTS = int(os.getenv("EMPTY_MAX_ATTEMPTS", "2"))
NOT_FOUND_CIRCUIT_PCT = float(os.getenv("NOT_FOUND_CIRCUIT_PCT", "20"))

# Broksum Request Config
BROKSUM_TRANSACTION_TYPE = os.getenv("BROKSUM_TRANSACTION_TYPE", "TRANSACTION_TYPE_GROSS")
BROKSUM_BOARDS = _env_csv("BROKSUM_BOARDS", "MARKET_BOARD_REGULER")
BROKSUM_BROKER_LIMIT = int(os.getenv("BROKSUM_BROKER_LIMIT", "100"))

# Order Book Config
ORDERBOOK_WATCHLIST = [t.upper() for t in _env_csv("ORDERBOOK_WATCHLIST", "")]
ORDERBOOK_WATCHLIST_INTERVAL_SEC = int(os.getenv("ORDERBOOK_WATCHLIST_INTERVAL_SEC", "60"))
ORDERBOOK_ALL_INTERVAL_SEC = int(os.getenv("ORDERBOOK_ALL_INTERVAL_SEC", "300"))
MARKET_HOLIDAYS = _env_csv("MARKET_HOLIDAYS", "")


def get_sync_db_connection():
    """Synchronous psycopg2 connection for queue_worker / CLI helpers."""
    import psycopg2

    db_host = DB_HOST
    if not os.path.exists("/.dockerenv") and db_host == "db":
        db_host = "127.0.0.1"
    return psycopg2.connect(
        host=db_host,
        port=DB_PORT,
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASS,
    )
