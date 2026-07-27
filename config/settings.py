import os
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent

# Database Paths & Connection Settings
SQLITE_DB_PATH = BASE_DIR / "data" / "source_e_wallet.db"
CHECKPOINT_FILE_PATH = BASE_DIR / "data" / "checkpoint.json"

CLICKHOUSE_HOST = os.getenv("CLICKHOUSE_HOST", "localhost")
CLICKHOUSE_PORT = int(os.getenv("CLICKHOUSE_PORT", 9000))
CLICKHOUSE_USER = os.getenv("CLICKHOUSE_USER", "default")
CLICKHOUSE_PASSWORD = os.getenv("CLICKHOUSE_PASSWORD", "")
CLICKHOUSE_DB = os.getenv("CLICKHOUSE_DB", "default")

