import sqlite3
import logging
from config.settings import SQLITE_DB_PATH

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")

def get_sqlite_connection():
    """Membuat koneksi ke database SQLite sebagai simulasi OLTP MySQL."""
    try:
        conn = sqlite3.connect(SQLITE_DB_PATH)
        return conn
    except sqlite3.Error as e:
        logging.error(f"Gagal terhubung ke SQLite: {e}")
        raise

def init_source_db():
    """Inisialisasi schema dan data dummy awal di source database."""
    conn = get_sqlite_connection()
    cursor = conn.cursor()
    
    # Table Transactions (Source)
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS transactions (
        transaction_id TEXT PRIMARY KEY,
        user_id TEXT NOT NULL,
        merchant_id TEXT NOT NULL,
        amount REAL NOT NULL,
        status TEXT NOT NULL,
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL
    )
    """)
    
    # Insert Dummy Data jika tabel kosong
    cursor.execute("SELECT COUNT(*) FROM transactions")
    if cursor.fetchone()[0] == 0:
        dummy_data = [
            ("tx_001", "usr_1", "mch_A", 150000.0, "SETTLED", "2026-04-01 10:00:00", "2026-04-01 10:05:00"),
            ("tx_002", "usr_2", "mch_B", 35000.0, "PAID", "2026-04-01 11:00:00", "2026-04-01 11:02:00"),
            ("tx_003", "usr_1", "mch_B", 750000.0, "FAILED", "2026-04-01 12:00:00", "2026-04-01 12:01:00"),
        ]
        cursor.executemany("""
            INSERT INTO transactions VALUES (?, ?, ?, ?, ?, ?, ?)
        """, dummy_data)
        conn.commit()
        logging.info("Source Database berhasil diinisialisasi dengan data dummy.")
        
    conn.close()

