import json
import os
import logging
from typing import List, Dict, Any
from config.settings import CHECKPOINT_FILE_PATH
from src.database import get_sqlite_connection

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")

class ETLPipeline:
    def __init__(self):
        self.checkpoint_path = CHECKPOINT_FILE_PATH

    def get_last_checkpoint(self) -> str:
        """Membaca timestamp terakhir dari file checkpoint."""
        if os.path.exists(self.checkpoint_path):
            with open(self.checkpoint_path, "r") as f:
                data = json.load(f)
                return data.get("last_updated_at", "1970-01-01 00:00:00")
        return "1970-01-01 00:00:00"

    def save_checkpoint(self, timestamp: str) -> None:
        """Menyimpan timestamp transaksi terbaru ke file checkpoint."""
        os.makedirs(os.path.dirname(self.checkpoint_path), exist_ok=True)
        with open(self.checkpoint_path, "w") as f:
            json.dump({"last_updated_at": timestamp}, f, indent=4)
        logging.info(f"Checkpoint berhasil diperbarui ke: {timestamp}")

    def extract_incremental(self) -> List[Dict[str, Any]]:
        """Extract: Hanya mengambil data baru/berubah berdasarkan updated_at."""
        last_sync = self.get_last_checkpoint()
        logging.info(f"Memulai Incremental Extract sejak: {last_sync}")
        
        conn = get_sqlite_connection()
        cursor = conn.cursor()
        query = """
            SELECT transaction_id, user_id, merchant_id, amount, status, created_at, updated_at
            FROM transactions
            WHERE updated_at > ?
            ORDER BY updated_at ASC
        """
        cursor.execute(query, (last_sync,))
        rows = cursor.fetchall()
        conn.close()

        records = [
            {
                "transaction_id": row[0],
                "user_id": row[1],
                "merchant_id": row[2],
                "amount": row[3],
                "status": row[4],
                "created_at": row[5],
                "updated_at": row[6]
            }
            for row in rows
        ]
        logging.info(f"Extracted {len(records)} record(s).")
        return records

    def transform(self, records: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Transform: Pembersihan data, mapping status, dan penambahan kategori amount."""
        transformed = []
        status_map = {
            "SETTLED": "SUCCESS",
            "PAID": "SUCCESS",
            "SUCCESS": "SUCCESS",
            "FAILED": "FAILED",
            "PENDING": "PENDING"
        }

        for record in records:
            item = record.copy()
            
            # 1. Map Status
            raw_status = str(item.get("status", "")).upper()
            item["status"] = status_map.get(raw_status, "UNKNOWN")

            # 2. Categorize Amount
            amount = item.get("amount", 0.0)
            if amount < 50000:
                item["amount_category"] = "LOW"
            elif amount <= 500000:
                item["amount_category"] = "MEDIUM"
            else:
                item["amount_category"] = "HIGH"

            transformed.append(item)
        
        return transformed

    def load(self, records: List[Dict[str, Any]]) -> None:
        """Load: Simulasi penulisan data ke target ClickHouse / Sink File."""
        if not records:
            logging.info("Tidak ada data baru untuk di-load.")
            return

        logging.info("--- Loading Data ke Destination (Simulasi ClickHouse) ---")
        for record in records:
            logging.info(f"[LOADED TO CLICKHOUSE] {record}")

        # Update Checkpoint dengan timestamp terbesar pada batch ini
        new_checkpoint = max(r["updated_at"] for r in records)
        self.save_checkpoint(new_checkpoint)

    def run_pipeline(self) -> None:
        """Menjalankan seluruh siklus ETL."""
        records = self.extract_incremental()
        if records:
            transformed_records = self.transform(records)
            self.load(transformed_records)

