import json
import logging
from typing import Dict, Any, Set

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")

class StreamingCDCConsumer:
    def __init__(self):
        # Set untuk memelihara idempotency (mencegah duplicate processing)
        self.processed_event_ids: Set[str] = set()

    def process_event(self, raw_message: str) -> None:
        """Memproses pesan stream dari Kafka / CDC JSON log."""
        try:
            event: Dict[str, Any] = json.loads(raw_message)
            event_id = event.get("event_id")
            op_type = event.get("op") # 'c': create, 'u': update, 'd': delete
            payload = event.get("after")

            # 1. Validation Logic
            if not event_id or not op_type or payload is None:
                raise ValueError("Format skema event CDC tidak valid.")

            # 2. Idempotency Check (Deduplication)
            if event_id in self.processed_event_ids:
                logging.warning(f"[CDC SKIP DUPLICATE] Event ID {event_id} sudah diproses sebelumnya.")
                return

            # 3. Simulate Write to ClickHouse ReplacingMergeTree
            self.write_to_clickhouse(op_type, payload)

            # Mark as processed
            self.processed_event_ids.add(event_id)

        except json.JSONDecodeError as e:
            self.handle_failure(raw_message, f"JSON Decode Error: {e}")
        except Exception as e:
            self.handle_failure(raw_message, f"Execution Error: {e}")

    def write_to_clickhouse(self, op: str, data: Dict[str, Any]) -> None:
        logging.info(f"[CLICKHOUSE CDC INGESTION] Op: {op} | Data: {data}")

    def handle_failure(self, raw_message: str, error_msg: str) -> None:
        """Dead Letter Queue (DLQ) pattern untuk memisahkan event rusak."""
        logging.error(f"[DLQ TRIGGERED] Reason: {error_msg} | Payload: {raw_message}")

