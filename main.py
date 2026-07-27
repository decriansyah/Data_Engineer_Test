from src.database import init_source_db
from src.etl_pipeline import ETLPipeline
from src.cdc_streaming import StreamingCDCConsumer

def main():
    print("==================================================")
    print("    Starting Data Engineering Assessment Execution")
    print("==================================================\n")

    # 1. Inisialisasi Database
    init_source_db()

    # 2. Menjalankan Mini Incremental ETL Pipeline
    print("\n--- [TASK 1] RUNNING INCREMENTAL ETL PIPELINE ---")
    etl = ETLPipeline()
    etl.run_pipeline()

    # 3. Menjalankan Simulasi CDC & Streaming
    print("\n--- [TASK 2] RUNNING CDC STREAMING SIMULATION ---")
    cdc_consumer = StreamingCDCConsumer()
    
    mock_stream = [
        '{"event_id": "evt_001", "op": "c", "after": {"transaction_id": "tx_101", "amount": 250000}}',
        '{"event_id": "evt_001", "op": "c", "after": {"transaction_id": "tx_101", "amount": 250000}}', # Duplicate Event
        '{"invalid_payload": true}', # Corrupted Event (Melewati ke DLQ)
        '{"event_id": "evt_002", "op": "u", "after": {"transaction_id": "tx_101", "amount": 300000}}'
    ]

    for msg in mock_stream:
        cdc_consumer.process_event(msg)

    print("\n==================================================")
    print("             Execution Completed Successfully     ")
    print("==================================================")

if __name__ == "__main__":
    main()

