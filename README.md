# E-Wallet Python Data Pipeline & Streaming CDC Assessment

## Project Structure
A modular data pipeline built in Python implementing Incremental ETL, CDC Streaming, Deduplication, and Docker orchestration.

## Setup & Running Instructions

### 1. Run Locally (Python)
```bash
# Create Virtual Environment
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate

# Install Dependencies
pip install -r requirements.txt

# Run Unit Tests
pytest tests/

# Execute Application
python main.py

