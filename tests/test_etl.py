import pytest
from src.etl_pipeline import ETLPipeline

@pytest.fixture
def etl_instance():
    return ETLPipeline()

def test_transformation_logic(etl_instance):
    raw_data = [
        {"transaction_id": "t1", "amount": 20000.0, "status": "SETTLED"},
        {"transaction_id": "t2", "amount": 200000.0, "status": "PAID"},
        {"transaction_id": "t3", "amount": 1000000.0, "status": "FAILED"}
    ]
    
    result = etl_instance.transform(raw_data)
    
    assert len(result) == 3
    # Check Status Normalization
    assert result[0]["status"] == "SUCCESS"
    assert result[1]["status"] == "SUCCESS"
    assert result[2]["status"] == "FAILED"
    
    # Check Categorization
    assert result[0]["amount_category"] == "LOW"
    assert result[1]["amount_category"] == "MEDIUM"
    assert result[2]["amount_category"] == "HIGH"

