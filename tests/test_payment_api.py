import httpx
import pytest
import random
from main import connect


@pytest.mark.parametrize("amount", [0, -50, 1000])
def test_reject_invalid_amount(amount):
    order_id = random.randint(1, 100000000000)
    payload = {"order_id": order_id, "amount": amount}
    query = "SELECT 1 FROM payments WHERE order_id = %s"
    
    with connect() as conn:
        result_before = conn.execute(query, (order_id,)).fetchone()
        assert result_before is None, f"Payment with order_id {order_id} already exists in the database"
        
        response = httpx.post("http://127.0.0.1:8000/payments", json=payload)
        
        assert response.status_code == 422
        
        response_json = response.json()
        loc = response_json["detail"][0]["loc"]
        rejected_amount = response_json["detail"][0]["input"]
        
        assert loc == ["body", "amount"]
        assert rejected_amount == amount
        
        result_after = conn.execute(query, (order_id,)).fetchone()
        assert result_after is None, f"Payment was incorrectly created in db"
        conn.close()