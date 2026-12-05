import pytest
from decimal import Decimal
from concurrent.futures import ThreadPoolExecutor
import json


@pytest.mark.parametrize("amount", [149.99, 500, 999.99])
def test_create_valid_payment(amount, order_id, db_connection, httpx_client):
    payload = {"order_id": order_id, "amount": amount}
    expected_amount = Decimal(str(amount))
    query_select = "SELECT order_id, amount, status FROM payments WHERE order_id = %s"
    query_delete = "DELETE FROM payments WHERE order_id = %s"
    
    result_before = db_connection.execute(query_select, (order_id,)).fetchone()
    assert result_before is None, f"Payment with order_id {order_id} already exists in the database"
    
    try:
        response = httpx_client.post("/payments", json=payload)
        
        assert response.status_code == 201
        response_json = response.json()
        response_order_id = response_json["order_id"]
        response_amount = response_json["amount"]
        response_status = response_json["status"]
        assert response_order_id == order_id, f"Expected order_id {order_id}, got {response_order_id}"
        assert Decimal(response_amount) == expected_amount, f"Expected amount {amount}, got {response_amount}"
        assert response_status == "PENDING", f"Expected status 'PENDING', got {response_status}"
        
        result_after = db_connection.execute(query_select, (order_id,)).fetchone()
        assert result_after is not None, f"Payment with order_id {order_id} was not created in the database"
        assert result_after["order_id"] == order_id, f"Expected order_id {order_id} in db, got {result_after['order_id']}"
        assert result_after["amount"] == expected_amount, f"Expected amount {amount} in db, got {result_after['amount']}"
        assert result_after["status"] == "PENDING", f"Expected status 'PENDING' in db, got {result_after['status']}"
    finally:
        db_connection.rollback()
        db_connection.execute(query_delete, (order_id,))
        db_connection.commit()

@pytest.mark.parametrize("amount", [0, -50, 1000])
def test_reject_invalid_amount(amount, order_id, db_connection, httpx_client):
    payload = {"order_id": order_id, "amount": amount}
    query = "SELECT 1 FROM payments WHERE order_id = %s"
    
    result_before = db_connection.execute(query, (order_id,)).fetchone()
    assert result_before is None, f"Payment with order_id {order_id} already exists in the database"
    
    response = httpx_client.post("/payments", json=payload)
    
    assert response.status_code == 422
    
    response_json = response.json()
    loc = response_json["detail"][0]["loc"]
    rejected_amount = response_json["detail"][0]["input"]
    
    assert loc == ["body", "amount"]
    assert rejected_amount == amount
    
    result_after = db_connection.execute(query, (order_id,)).fetchone()
    assert result_after is None, f"Payment was incorrectly created in db"
    

def test_reject_duplicate_payment(order_id, db_connection, httpx_client):
    payload = {"order_id": order_id, "amount": 100}
    query = "SELECT * FROM payments WHERE order_id = %s"
    
    result_before = db_connection.execute(query, (order_id,)).fetchone()
    assert result_before is None, f"Payment with order_id {order_id} already exists"
    
    try:
        response = httpx_client.post("/payments", json=payload)
        assert response.status_code == 201
        response_json = response.json()
        assert response_json["order_id"] == order_id
        assert Decimal(str(response_json["amount"])) == Decimal("100")
        assert response_json["status"] == "PENDING"
        
        response = httpx_client.post("/payments", json=payload)
        assert response.status_code == 409
        
        payload["amount"] = 300
        response = httpx_client.post("/payments", json=payload)
        assert response.status_code == 409
        
        result_after = db_connection.execute(query, (order_id,)).fetchall()
        assert len(result_after) == 1, f"Duplicate payment was incorrectly created in db"
        assert result_after[0]["order_id"] == order_id
        assert result_after[0]["amount"] == 100
        assert result_after[0]["status"] == "PENDING"
    finally:
        db_connection.rollback()
        db_connection.execute("DELETE FROM payments WHERE order_id = %s", (order_id,))
        db_connection.commit()
    

def test_concurrent_duplicate_payment(order_id, db_connection, httpx_client, rabbitmq_channel):
    payload = {"order_id": order_id, "amount": 100}
    query = "SELECT * FROM payments WHERE order_id = %s"
    
    result_before = db_connection.execute(query, (order_id,)).fetchone()
    assert result_before is None, f"Payment with order_id {order_id} already exists"
    try:
        with ThreadPoolExecutor(max_workers=10) as executor:
            results = list(
                executor.map(lambda _: httpx_client.post("/payments", json=payload), range(10))
            )
            
        successful_responses = [r for r in results if r.status_code == 201]
        conflict_responses = [r for r in results if r.status_code == 409]
        assert len(successful_responses) == 1, f"Expected 1 successful response, got {len(successful_responses)}"
        assert len(conflict_responses) == 9, f"Expected 9 conflict responses, got {len(conflict_responses)}"
        result_after = db_connection.execute(query, (order_id,)).fetchall()
        assert len(result_after) == 1, f"Duplicate payment was incorrectly created in db"
        assert result_after[0]["order_id"] == order_id
        assert result_after[0]["amount"] == 100
        assert result_after[0]["status"] == "PENDING"
        method, _, body = rabbitmq_channel.basic_get(queue="payments.created", auto_ack=True)
        assert body is not None, "Expected message in RabbitMQ queue"
        event = json.loads(body)
        assert method.message_count == 0, f"Expected 1 message in RabbitMQ queue, got {method.message_count}"
        assert event['order_id'] == order_id, f"Expected order_id {order_id} in RabbitMQ message, got {event['order_id']}"
        
    finally:
        db_connection.rollback()
        db_connection.execute("DELETE FROM payments WHERE order_id = %s", (order_id,))
        db_connection.commit()