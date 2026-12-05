import pytest
from decimal import Decimal
import json

def test_payment_creation_for_valid_payment(order_id, db_connection, rabbitmq_channel, httpx_client):
    payload = {"order_id":order_id, "amount": 100.0}
    query = "SELECT * FROM payments WHERE order_id = %s"
    
    result_before = db_connection.execute(query, (order_id,)).fetchone()
    assert result_before is None, f"Payment with order_id {order_id} already exists in the database"
    
    try:
        response = httpx_client.post("/payments", json=payload)
        assert response.status_code == 201
        
        result_after = db_connection.execute(query, (order_id,)).fetchone()
        assert result_after is not None, f"Payment with order_id {order_id} was not created in the database"
        assert order_id == result_after["order_id"], f"Payment with order_id {order_id} was not created in the database"
        assert Decimal(str(result_after["amount"])) == Decimal("100.0"), f"Payment amount for order_id {order_id} is incorrect in the database"
        assert result_after["status"] == "PENDING", f"Payment status for order_id {order_id} is incorrect in the database"
        
        method, properties, body = rabbitmq_channel.basic_get(queue="payments.created", auto_ack=True)
        assert body is not None, f"No message was published to the payments.created queue for order_id {order_id}"
        event = json.loads(body)
        assert event["order_id"] == order_id, f"Published event for order_id {order_id} has incorrect order_id"
        assert type(event["amount"]) in [float, int], f"Published event for order_id {order_id} has incorrect amount type"
        assert Decimal(str(event["amount"])) == Decimal("100.0"), f"Published event for order_id {order_id} has incorrect amount"
        assert event["status"] == "PENDING", f"Published event for order_id {order_id} has incorrect status"
        assert event["event_type"] == "payment.created", f"Published event for order_id {order_id} has incorrect event_type"
        
        assert method is not None, f"No message was published to the payments.created queue for order_id {order_id}"
        assert method.routing_key == "payments.created", f"Published event for order_id {order_id} has incorrect routing key"
        assert method.exchange == "", f"Published event for order_id {order_id} has incorrect exchange"
        
        assert properties is not None, f"No message was published to the payments.created queue for order_id {order_id}"
        assert properties.content_type == "application/json", f"Published event for order_id {order_id} has incorrect content type"
        assert properties.delivery_mode == 2, f"Published event for order_id {order_id} has incorrect delivery mode"
        
        assert method.message_count == 0, (
        f"Expected no remaining messages, got {method.message_count}"
        )
        
    finally:
        db_connection.rollback()
        db_connection.execute("DELETE FROM payments WHERE order_id = %s", (order_id,))
        db_connection.commit()
        
def test_no_event_for_duplicate_payment(order_id, db_connection, rabbitmq_channel, httpx_client):
    payload = {"order_id": order_id, "amount": 100.0}
    query = "SELECT * FROM payments WHERE order_id = %s"
    
    result_before = db_connection.execute(query, (order_id,)).fetchone()
    assert result_before is None, f"Payment with order_id {order_id} already exists in the database"
    
    try:
        response_first = httpx_client.post("/payments", json=payload)
        assert response_first.status_code == 201
        queue_info = rabbitmq_channel.queue_declare(queue="payments.created", durable=True)
        message_count = queue_info.method.message_count
        assert message_count == 1, f"Expected 1 message in the queue, got {message_count}"
        response_second = httpx_client.post("/payments", json=payload)
        assert response_second.status_code == 409, f"Expected status code 409 for duplicate payment, got {response_second.status_code}"
        queue_info = rabbitmq_channel.queue_declare(queue="payments.created", durable=True)
        message_count = queue_info.method.message_count
        assert message_count == 1, f"Expected 1 message in the queue after duplicate payment, got {message_count}"
    finally:
        db_connection.rollback()
        db_connection.execute("DELETE FROM payments WHERE order_id = %s", (order_id,))
        db_connection.commit()

@pytest.mark.parametrize("amount", [-100.0, 0.0])        
def test_no_event_for_invalid_payment(order_id, db_connection, rabbitmq_channel, amount, httpx_client):
    payload = {"order_id": order_id, "amount": amount}
    query = "SELECT * FROM payments WHERE order_id = %s"
    
    result_before = db_connection.execute(query, (order_id,)).fetchone()
    assert result_before is None, f"Payment with order_id {order_id} already exists in the database"
    
    try:
        response = httpx_client.post("/payments", json=payload)
        assert response.status_code == 422, f"Expected status code 422 for invalid payment, got {response.status_code}"
        result_after = db_connection.execute(query, (order_id,)).fetchone()
        assert result_after is None, f"Payment with order_id {order_id} was incorrectly created in the database for invalid payment"
        queue_info = rabbitmq_channel.queue_declare(queue="payments.created", durable=True)
        message_count = queue_info.method.message_count
        assert message_count == 0, f"Expected 0 messages in the queue for invalid payment, got {message_count}"
    finally:
        db_connection.rollback()
        db_connection.execute("DELETE FROM payments WHERE order_id = %s", (order_id,))
        db_connection.commit()

def test_payment_creation_when_rabbitmq_is_unavailable(order_id, db_connection, httpx_client, rabbitmq_control, rabbitmq_factory):
    payload = {"order_id": order_id, "amount": 100.0}
    query = "SELECT * FROM payments WHERE order_id = %s"
    
    connection = rabbitmq_factory()
    try:
        channel = connection.channel()
        channel.queue_declare(queue="payments.created", durable=True)
        channel.queue_purge(queue="payments.created")
    finally:
        connection.close()
    
    result_before = db_connection.execute(query, (order_id,)).fetchone()
    assert result_before is None, f"Payment with order_id {order_id} already exists in the database"
    
    try:
        rabbitmq_control["stop"]()
        response = httpx_client.post("/payments", json=payload)
        assert response.status_code == 503, f"Expected status code 503 when RabbitMQ is unavailable, got {response.status_code}"
        result_after = db_connection.execute(query, (order_id,)).fetchone()
        assert result_after is not None, f"Payment with order_id {order_id} was not created in the database when RabbitMQ is unavailable"
        assert result_after["status"] == "PENDING", f"Payment with order_id {order_id} was not created with status 'PENDING' when RabbitMQ is unavailable"
        rabbitmq_control["start"]()
        response = httpx_client.post("/payments", json=payload)
        assert response.status_code == 409, f"Expected status code 409 for duplicate payment after RabbitMQ is back online, got {response.status_code}"
        connection = rabbitmq_factory()
        try:
            channel = connection.channel()
            queue_info = channel.queue_declare(queue="payments.created", passive=True)
            message_count = queue_info.method.message_count
            assert message_count == 0, f"Expected 0 messages in the queue after RabbitMQ is back online, got {message_count}"
        finally:
            if connection.is_open:
                connection.close()
    finally:
        
        db_connection.rollback()
        db_connection.execute("DELETE FROM payments WHERE order_id = %s", (order_id,))
        db_connection.commit()