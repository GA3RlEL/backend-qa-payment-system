import time


def test_asynchronus_payment_processing(order_id, db_connection, httpx_client, rabbitmq_channel, payment_worker):
    payload = {"order_id": order_id, "amount": 100.0}
    query = "SELECT * FROM payments WHERE order_id = %s"
    
    result_before = db_connection.execute(query, (order_id,)).fetchone()
    assert result_before is None, f"Payment with order_id {order_id} already exists in the database"
    
    try:
        response = httpx_client.post("/payments", json=payload)
        assert response.status_code == 201, f"Expected status code 201 for payment creation, got {response.status_code}"

        result_after = db_connection.execute(query, (order_id,)).fetchone()
        assert result_after is not None, f"Payment with order_id {order_id} was not created in the database"
        assert result_after["status"] == "PENDING", f"Expected payment status to be 'PENDING', got {result_after['status']}"
        payment_worker["start"]()
        query_status = "SELECT status FROM payments WHERE order_id = %s"
        start_time = time.monotonic()
        timeout = 10
        result_polling = None
        while time.monotonic() - start_time < timeout:
            result_polling = db_connection.execute(
                query_status, (order_id,)
            ).fetchone()

            if result_polling is not None and result_polling["status"] == "COMPLETED":
                break

            time.sleep(0.2)
        assert result_polling is not None, "Payment not found during polling"
        assert result_polling["status"] == "COMPLETED", (
            f"Payment {order_id} did not reach COMPLETED within {timeout} seconds"
            )

        response = httpx_client.get(f"/payments/{order_id}")
        assert response.status_code==200, f"Expected status code 200 for payment return, got {response.status_code}"
        data = response.json()
        assert data["status"] == "COMPLETED", f"Expected status 'COMPLETED', got {data['status']}"
    finally:
        payment_worker["stop"]()
        db_connection.rollback()
        db_connection.execute("DELETE FROM payments WHERE order_id = %s", (order_id,))
        db_connection.commit()