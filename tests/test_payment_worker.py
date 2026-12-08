import os
import time
from decimal import Decimal
from urllib.parse import quote

import pika
import simplejson

from connections import connect


MAIN_QUEUE = "payments.created"
DEAD_LETTER_QUEUE = "payments.created.dlq"


def _wait_for_queue_stats(management, vhost, condition, description, timeout=10):
    deadline = time.monotonic() + timeout
    stats = {}
    while (remaining := deadline - time.monotonic()) > 0:
        response = management.get(f"/queues/{vhost}", timeout=remaining)
        response.raise_for_status()
        stats = {queue["name"]: queue for queue in response.json()}
        if time.monotonic() < deadline and condition(stats):
            return stats
        time.sleep(max(0, min(0.2, deadline - time.monotonic())))
    counts = {
        name: (
            queue.get("messages_ready"),
            queue.get("messages_unacknowledged"),
            _ack_count(queue),
            (queue.get("message_stats") or {}).get("redeliver"),
        )
        for name, queue in stats.items()
        if name in (MAIN_QUEUE, DEAD_LETTER_QUEUE)
    }
    raise AssertionError(
        f"Timed out waiting for {description}. Last (ready, unacked, ACK, redeliver): {counts}"
    )


def _ack_count(queue):
    return (queue.get("message_stats") or {}).get("ack")


def _queue_empty(queue):
    return queue.get("messages_ready") == queue.get("messages_unacknowledged") == 0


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


def test_acknowledges_duplicate_event_for_completed_payment(
    order_id, db_connection, rabbitmq_management, rabbitmq_factory, payment_worker
):
    """Runs on the dedicated broker with the PAY-003 policy already applied.

    An absent baseline ACK metric limits verification to queue and database state.
    """
    vhost = os.getenv("RABBITMQ_VHOST") or "/"
    management_vhost = quote(vhost, safe="")
    amount = Decimal("100.00")
    event = {
        "event_type": "payment.created",
        "order_id": order_id,
        "amount": amount,
        "status": "PENDING",
    }

    with rabbitmq_factory(virtual_host=vhost) as broker:
        channel = broker.channel()
        for queue in (MAIN_QUEUE, DEAD_LETTER_QUEUE):
            declared = channel.queue_declare(queue, durable=True).method
            assert declared.consumer_count == 0, f"Stop all consumers on {queue} before TC02"
        channel.queue_purge(MAIN_QUEUE)
        channel.queue_purge(DEAD_LETTER_QUEUE)

        with db_connection.transaction():
            db_connection.execute(
                "INSERT INTO payments (order_id, amount, status) VALUES (%s, %s, 'COMPLETED')",
                (order_id, amount),
            )

        try:
            channel.confirm_delivery()
            channel.basic_publish(
                exchange="",
                routing_key=MAIN_QUEUE,
                body=simplejson.dumps(event, use_decimal=True).encode("utf-8"),
                properties=pika.BasicProperties(content_type="application/json", delivery_mode=2),
                mandatory=True,
            )
            queued = channel.queue_declare(MAIN_QUEUE, passive=True).method
            assert queued.message_count == 1
            assert queued.consumer_count == 0

            # Observe the queued message before starting the worker so a stale empty
            # snapshot cannot make the final poll pass.
            baseline = _wait_for_queue_stats(
                rabbitmq_management,
                management_vhost,
                lambda stats: stats.get(MAIN_QUEUE, {}).get("messages_ready") == 1,
                "one ready payment event before starting the worker",
            )
            baseline_ack = _ack_count(baseline[MAIN_QUEUE])

            payment_worker["start"]()
            _wait_for_queue_stats(
                rabbitmq_management,
                management_vhost,
                lambda stats: (
                    _queue_empty(stats.get(MAIN_QUEUE, {}))
                    and _queue_empty(stats.get(DEAD_LETTER_QUEUE, {}))
                    and (baseline_ack is None or _ack_count(stats[MAIN_QUEUE]) == baseline_ack + 1)
                ),
                "both queues to drain and ACK to increase by one when a baseline is available",
            )

            assert channel.queue_declare(DEAD_LETTER_QUEUE, passive=True).method.message_count == 0
            payments = db_connection.execute(
                "SELECT amount, status FROM payments WHERE order_id = %s", (order_id,)
            ).fetchall()
            assert len(payments) == 1
            assert payments[0]["status"] == "COMPLETED"
            assert payments[0]["amount"] == amount
        finally:
            payment_worker["stop"]()
            try:
                db_connection.rollback()
                db_connection.execute("DELETE FROM payments WHERE order_id = %s", (order_id,))
                db_connection.commit()
            finally:
                channel.queue_purge(MAIN_QUEUE)
                channel.queue_purge(DEAD_LETTER_QUEUE)


def test_routes_payment_event_without_order_id_to_dlq(
    rabbitmq_management, rabbitmq_factory, payment_worker
):
    vhost = os.getenv("RABBITMQ_VHOST") or "/"
    management_vhost = quote(vhost, safe="")
    payload = b'{"event_type":"payment.created","amount":100.00,"status":"PENDING"}'

    payment_worker["stop"]()
    with rabbitmq_factory(virtual_host=vhost) as broker:
        channel = broker.channel()
        for queue in (MAIN_QUEUE, DEAD_LETTER_QUEUE):
            state = channel.queue_declare(queue, passive=True).method
            assert state.consumer_count == 0, f"Stop all consumers on {queue} before TC03"
            assert state.message_count == 0, f"{queue} must be empty before TC03"
        _wait_for_queue_stats(
            rabbitmq_management,
            management_vhost,
            lambda stats: (
                _queue_empty(stats.get(MAIN_QUEUE, {}))
                and _queue_empty(stats.get(DEAD_LETTER_QUEUE, {}))
            ),
            "both queues to be empty before publishing",
        )

        try:
            channel.confirm_delivery()
            channel.basic_publish(
                exchange="",
                routing_key=MAIN_QUEUE,
                body=payload,
                properties=pika.BasicProperties(content_type="application/json", delivery_mode=2),
                mandatory=True,
            )
            queued = channel.queue_declare(MAIN_QUEUE, passive=True).method
            assert queued.message_count == 1
            assert queued.consumer_count == 0

            payment_worker["start"]()
            _wait_for_queue_stats(
                rabbitmq_management,
                management_vhost,
                lambda stats: (
                    _queue_empty(stats.get(MAIN_QUEUE, {}))
                    and stats.get(DEAD_LETTER_QUEUE, {}).get("messages_ready") == 1
                ),
                "the main queue to drain and one message to reach the DLQ",
            )

            method, properties, body = channel.basic_get(DEAD_LETTER_QUEUE, auto_ack=True)
            assert method is not None, "Expected the rejected message in the DLQ"
            assert body == payload
            assert properties is not None
            deaths = (properties.headers or {}).get("x-death", [])
            assert len(deaths) == 1
            assert deaths[0]["reason"] == "rejected"
            assert deaths[0]["queue"] == MAIN_QUEUE
            assert deaths[0]["count"] == 1
        finally:
            payment_worker["stop"]()
            channel.queue_purge(MAIN_QUEUE)
            channel.queue_purge(DEAD_LETTER_QUEUE)


def test_requeues_payment_event_during_postgres_outage_and_completes_after_recovery(
    order_id, httpx_client, rabbitmq_management, rabbitmq_factory, payment_worker, postgres_control
):
    vhost = os.getenv("RABBITMQ_VHOST") or "/"
    management_vhost = quote(vhost, safe="")
    amount = Decimal("100.00")
    payment_query = "SELECT amount, status FROM payments WHERE order_id = %s"

    payment_worker["stop"]()
    postgres_control["wait"]()
    with connect() as db:
        assert db.execute(payment_query, (order_id,)).fetchone() is None

    with rabbitmq_factory(virtual_host=vhost) as broker:
        channel = broker.channel()
        for queue in (MAIN_QUEUE, DEAD_LETTER_QUEUE):
            state = channel.queue_declare(queue, passive=True).method
            assert state.consumer_count == 0, f"Stop all consumers on {queue} before TC04"
            assert state.message_count == 0, f"{queue} must be empty before TC04"
        before_publish = _wait_for_queue_stats(
            rabbitmq_management,
            management_vhost,
            lambda stats: (
                _queue_empty(stats.get(MAIN_QUEUE, {}))
                and _queue_empty(stats.get(DEAD_LETTER_QUEUE, {}))
            ),
            "both queues to be empty before creating the payment",
        )[MAIN_QUEUE]
        published_before = (before_publish.get("message_stats") or {}).get("publish", 0)

        try:
            response = httpx_client.post(
                "/payments", json={"order_id": order_id, "amount": str(amount)}
            )
            assert response.status_code == 201
            assert response.json()["status"] == "PENDING"
            queued = channel.queue_declare(MAIN_QUEUE, passive=True).method
            assert queued.message_count == 1
            assert queued.consumer_count == 0

            # Wait for the collector to see this publish, without using its sampled queue depth.
            baseline = _wait_for_queue_stats(
                rabbitmq_management,
                management_vhost,
                lambda stats: (
                    (stats.get(MAIN_QUEUE, {}).get("message_stats") or {}).get("publish", 0)
                    > published_before
                ),
                "the publish counter to include the payment event before the outage",
            )[MAIN_QUEUE]
            baseline_stats = baseline.get("message_stats") or {}
            # RabbitMQ omits counters until there is activity for that metric.
            baseline_ack = baseline_stats.get("ack", 0)
            baseline_redeliver = baseline_stats.get("redeliver", 0)

            live = rabbitmq_management.get(
                f"/queues/{management_vhost}/{MAIN_QUEUE}",
                params={"disable_stats": "true", "enable_queue_totals": "true"},
            ).raise_for_status().json()
            assert live["messages_ready"] == 1
            assert live["messages_unacknowledged"] == 0

            def retried_without_ack(stats):
                queue = stats.get(MAIN_QUEUE, {})
                ready = queue.get("messages_ready")
                unacked = queue.get("messages_unacknowledged")
                counters = queue.get("message_stats") or {}
                return (
                    ready is not None
                    and unacked is not None
                    and ready + unacked == 1
                    and _queue_empty(stats.get(DEAD_LETTER_QUEUE, {}))
                    and counters.get("redeliver", -1) > baseline_redeliver
                    and counters.get("ack", 0) == baseline_ack
                )

            postgres_control["stop"]()
            payment_worker["start"]()
            _wait_for_queue_stats(
                rabbitmq_management,
                management_vhost,
                retried_without_ack,
                "redelivery with one message remaining, an empty DLQ and no new ACK",
                timeout=20,
            )

            postgres_control["start"]()
            _wait_for_queue_stats(
                rabbitmq_management,
                management_vhost,
                lambda stats: (
                    _queue_empty(stats.get(MAIN_QUEUE, {}))
                    and _queue_empty(stats.get(DEAD_LETTER_QUEUE, {}))
                    and _ack_count(stats[MAIN_QUEUE]) == baseline_ack + 1
                ),
                "both queues to drain and ACK to increase by one after recovery",
                timeout=20,
            )
            # This channel would be closed if the broker had restarted since the baseline.
            assert channel.queue_declare(MAIN_QUEUE, passive=True).method.message_count == 0
            response = httpx_client.get(f"/payments/{order_id}")
            assert response.status_code == 200
            assert response.json()["status"] == "COMPLETED"
            with connect() as db:
                payments = db.execute(payment_query, (order_id,)).fetchall()
            assert payments == [{"amount": amount, "status": "COMPLETED"}]
        finally:
            try:
                payment_worker["stop"]()
            finally:
                try:
                    postgres_control["start"]()
                    with connect() as db:
                        db.execute("DELETE FROM payments WHERE order_id = %s", (order_id,))
                finally:
                    channel.queue_purge(MAIN_QUEUE)
                    channel.queue_purge(DEAD_LETTER_QUEUE)
