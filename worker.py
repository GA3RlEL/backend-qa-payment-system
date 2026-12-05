import json
import logging
import signal
from base64 import b64encode
from decimal import Decimal, InvalidOperation
from threading import Event
from time import sleep
from urllib.error import HTTPError
from urllib.parse import quote
from urllib.request import Request, urlopen

import pika
import psycopg

from connections import PAYMENTS_CREATED_QUEUE, RABBITMQ_TIMEOUT, connect, rabbitmq_parameters


LOGGER = logging.getLogger(__name__)
DEAD_LETTER_QUEUE = "payments.created.dlq"
RETRY_DELAY_SECONDS = 2
EVENT_FIELDS = {"event_type", "order_id", "amount", "status"}


class RejectedEvent(ValueError):
    pass


def parse_event(body: bytes) -> tuple[int, Decimal]:
    try:
        event = json.loads(body, parse_float=Decimal)
    except (ValueError, InvalidOperation, RecursionError) as exc:
        raise RejectedEvent("invalid JSON") from exc

    if not isinstance(event, dict) or event.keys() != EVENT_FIELDS:
        raise RejectedEvent("expected event_type, order_id, amount and status")
    if event["event_type"] != "payment.created":
        raise RejectedEvent("unsupported event type")

    order_id = event["order_id"]
    if type(order_id) is not int or order_id <= 0:
        raise RejectedEvent("order_id must be a positive JSON integer")

    amount = event["amount"]
    if type(amount) not in (int, Decimal) or not 0 < amount < 1000:
        raise RejectedEvent("amount must be a JSON number greater than 0 and less than 1000")
    if event["status"] != "PENDING":
        raise RejectedEvent("payment.created status must be PENDING")
    return order_id, Decimal(amount)


def complete_payment(order_id: int, amount: Decimal) -> bool:
    with connect() as db:
        db.execute("SET LOCAL statement_timeout = '5s'")
        payment = db.execute(
            "SELECT amount, status FROM payments WHERE order_id = %s FOR UPDATE",
            (order_id,),
        ).fetchone()
        if payment is None:
            raise RejectedEvent("payment does not exist")
        if payment["amount"] != amount:
            raise RejectedEvent("payment amount does not match")
        if payment["status"] == "COMPLETED":
            return False
        if payment["status"] != "PENDING":
            raise RejectedEvent("payment status does not allow completion")
        db.execute(
            "UPDATE payments SET status = 'COMPLETED' WHERE order_id = %s",
            (order_id,),
        )
    return True


def verify_dead_letter_routing(parameters) -> None:
    vhost = quote(parameters.virtual_host, safe="")
    credentials = parameters.credentials
    token = b64encode(f"{credentials.username}:{credentials.password}".encode()).decode("ascii")
    url = f"http://127.0.0.1:15672/api/queues/{vhost}/{PAYMENTS_CREATED_QUEUE}?disable_stats=true"
    request = Request(url, headers={"Authorization": f"Basic {token}"})
    # Give RabbitMQ time to expose the effective policy after queue declaration.
    for _ in range(5):
        try:
            with urlopen(request, timeout=RABBITMQ_TIMEOUT) as response:
                queue = json.load(response)
        except HTTPError as exc:
            if exc.code != 404:
                raise
        else:
            policy = queue.get("effective_policy_definition") or {}
            arguments = queue.get("arguments") or {}
            exchange = arguments.get("x-dead-letter-exchange", policy.get("dead-letter-exchange"))
            routing_key = arguments.get(
                "x-dead-letter-routing-key", policy.get("dead-letter-routing-key")
            )
            if exchange == "" and routing_key == DEAD_LETTER_QUEUE:
                return
        sleep(0.25)
    raise RuntimeError("Dead-letter routing is not active. Apply the PAY-003 policy from README.md.")


def run_worker() -> None:
    stopping = Event()
    failed = Event()
    shutdown_requested = False

    def request_shutdown(_signal, _frame):
        nonlocal shutdown_requested
        shutdown_requested = True

    def on_cancel(_frame):
        LOGGER.error("RabbitMQ cancelled the payment consumer")
        failed.set()
        stopping.set()

    def on_delivery(channel, method, _properties, body):
        if stopping.is_set():
            return
        order_id = None
        try:
            try:
                order_id, amount = parse_event(body)
                completed = complete_payment(order_id, amount)
            except RejectedEvent as exc:
                channel.basic_nack(method.delivery_tag, requeue=False)
                LOGGER.warning("Rejected message for order_id=%s: %s", order_id, exc)
                return
            except psycopg.OperationalError as exc:
                LOGGER.warning(
                    "Database operation failed for order_id=%s; retrying after %ss: %s",
                    order_id, RETRY_DELAY_SECONDS, exc,
                )
                if not stopping.wait(RETRY_DELAY_SECONDS):
                    channel.basic_nack(method.delivery_tag, requeue=True)
                return

            channel.basic_ack(method.delivery_tag)
            if completed:
                LOGGER.info("Completed payment order_id=%s", order_id)
            else:
                LOGGER.info("Acknowledged duplicate event for completed order_id=%s", order_id)
        except Exception:
            LOGGER.exception("Worker failed for order_id=%s; closing with the delivery unacknowledged", order_id)
            failed.set()
            stopping.set()

    signal.signal(signal.SIGINT, request_shutdown)
    signal.signal(signal.SIGTERM, request_shutdown)
    parameters = rabbitmq_parameters()
    with pika.Connection(parameters, timeout=RABBITMQ_TIMEOUT) as broker:
        channel = broker.channel(timeout=RABBITMQ_TIMEOUT)
        channel.queue_declare(DEAD_LETTER_QUEUE, durable=True, timeout=RABBITMQ_TIMEOUT)
        channel.queue_declare(PAYMENTS_CREATED_QUEUE, durable=True, timeout=RABBITMQ_TIMEOUT)
        verify_dead_letter_routing(parameters)
        channel.basic_qos(prefetch_count=1, timeout=RABBITMQ_TIMEOUT)
        channel.add_on_cancel_callback(on_cancel)
        channel.basic_consume(
            PAYMENTS_CREATED_QUEUE, on_delivery, auto_ack=False, timeout=RABBITMQ_TIMEOUT
        )
        LOGGER.info("Consuming %s on vhost %s", PAYMENTS_CREATED_QUEUE, parameters.virtual_host)
        try:
            while broker.is_open and channel.is_open and not shutdown_requested:
                if stopping.wait(0.25):
                    break
            if failed.is_set() or not (broker.is_open and channel.is_open):
                raise RuntimeError("Payment consumer stopped unexpectedly")
        finally:
            stopping.set()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("pika").setLevel(logging.WARNING)
    try:
        run_worker()
    except Exception:
        LOGGER.exception("Payment worker stopped with an error")
        raise SystemExit(1)
    LOGGER.info("Payment worker stopped")
