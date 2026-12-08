import os
import pytest
import random
import psycopg
from dotenv import load_dotenv
from psycopg.rows import dict_row
import pika
import httpx
import subprocess
from time import monotonic, sleep
from pika.exceptions import AMQPConnectionError
import sys

from connections import connect

load_dotenv()

@pytest.fixture
def order_id():
    return random.randint(1, 100000000000)

@pytest.fixture
def db_connection():
    with psycopg.connect(
        host="127.0.0.1",
        port=5432,
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        row_factory=dict_row, # type: ignore
    ) as conn:
        yield conn

@pytest.fixture
def rabbitmq_channel(rabbitmq_factory):
    connection = rabbitmq_factory()
    try:
        channel = connection.channel()
        channel.queue_declare(queue="payments.created", durable=True)
        channel.queue_purge(queue="payments.created")
        try:
            yield channel
        finally:
            if channel.is_open:
                channel.queue_purge(queue="payments.created")
    finally:
        if connection.is_open:
            connection.close()
            
@pytest.fixture
def rabbitmq_factory():
    def create_connection(virtual_host="/"):
        credentials = pika.PlainCredentials(
            os.environ["RABBITMQ_DEFAULT_USER"], os.environ["RABBITMQ_DEFAULT_PASS"]
        )
        connection = pika.BlockingConnection(
            pika.ConnectionParameters(
                host="127.0.0.1",
                port=5672,
                virtual_host=virtual_host,
                credentials=credentials
            )
        )
        return connection
    return create_connection


@pytest.fixture
def rabbitmq_management():
    with httpx.Client(
        base_url="http://127.0.0.1:15672/api",
        auth=(os.environ["RABBITMQ_DEFAULT_USER"], os.environ["RABBITMQ_DEFAULT_PASS"]),
        timeout=5,
        trust_env=False,
    ) as client:
        yield client


@pytest.fixture
def rabbitmq_control():
    def start_rabbitmq():
        subprocess.run(["docker", "compose", "start", "rabbitmq"], check=True, timeout=60)
        wait_for_rabbitmq()
    def stop_rabbitmq():
        subprocess.run(["docker", "compose", "stop", "rabbitmq"], check=True ,timeout=60)
    def wait_for_rabbitmq():
        start_time = monotonic()
        timeout = 30
        while monotonic() - start_time < timeout:
            try:
                credentials = pika.PlainCredentials(
                    os.environ["RABBITMQ_DEFAULT_USER"], os.environ["RABBITMQ_DEFAULT_PASS"]
                )
                connection = pika.BlockingConnection(
                    pika.ConnectionParameters(
                        host="127.0.0.1",
                        port=5672,
                        credentials=credentials,
                        connection_attempts=1,
                        socket_timeout=2,
                        stack_timeout=3
                    ))
                connection.close()
                return
            except AMQPConnectionError:
                sleep(1)
        raise TimeoutError(f"RabbitMQ did not start within {timeout} seconds")
        
    try:
        yield {
            "start": start_rabbitmq,
            "stop": stop_rabbitmq,
            "wait": wait_for_rabbitmq
        }
    finally:
        start_rabbitmq()
            
@pytest.fixture
def httpx_client():
    base_url = os.environ.get("API_BASE_URL", "http://127.0.0.1:8000")
    with httpx.Client(base_url=base_url) as client:
        yield client


@pytest.fixture
def postgres_control():
    needs_restart = False

    def wait_for_postgres():
        deadline = monotonic() + 30
        while True:
            try:
                with connect() as db:
                    db.execute("SELECT 1")
                return
            except psycopg.OperationalError as exc:
                remaining = deadline - monotonic()
                if remaining <= 0:
                    raise TimeoutError("PostgreSQL was not ready within 30 seconds") from exc
                sleep(min(0.2, remaining))

    def stop_postgres():
        nonlocal needs_restart
        needs_restart = True
        subprocess.run(["docker", "compose", "stop", "postgres"], check=True, timeout=30)

    def start_postgres():
        nonlocal needs_restart
        if needs_restart:
            subprocess.run(["docker", "compose", "start", "postgres"], check=True, timeout=30)
            wait_for_postgres()
            needs_restart = False

    try:
        yield {"start": start_postgres, "stop": stop_postgres, "wait": wait_for_postgres}
    finally:
        start_postgres()

@pytest.fixture
def payment_worker():
    process = None

    def start_worker():
        nonlocal process
        if process is None or process.poll() is not None:
            process = subprocess.Popen(
                [sys.executable, "-m", "worker"],
            )

    def stop_worker():
        if process is None or process.poll() is not None:
            return

        process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()

    try:
        yield {
            "start": start_worker,
            "stop": stop_worker
            }
    finally:
        stop_worker()
