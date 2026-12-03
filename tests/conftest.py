import os
import pytest
import random
import psycopg
from dotenv import load_dotenv
from psycopg.rows import dict_row
import pika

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
def rabbitmq_channel():
    credentials = pika.PlainCredentials(
        os.environ["RABBITMQ_DEFAULT_USER"], os.environ["RABBITMQ_DEFAULT_PASS"]
    )
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(
            host="127.0.0.1",
            port=5672,
            credentials=credentials
        )
    )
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
