import os
from pathlib import Path

import pika
import psycopg
from dotenv import dotenv_values
from psycopg.rows import dict_row


ROOT = Path(__file__).resolve().parent
PAYMENTS_CREATED_QUEUE = "payments.created"
RABBITMQ_TIMEOUT = 5


def connect():
    env = dotenv_values(ROOT / ".env")
    return psycopg.connect(
        host="127.0.0.1",
        port=5432,
        dbname=env["POSTGRES_DB"],
        user=env["POSTGRES_USER"],
        password=env["POSTGRES_PASSWORD"],
        connect_timeout=5,
        row_factory=dict_row,
    )


def rabbitmq_parameters():
    env = dotenv_values(ROOT / ".env")
    return pika.ConnectionParameters(
        host="127.0.0.1",
        port=5672,
        virtual_host=os.getenv("RABBITMQ_VHOST", env.get("RABBITMQ_VHOST") or "/"),
        credentials=pika.PlainCredentials(
            env["RABBITMQ_DEFAULT_USER"], env["RABBITMQ_DEFAULT_PASS"]
        ),
        connection_attempts=1,
        socket_timeout=RABBITMQ_TIMEOUT,
        stack_timeout=RABBITMQ_TIMEOUT + 1,
        blocked_connection_timeout=RABBITMQ_TIMEOUT,
    )
