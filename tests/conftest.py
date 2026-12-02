import os
import pytest
import random
import psycopg
from dotenv import load_dotenv
from psycopg.rows import dict_row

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
    
