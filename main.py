import json
from contextlib import asynccontextmanager
from decimal import Decimal
from pathlib import Path
from typing import Annotated

import psycopg
from dotenv import dotenv_values
from fastapi import FastAPI, HTTPException, Request
from fastapi import Path as PathParam
from fastapi.routing import APIRoute
from psycopg.errors import NumericValueOutOfRange
from psycopg.rows import dict_row
from pydantic import BaseModel, BeforeValidator, Field


ROOT = Path(__file__).resolve().parent


class DecimalRequest(Request):
    async def json(self):
        def reject_constant(value: str):
            raise ValueError(f"{value} is not a JSON number")

        # Preserve numeric literals for Pydantic's Decimal validation.
        try:
            return json.loads(await self.body(), parse_float=str, parse_constant=reject_constant)
        except json.JSONDecodeError:
            raise
        except ValueError as exc:
            raise json.JSONDecodeError(str(exc), "", 0) from exc


class DecimalRoute(APIRoute):
    def get_route_handler(self):
        handler = super().get_route_handler()

        async def handle(request: Request):
            return await handler(DecimalRequest(request.scope, request.receive))

        return handle


class PaymentCreate(BaseModel):
    order_id: Annotated[int, Field(strict=True, gt=0)]
    amount: Annotated[Decimal, Field(gt=Decimal("0"), lt=Decimal("1000"))]


class Payment(BaseModel):
    order_id: int
    amount: Decimal
    status: str


def parse_path_order_id(value: str) -> int:
    if not value.isascii() or not value.isdecimal():
        raise ValueError("Order ID must consist of decimal digits")
    return int(value)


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


@asynccontextmanager
async def lifespan(app: FastAPI):
    with connect() as connection:
        connection.execute((ROOT / "schema.sql").read_text(encoding="utf-8"))
    yield


app = FastAPI(title="Backend QA Payment System", lifespan=lifespan)
app.router.route_class = DecimalRoute


@app.post(
    "/payments",
    status_code=201,
    responses={409: {"description": "Payment already exists"}},
)
def create_payment(payment: PaymentCreate) -> Payment:
    try:
        with connect() as connection:
            row = connection.execute(
                """
                INSERT INTO payments (order_id, amount)
                VALUES (%s, %s)
                ON CONFLICT (order_id) DO NOTHING
                RETURNING order_id, amount, status
                """,
                (payment.order_id, payment.amount),
            ).fetchone()
    except NumericValueOutOfRange as exc:
        raise HTTPException(422, "Amount exceeds PostgreSQL numeric precision") from exc

    if row is None:
        raise HTTPException(409, "Payment already exists for this order_id")
    return Payment.model_validate(row)


@app.get("/payments/{order_id}", responses={404: {"description": "Payment not found"}})
def get_payment(
    order_id: Annotated[int, PathParam(gt=0), BeforeValidator(parse_path_order_id)],
) -> Payment:
    with connect() as connection:
        row = connection.execute(
            "SELECT order_id, amount, status FROM payments WHERE order_id = %s",
            (order_id,),
        ).fetchone()

    if row is None:
        raise HTTPException(404, "Payment not found")
    return Payment.model_validate(row)
