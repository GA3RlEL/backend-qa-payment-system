# Backend QA Payment System

## Run locally

1. Use the existing `.env`. For a fresh checkout, copy `.env.example` to `.env` and set the PostgreSQL and RabbitMQ credentials. An existing Docker volume retains its initialized credentials.
2. Run these commands from the repository directory.

   ```sh
   docker compose up -d postgres rabbitmq
   python3 -m venv .venv
   .venv/bin/python -m pip install -r requirements.txt
   .venv/bin/python -m uvicorn main:app --host 127.0.0.1 --port 8000
   ```

Swagger UI is at [127.0.0.1:8000/docs](http://127.0.0.1:8000/docs), and the [RabbitMQ management UI](http://127.0.0.1:15672) uses the RabbitMQ credentials from `.env`. RabbitMQ uses the `/` virtual host by default. If you set `RABBITMQ_VHOST` to a custom value, create that virtual host and grant the configured user access first.

## PAY-002

`POST /payments` commits the new payment to PostgreSQL, then synchronously publishes a persistent JSON message through the default RabbitMQ exchange with the routing key `payments.created`. It declares the durable `payments.created` queue and returns `201` after the broker confirms a routed publish. Requests returning `409` or `422` do not publish an event.

```json
{
  "event_type": "payment.created",
  "order_id": 12345,
  "amount": 149.99,
  "status": "PENDING"
}
```

The event encodes `amount` as a JSON number at decimal precision. The PAY-001 HTTP response continues to encode it as a string.

### Publication failure

If the publish fails or confirmation cannot be obtained, the API logs the failure and returns `503`. The payment may already exist in PostgreSQL, and event delivery is not guaranteed. A confirmation can be lost even if RabbitMQ accepted the message. `GET /payments/{order_id}` can establish whether the payment exists. Repeating the `POST` for a committed payment returns `409` and does not republish the event.

The database commit and message publish are separate operations. A process failure between them can leave a payment without an event. There is no transactional outbox, automatic retry, or consumer in this iteration. Each new payment opens a RabbitMQ connection, and the HTTP request waits for the broker.
