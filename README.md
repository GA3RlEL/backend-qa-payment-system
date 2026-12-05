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

The database commit and message publish are separate operations. A process failure between them can leave a payment without an event. Producer publication has no transactional outbox or automatic retry. Each new payment opens a RabbitMQ connection, and the HTTP request waits for the broker.

## PAY-003 worker

The worker is a separate process. Starting Compose or FastAPI leaves it stopped. Keep it stopped when running the existing producer tests, which inspect and purge the source queue.

Start the application as described above so PostgreSQL has the `payments` table. Apply this RabbitMQ policy once per virtual host. Replace `/` with the configured `RABBITMQ_VHOST` if you use a custom virtual host.

```sh
docker compose exec -T rabbitmq rabbitmqctl set_policy \
  -p / --apply-to queues --priority 10 \
  payments-created-dlx '^payments\.created$' \
  '{"dead-letter-exchange":"","dead-letter-routing-key":"payments.created.dlq"}'
```

Then start the worker in a separate terminal.

```sh
.venv/bin/python -m worker
```

Stop it with Ctrl+C or send SIGTERM. The worker allows in-flight database work to finish during shutdown. RabbitMQ makes any remaining unacknowledged deliveries available again.

### RabbitMQ topology

| Queue | Routing |
|---|---|
| `payments.created` | Existing durable queue. The producer uses the default exchange and the routing key `payments.created`. |
| `payments.created.dlq` | Durable queue declared by the worker. RabbitMQ sends rejected messages through the default exchange with the routing key `payments.created.dlq`. |

The policy targets only the source queue. Both processes declare it with its existing arguments. If another policy already applies to that queue, combine its settings with the dead-letter settings before running the worker. The worker checks the effective routing through the local RabbitMQ management API before subscribing. The configured user needs management API access for that check as well as AMQP access to the queues.

### Processing and limits

The worker validates each event, locks the corresponding PostgreSQL row and checks its amount. It acknowledges a successful `PENDING` → `COMPLETED` commit or a duplicate with a matching amount and an already completed payment. With the worker running, a separate GET can observe `COMPLETED` as soon as processing finishes. The creation response still represents the initial `PENDING` payment.

Malformed events, unsupported event types, missing payments and mismatches go to the DLQ. Temporary database failures are requeued after two seconds, with one unacknowledged message at a time per worker. Retries have no attempt limit, and there is no automatic DLQ replay. A broker disconnect stops the worker and requires a restart. Dead-lettering on the existing classic queue uses RabbitMQ's default best-effort forwarding.
