# PAY-002 - Payment Created Event

## Test Cases

### PAY-002-TC01 - Verify payment created event for valid payment

**Preconditions:**

- FastAPI, PostgreSQL and RabbitMQ are running.
- Valid `order_id` and `amount`.
- Provided `order_id` does not exist in the database.
- No other producers or consumers are affecting the queue.

**Steps:**

1. Check the initial number of messages in the `payments.created` queue (if it exists).
2. Send a POST request to `/payments` using a valid request body.
3. VERIFY that the response status code is 201.
4. VERIFY that exactly one new record with the correct `order_id`, `amount` and `PENDING` status exists in the database.
5. VERIFY that exactly one new message is published to the `payments.created` queue.
6. VERIFY that the message content matches the event contract:
    - `event_type` equals `payment.created`.
    - `order_id` matches the request.
    - `amount` matches the request and is a JSON number.
    - `status` equals `PENDING`.

### PAY-002-TC02 - Verify no payment created event is published for a duplicate payment

**Preconditions:**

- FastAPI, PostgreSQL and RabbitMQ are running.
- Valid `order_id` and `amount`.
- Provided `order_id` does exist in the database.
- No other producers or consumers are affecting the queue.

**Steps:**

1. Check the initial number of messages in the `payments.created` queue (if it exists).
2. Send a POST request to `/payments` using a valid request body.
3. VERIFY that the response status code is 409.
4. VERIFY that no new message is published to `payments.created` queue

### PAY-002-TC03 - Verify no payment created event is published for an invalid payment request

**Preconditions:**

- FastAPI, PostgreSQL and RabbitMQ are running.
- Invalid `order_id` or `amount`.
- Provided `order_id` does not exist in the database.
- No other producers or consumers are affecting the queue.

**Steps:**

1. Check the initial number of messages in the `payments.created` queue (if it exists).
2. Send a POST request to `/payments` using a invalid request body.
3. VERIFY that the response status code is 422.
4. VERIFY that no new message is published to `payments.created` queue
