CREATE TABLE IF NOT EXISTS payments (
    order_id NUMERIC PRIMARY KEY CHECK (order_id > 0 AND order_id = trunc(order_id)
        AND order_id < 'Infinity'::numeric),
    amount NUMERIC NOT NULL CHECK (amount > 0 AND amount < 1000),
    status TEXT NOT NULL DEFAULT 'PENDING'
);
