CREATE TABLE participant_responses (
    order_id VARCHAR NOT NULL REFERENCES orders(order_id),
    participant VARCHAR NOT NULL,
    response VARCHAR NOT NULL,
    PRIMARY KEY (order_id, participant),
    CHECK (participant IN ('inventory-service', 'payment-service')),
    CHECK (response IN ('ACCEPT', 'REJECT'))
);
