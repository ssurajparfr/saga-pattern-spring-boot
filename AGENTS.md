# saga-pattern-spring-boot

Saga-pattern demo: three Spring Boot microservices coordinated via Kafka.

## Layout

```
inventory-service/   independent Maven Spring Boot project (Java 21)
order-service/       independent Maven Spring Boot project (Java 21)
payment-service/     independent Maven Spring Boot project (Java 21)
```

There is **no root POM** — each service is built and tested independently.
Each service has its own Maven wrapper (`mvnw`); Java 21 is the default JDK
on this machine.

All three services use Spring Boot 4.1.2 and resolve Spring Framework 7.0.10;
see README.md for the reproducible runtime dependency-tree command.

## Build & test

Run from the repository root:

```sh
cd inventory-service && ./mvnw -q test
cd order-service && ./mvnw -q test
cd payment-service && ./mvnw -q test
```

The suites use embedded Kafka for listener-offset tests. The order suite also
characterizes the real coordinator with simulated participant events; that test
does not exercise real participant reservations. No external broker is required.

The order suite requires a working Testcontainers-compatible container runtime
and access to the PostgreSQL 17 image; it does not silently skip without them.

These three commands are the registered factory `test_commands` for the
`saga` alias and run on every review round. They require no running Kafka
(test wiring should remain self-contained and deterministic).

## Conventions

- Plain Java (no Kotlin), packages under `io.github.ufukhalis.<service>`.
- Configuration lives in each service's `src/main/resources/application.properties`.
- Do not commit build output (`target/` is gitignored) or IDE files.
- Never push; factory jobs merge through the hub's merge gate.

## Price input contract

Prices are JSON numbers from 0.01 through 9999999999.99 inclusive, with parsed
scale at most two. Inputs are never rounded. Invalid order prices return HTTP
400 without saving or publishing; participants reject malformed, incomplete,
or invalid-price events without state changes or result publication.

## Local storage and restart

Provision an empty PostgreSQL 17 database for order-service and a user allowed
to create and alter schema tables. Set `ORDER_DB_URL` (for example,
`jdbc:postgresql://localhost:5432/orders`), `ORDER_DB_USER`, and
`ORDER_DB_PASSWORD` externally; do not commit credentials. Flyway applies the
versioned fresh schema, and restarting against the same database retains orders
and pending intents without resetting rows. Old H2 order data is not migrated.
Multiple order-service instances can share the same PostgreSQL database. Flyway
upgrades the existing schema without resetting orders or pending intents; prior
in-memory responses cannot be reconstructed.

Inventory and payment retain separate H2 files. Run `./mvnw spring-boot:run`
in each service directory with Kafka available as described in README.md. Their
default URLs are `jdbc:h2:file:./data/inventory` and `jdbc:h2:file:./data/payment`;
override with `INVENTORY_STORE_URL` and `PAYMENT_STORE_URL`, respectively. Keep
the same URL and working directory on restart. Fresh inventory stores seed
products 0–9 with 100 units; fresh payment stores seed users 0–9 with 100.00.
Existing rows are not reset. Order tests require a working container runtime and
PostgreSQL 17 image access; the independent suites use isolated stores.

Publication intent is stored in the same local transaction as each initial,
participant-result, or coordinator-final event transition. Each dispatcher runs
up to three attempts per cycle, waits up to five seconds for each broker result,
and retains unacknowledged intent. It starts one second after startup and repeats
30 seconds after each cycle, as well as dispatching after new intent. Logs show
safe order UUID, attempt, acknowledgement or pending/exhausted outcome. Retained
intent is retried automatically; outbox read failures are logged without retrying
the committed transition. Order creation, participants and coordinator finalization
request dispatch asynchronously. Each cycle selects at most 100 earliest-per-order
intents and rotates through the backlog; later intents for an order wait for a
subsequent cycle. An unacknowledged order event blocks later events for that
order. Participant responses survive coordinator restarts. Kafka acknowledgement
and database removal are not atomic: a crash or database failure can cause
at-least-once delivery and a delayed duplicate of an earlier event even after a
later event. Duplicate NEW deliveries can reserve inventory or payment again;
participant effects are not deduplicated or guaranteed exactly once. Historical
responses lost before upgrade, full replay, timeouts and retention are not provided.

Listeners make up to three processing attempts, then publish a safe correlation
ID and outcome to `order-dead-letter-topic`; malformed events go there directly.
Dead-letter sends must be acknowledged within five seconds. On failure the
listener stops rather than committing that source record; restore Kafka and
restart the service to retry. When a group has no committed offset, consumers
start at the earliest retained record. Logs never intentionally include invalid payloads
or exception contents. Provide Kafka and the three topics (`order-topic`,
`order-result-topic`, `order-dead-letter-topic`) before running the demo. Use
synthetic data only; this is not production payment infrastructure.
