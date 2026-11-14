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

## Build & test

Run from the repository root:

```sh
cd inventory-service && ./mvnw -q test
cd order-service && ./mvnw -q test
cd payment-service && ./mvnw -q test
```

The order-service suite uses an embedded Kafka broker to characterize the real
coordinator with simulated participant events; it does not test real reservations.
No external Kafka broker is required.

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

Each service owns a separate H2 file. Run `./mvnw spring-boot:run` in each
service directory with Kafka available as described in README.md. The default
URLs are `jdbc:h2:file:./data/orders`, `jdbc:h2:file:./data/inventory`, and
`jdbc:h2:file:./data/payment`, respectively; override them with
`ORDER_STORE_URL`, `INVENTORY_STORE_URL`, and `PAYMENT_STORE_URL`. Keep the
same URL and working directory on restart. Fresh inventory stores seed products
0–9 with 100 units; fresh payment stores seed users 0–9 with 100.00. Existing
rows are not reset. The independent test commands above use isolated stores.

Only local committed state is durable: coordinator response aggregation is
in memory, and neither full saga recovery nor atomic database/Kafka publication,
replay, deduplication or exactly-once delivery is guaranteed. Synthetic data only.
