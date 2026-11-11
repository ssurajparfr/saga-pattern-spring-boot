# saga-pattern-spring-boot

Saga-pattern demo: three Spring Boot microservices coordinated via Kafka.

## Layout

```
inventory-service/   independent Maven Spring Boot project (Java 21)
order-service/       independent Maven Spring Boot project (Java 21)
payment-service/     independent Maven Spring Boot project (Java 21)
run.sh               local orchestration script (Kafka port-forward + all services)
```

There is **no root POM** — each service is built and tested independently.
Each service has its own Maven wrapper (`mvnw`); Java 21 is required
(default JDK on this machine; `run.sh` also pins `JAVA_HOME` to Java 21).

## Build & test

Run from the repository root:

```sh
cd inventory-service && ./mvnw -q test
cd order-service && ./mvnw -q test
cd payment-service && ./mvnw -q test
```

These three commands are the registered factory `test_commands` for the
`saga` alias and run on every review round. They require no running Kafka
(the test contexts are mocked/sliced; changes to test wiring should keep
them self-contained and deterministic).

## Conventions

- Plain Java (no Kotlin), packages under `io.github.ufukhalis.<service>`.
- Configuration lives in each service's `src/main/resources/application.properties`.
- Do not commit build output (`target/` is gitignored) or IDE files.
- Never push; factory jobs merge through the hub's merge gate.
