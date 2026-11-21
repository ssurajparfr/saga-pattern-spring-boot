# Saga Pattern Implementation using Spring Boot and Kafka

See [the historical runtime dependency assessment](DEPENDENCY-ASSESSMENT.md)
for the earlier baseline, not current security evidence.

---

In this example project, you will be able to find an implementation of the Saga Pattern using Spring Boot and Kafka.

As you may know or not, in the distributed systems, the transactions are not so easy to achieve. Especially, when there are a lot of services involve it. In a monolith application, it's much easier to achieve such transactions but of course, using monolith application has its downsides which most of the organizations try to get rid of them.

// TODO
Add diagram.

In this example, we have basically implemented one of the popular use case from mostly the e-commerce domain which is called payment transactions.
So, basically, a user can add a product and then try to purchase it if everything is successful then the payment must be completed and stock of that product must be decreased and the order operation must be finished.

In this manner, we have 3 microservices -> `order-service`, `payment-service` and `inventory-service`.

Order-service uses PostgreSQL; inventory and payment each own a separate file-backed H2 database. The demo uses synthetic data only; it is not intended for real payment or customer data.

### Flow

---

We can define the flow of the request like below(A sequence diagram would be better here but for now, we will just put items).

1. Create an order request via Swagger UI -> http://localhost:8081/swagger-ui/index.html?configUrl=/v3/api-docs/swagger-config#/order-controller/createOrder
> Note: userId and productId values can be 0-9, because, in the services, we are generating some dummy data. Current orders can be listed with `GET /v1/order` (also via Swagger UI).

2. Once request has been placed then it will produce an event to `order-topic`.
3. `payment-service` and `inventory-service` listen that `order-topic` and based on the `order-status`(also for other conditions, like checking stock and checking user money), they try to process that event and produce the results with new status to `order-result-topic`.
4. `order-service` listens the `order-result-topic` and it decides the final result based on the status from those events(if everything is okay then it produces `COMPLETED` otherwise `ROLLBACK`). In both cases the final event is published back onto `order-topic` (keyed by `orderId`) so the participants can confirm their reservation or release it.
> Note: You may think that since `order-service` listens the `order-result-topic` and what if one of the other services sends `ACCEPT` and other with `REJECT` status. So, the `order-service` consumes that topic one by one and other services produces the event to that topic with `orderId` and this will guarantee that they will be in same partition always. You can check the implementation details.
5. Then `payment-service` and `inventory-service` will complete the process based on the new event with new status from the `order-service`.

### Run locally against Strimzi Kafka

The services are Java 21 / Spring Boot 4.1.2 applications. Build and test each
service independently (there is no root POM):

```sh
cd inventory-service && ./mvnw -q test
cd order-service && ./mvnw -q test
cd payment-service && ./mvnw -q test
```

Run each command from the repository root. Each service resolves Spring Boot
4.1.2 and Spring Framework 7.0.10 (including `spring-webmvc`), as measured by
running the following in each service directory:

```sh
./mvnw -B -ntp org.apache.maven.plugins:maven-dependency-plugin:3.8.1:tree -Dscope=runtime
```

Versions are managed by the Boot parent; order uses springdoc 3.0.2 for Swagger.
The generated API documentation is at http://localhost:8081/v3/api-docs.
Resolved versions alone do not establish an advisory outcome; use fresh
independent security evidence for that assessment.

The services connect to a Kafka broker at `kafka-host:31090` (see each
service's `application.properties`), overridable with
`SPRING_KAFKA_BOOTSTRAP_SERVERS`. Provide that connectivity yourself — e.g.
port-forward to your Strimzi broker and map the broker's advertised Kubernetes
hostname in `/etc/hosts`. No Kafka or ZooKeeper broker is started by this
project. Docker (or another Testcontainers-compatible runtime) is needed for order tests; application deployment to Kubernetes is not provided.

Start each service from its own directory:

```sh
./mvnw spring-boot:run
```

### Storage and restart

Provision an empty PostgreSQL 17 database and a user with permission to create
and alter tables in its schema. Supply connection details to order-service via
environment variables; do not commit credentials. For example, set
`ORDER_DB_URL` to `jdbc:postgresql://localhost:5432/orders`, and supply your
own `ORDER_DB_USER` and `ORDER_DB_PASSWORD` through your environment. Flyway
applies the versioned schema on first startup and leaves existing rows intact on
subsequent starts. Restart against the same database to retain orders and pending
publication intent and participant responses. Multiple order-service instances
can share the database; Flyway upgrades existing schemas without resetting rows.
Existing H2 order data and pre-upgrade in-memory responses are not migrated.

Inventory and payment remain on independent H2 files. Run each from its own
directory, using `INVENTORY_STORE_URL` (default `jdbc:h2:file:./data/inventory`)
and `PAYMENT_STORE_URL` (default `jdbc:h2:file:./data/payment`) as needed. On a
fresh store inventory seeds products 0–9 with 100 units and payment seeds users
0–9 with 100.00; restarts do not overwrite rows. Keep each URL and working
directory stable across restarts.

Order tests require a working Testcontainers-compatible container runtime and
access to the PostgreSQL 17 image. They run against a real PostgreSQL container
and do not skip if the runtime is missing. The suites use embedded or mocked
Kafka; no external broker is required for tests.

### Publication and failure visibility

Provide the broker and the `order-topic`, `order-result-topic`, and
`order-dead-letter-topic` topics. Use synthetic data only. The generated order
UUID is visible in `GET /v1/order` and is the event key and correlation in logs.

Each initial order, participant result (including rejection), and coordinator
final event is saved as publication intent in the same local database transaction
as its associated state change. Each service attempts delivery up to three times
per cycle, waiting up to five seconds for each Kafka acknowledgement. Logs identify
the correlation, attempt and acknowledged or pending outcome. Unacknowledged
intent stays in the local store: a recovery cycle starts one second after startup
and repeats 30 seconds after each cycle, in addition to dispatch after a new
intent. Order creation, participant processing and coordinator finalization trigger
delivery asynchronously after commit, so listener threads do not wait behind
a slow recovery. Each cycle selects at most 100 earliest-per-order intents;
its cursor rotates through the backlog so persistent failures do not starve
other orders. Later intents for an order wait for a subsequent cycle. An outbox
read failure is logged and left for recovery rather than retrying a committed
business transition. An unacknowledged order event blocks later events for that
order until a later cycle acknowledges it. Use the same store URL after restart.

Listeners make up to three attempts for processing failures. Invalid messages
are dead-lettered immediately; exhausted processing goes to the same topic.
Dead-letter records contain a safe recovered or generated UUID and an outcome,
not the original payload. The send must be acknowledged within five seconds.
A failed send is logged and stops the listener without committing that source
record; restore Kafka and restart the service to retry. A group without a
committed offset starts at the earliest retained record. Logs do not intentionally
include malformed payloads or exception contents.

Local transaction atomicity does not extend to Kafka. A crash or database failure
after Kafka acknowledges but before the outbox entry is removed can duplicate
delivery. A delayed duplicate of an earlier event can arrive after a later event.
Duplicate NEW deliveries can reserve inventory or payment again: participant
effects are not deduplicated or guaranteed exactly once. This is at-least-once
delivery, not full saga recovery. Historical lost responses, broader replay,
timeouts and retention cleanup are not provided.
