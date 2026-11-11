package io.github.ufukhalis.orderservice;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.ufukhalis.orderservice.model.OrderDTO;
import io.github.ufukhalis.orderservice.consumer.KafkaConsumer;
import io.github.ufukhalis.orderservice.repository.OrderRepository;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.ContainerTestUtils;
import org.springframework.kafka.test.utils.KafkaTestUtils;


import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

// Synthetic events exercise per-participant coordinator semantics.
// Participant events are synthetic; no inventory or payment reservation is exercised.
@SpringBootTest(properties = "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}")
@EmbeddedKafka(partitions = 1, topics = {"order-topic", "order-result-topic"})
class KafkaCoordinatorCharacterizationTest {
    private static final TopicPartition INPUT = new TopicPartition("order-result-topic", 0);
    private static final TopicPartition OUTPUT = new TopicPartition("order-topic", 0);

    @Autowired EmbeddedKafkaBroker broker;
    @Autowired KafkaListenerEndpointRegistry registry;
    @Autowired KafkaTemplate<String, String> template;
    @Autowired OrderRepository repository;
    @Autowired ObjectMapper mapper;
    @Autowired KafkaConsumer coordinator;
    private Consumer<String, String> output;
    private AdminClient admin;
    private String id;

    @BeforeEach
    void setUp() {
        ContainerTestUtils.waitForAssignment(registry.getListenerContainer("payment"), 1);
        Map<String, Object> properties = KafkaTestUtils.consumerProps(UUID.randomUUID().toString(), "false", broker);
        output = new org.apache.kafka.clients.consumer.KafkaConsumer<>(properties, new StringDeserializer(), new StringDeserializer());
        output.assign(List.of(OUTPUT));
        output.seekToEnd(List.of(OUTPUT));
        output.position(OUTPUT);
        admin = AdminClient.create(Map.of("bootstrap.servers", broker.getBrokersAsString()));
        id = UUID.randomUUID().toString();
        repository.save(order("NEW", "order-service"));
        assertThat(repository.findById(id).getOrderStatus()).isEqualTo("NEW");
    }

    @AfterEach
    void tearDown() {
        if (output != null) output.close();
        if (admin != null) admin.close();
    }

    private OrderDTO order(String status, String source) {
        return new OrderDTO(id, "user", "product", 1, new BigDecimal("10.00"), status, source);
    }

    // A committed input offset proves the listener returned, even when state is unchanged.
    private void deliver(String status, String source) throws Exception {
        SendResult<String, String> sent = template.send("order-result-topic", id,
                mapper.writeValueAsString(order(status, source))).get(10, TimeUnit.SECONDS);
        long offset = sent.getRecordMetadata().offset();
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
            var offsets = admin.listConsumerGroupOffsets("order-service").partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS);
            assertThat(offsets.get(INPUT)).isNotNull();
            assertThat(offsets.get(INPUT).offset()).isGreaterThan(offset);
        });
    }

    private void state(String expected) {
        assertThat(repository.findById(id).getOrderStatus()).isEqualTo(expected);
    }

    private void noOutput() {
        assertThat(output.poll(Duration.ofMillis(600)).count()).isZero();
    }

    private void event(String status) throws Exception {
        ConsumerRecord<String, String> record = KafkaTestUtils.getSingleRecord(output, "order-topic", Duration.ofSeconds(10));
        assertThat(record.key()).isEqualTo(id);
        OrderDTO payload = mapper.readValue(record.value(), OrderDTO.class);
        assertThat(payload.getOrderId()).isEqualTo(id);
        assertThat(payload.getOrderStatus()).isEqualTo(status);
        assertThat(payload.getUserId()).isEqualTo("user");
        assertThat(payload.getProductId()).isEqualTo("product");
        assertThat(payload.getProductCount()).isEqualTo(1);
        assertThat(payload.getProductPrice()).isEqualByComparingTo("10.00");
        assertThat(payload.getSourceService()).isIn("inventory-service", "payment-service");
    }

    @Test
    void duplicateAcceptRequiresTheOtherParticipantInEitherOrder() throws Exception {
        for (String first : List.of("inventory-service", "payment-service")) {
            id = UUID.randomUUID().toString();
            repository.save(order("NEW", "order-service"));
            String second = first.equals("inventory-service") ? "payment-service" : "inventory-service";
            deliver("ACCEPT", first);
            deliver("ACCEPT", first);
            state("WAITING");
            assertThat(coordinator.responsesFor(id)).containsExactlyEntriesOf(Map.of(first, "ACCEPT"));
            noOutput();
            deliver("ACCEPT", second);
            state("COMPLETED");
            assertThat(coordinator.responsesFor(id)).hasSize(2);
            event("COMPLETED");
            noOutput();
        }
    }

    @Test
    void duplicateAfterCompletionIsIgnored() throws Exception {
        deliver("ACCEPT", "inventory-service");
        state("WAITING");
        noOutput();
        deliver("ACCEPT", "payment-service");
        state("COMPLETED");
        event("COMPLETED");
        deliver("ACCEPT", "payment-service");
        state("COMPLETED");
        noOutput();
    }

    @Test
    void rejectAfterOtherParticipantAcceptCancelsAndEmitsRollback() throws Exception {
        deliver("ACCEPT", "inventory-service");
        state("WAITING");
        noOutput();
        deliver("REJECT", "payment-service");
        state("CANCELLED");
        event("ROLLBACK");
        noOutput();
    }
    @Test
    void rejectionAndLateResultsRespectFirstResponse() throws Exception {
        for (String rejecter : List.of("inventory-service", "payment-service")) {
            for (boolean waiting : List.of(false, true)) {
                id = UUID.randomUUID().toString();
                repository.save(order("NEW", "order-service"));
                String other = rejecter.equals("inventory-service") ? "payment-service" : "inventory-service";
                if (waiting) {
                    deliver("ACCEPT", other);
                    deliver("REJECT", other);
                    state("WAITING");
                }
                deliver("REJECT", rejecter);
                state("CANCELLED");
                event("ROLLBACK");
                Map<String, String> before = coordinator.responsesFor(id);
                deliver("REJECT", rejecter);
                deliver("ACCEPT", other);
                deliver("ACCEPT", rejecter);
                state("CANCELLED");
                assertThat(coordinator.responsesFor(id)).isEqualTo(before);
                noOutput();
            }
        }
    }

    @Test
    void unknownAndInterleavedOrdersStayIsolated() throws Exception {
        String first = id;
        deliver("ACCEPT", "inventory-service");
        deliver("REJECT", "unknown-service");
        deliver("ACCEPT", "unknown-service");
        assertThat(coordinator.responsesFor(id)).containsExactlyEntriesOf(Map.of("inventory-service", "ACCEPT"));
        id = UUID.randomUUID().toString();
        deliver("ACCEPT", "payment-service");
        deliver("REJECT", "payment-service");
        assertThat(coordinator.responsesFor(id)).isEmpty();
        String second = id;
        repository.save(order("NEW", "order-service"));
        deliver("ACCEPT", "payment-service");
        state("WAITING");
        id = first;
        state("WAITING");
        deliver("ACCEPT", "payment-service");
        event("COMPLETED");
        id = second;
        deliver("ACCEPT", "inventory-service");
        event("COMPLETED");
        deliver("REJECT", "inventory-service");
        deliver("REJECT", "payment-service");
        state("COMPLETED");
        assertThat(coordinator.responsesFor(id)).hasSize(2);
        noOutput();
    }
}
