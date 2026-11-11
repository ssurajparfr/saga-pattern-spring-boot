package io.github.ufukhalis.orderservice;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.ufukhalis.orderservice.model.OrderDTO;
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
import org.apache.kafka.clients.consumer.KafkaConsumer;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

// Observations of today's coordinator, not guarantees of correct saga behavior.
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
    private Consumer<String, String> output;
    private AdminClient admin;
    private String id;

    @BeforeEach
    void setUp() {
        ContainerTestUtils.waitForAssignment(registry.getListenerContainer("payment"), 1);
        Map<String, Object> properties = KafkaTestUtils.consumerProps(UUID.randomUUID().toString(), "false", broker);
        output = new KafkaConsumer<>(properties, new StringDeserializer(), new StringDeserializer());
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
    }

    @Test
    void duplicateAcceptCurrentlyCausesPrematureCompletion() throws Exception {
        deliver("ACCEPT", "inventory-service");
        state("WAITING");
        noOutput();
        deliver("ACCEPT", "inventory-service");
        state("COMPLETED");
        event("COMPLETED");
        noOutput();
    }

    @Test
    void duplicateAfterCompletionIsCurrentlyIgnored() throws Exception {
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
    void rejectAfterOtherParticipantAcceptCurrentlyCancelsAndEmitsRollback() throws Exception {
        deliver("ACCEPT", "inventory-service");
        state("WAITING");
        noOutput();
        deliver("REJECT", "payment-service");
        state("CANCELLED");
        event("ROLLBACK");
        noOutput();
    }
}
