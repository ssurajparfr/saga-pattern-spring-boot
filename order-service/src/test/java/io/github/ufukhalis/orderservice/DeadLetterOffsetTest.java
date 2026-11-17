package io.github.ufukhalis.orderservice;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.ContainerTestUtils;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@SpringBootTest(properties = {"spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}", "spring.kafka.listener.auto-startup=true", "spring.kafka.consumer.auto-offset-reset=earliest", "order.store.url=jdbc:h2:mem:offset-test;DB_CLOSE_DELAY=-1"})
@EmbeddedKafka(partitions = 1, topics = {"order-result-topic"})
class DeadLetterOffsetTest {
    @Autowired EmbeddedKafkaBroker broker;
    @Autowired KafkaListenerEndpointRegistry registry;
    @MockitoBean KafkaTemplate<String, String> deadLetters;

    @Test void failureStopsContainerWithoutCommittingFailedSource() throws Exception {
        var container = registry.getListenerContainer("payment");
        ContainerTestUtils.waitForAssignment(container, 1);
        var props = KafkaTestUtils.producerProps(broker);
        props.put("key.serializer", org.apache.kafka.common.serialization.StringSerializer.class);
        props.put("value.serializer", org.apache.kafka.common.serialization.StringSerializer.class);
        var factory = new DefaultKafkaProducerFactory<String, String>(props);
        var producer = new KafkaTemplate<String, String>(factory);
        try (var admin = AdminClient.create(Map.of("bootstrap.servers", broker.getBrokersAsString()))) {
            doThrow(new IllegalStateException("secret")).when(deadLetters).send(anyString(), anyString(), anyString());
            long offset = producer.send("order-result-topic", "key", "{secret-invalid").get(10, TimeUnit.SECONDS).getRecordMetadata().offset();
            await().atMost(Duration.ofSeconds(15)).until(() -> !container.isRunning());
            var partition = new TopicPartition("order-result-topic", 0);
            var committed = admin.listConsumerGroupOffsets("order-service").partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS).get(partition);
            assertThat(committed == null || committed.offset() <= offset).isTrue();

            doReturn(CompletableFuture.failedFuture(new IllegalStateException("secret"))).when(deadLetters).send(anyString(), anyString(), anyString());
            container.start();
            await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> verify(deadLetters, times(2)).send(anyString(), anyString(), anyString()));
            await().atMost(Duration.ofSeconds(15)).until(() -> !container.isRunning());
            committed = admin.listConsumerGroupOffsets("order-service").partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS).get(partition);
            assertThat(committed == null || committed.offset() <= offset).isTrue();
        } finally {
            container.stop();
            factory.destroy();
        }
    }
}
