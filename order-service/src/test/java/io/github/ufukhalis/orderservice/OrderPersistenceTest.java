package io.github.ufukhalis.orderservice;

import tools.jackson.databind.ObjectMapper;
import io.github.ufukhalis.orderservice.consumer.KafkaConsumer;
import io.github.ufukhalis.orderservice.model.OrderDTO;
import io.github.ufukhalis.orderservice.repository.OrderRepository;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.kafka.core.KafkaTemplate;

import java.math.BigDecimal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

class OrderPersistenceTest {

    @Test
    void orderAndCoordinatorUpdateSurviveContextRestart() throws Exception {
        String schema = "test_" + java.util.UUID.randomUUID().toString().replace("-", "");
        ObjectMapper mapper = new ObjectMapper();
        @SuppressWarnings("unchecked") KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        try (var context = context(schema)) {
            var repository = context.getBean(OrderRepository.class);
            var order = order("NEW", "order-service");
            repository.createWithIntent(order, "order-topic", "{}");
            assertThatThrownBy(() -> repository.create(order)).isInstanceOf(IllegalStateException.class);
            new KafkaConsumer(kafka, repository, mapper).onOrderResultEventReceived(
                    mapper.writeValueAsString(order("ACCEPT", "inventory-service")));
            assertThat(repository.findById("11111111-1111-4111-8111-111111111111").getOrderStatus()).isEqualTo("WAITING");
        }
        try (var context = context(schema)) {
            var repository = context.getBean(OrderRepository.class);
            assertThat(repository.findAll()).hasSize(1);
            assertThat(repository.pendingIntents()).hasSize(1);
            assertThat(repository.pendingIntents().get(0).correlationId()).isEqualTo("11111111-1111-4111-8111-111111111111");
            assertThat(repository.findById("11111111-1111-4111-8111-111111111111").getProductPrice()).isEqualByComparingTo("10.01");
            assertThat(repository.findById("11111111-1111-4111-8111-111111111111").getOrderStatus()).isEqualTo("WAITING");
            new KafkaConsumer(kafka, repository, mapper).onOrderResultEventReceived(
                    mapper.writeValueAsString(order("REJECT", "payment-service")));
            assertThat(repository.findById("11111111-1111-4111-8111-111111111111").getOrderStatus()).isEqualTo("CANCELLED");
        }
    }

    private static AnnotationConfigApplicationContext context(String schema) {
        var context = new AnnotationConfigApplicationContext();
        context.registerBean(OrderRepository.class, () -> TestDatabase.repository(schema));
        context.refresh();
        return context;
    }

    private static OrderDTO order(String status, String source) {
        return new OrderDTO("11111111-1111-4111-8111-111111111111", "user", "product", 1, new BigDecimal("10.01"), status, source);
    }
}
