package io.github.ufukhalis.orderservice;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.ufukhalis.orderservice.consumer.KafkaConsumer;
import io.github.ufukhalis.orderservice.model.OrderDTO;
import io.github.ufukhalis.orderservice.repository.OrderRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;
import org.springframework.kafka.core.KafkaTemplate;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

class OrderPersistenceTest {
    @TempDir Path dir;

    @Test
    void orderAndCoordinatorUpdateSurviveContextRestart() throws Exception {
        String url = "jdbc:h2:file:" + dir.resolve("orders");
        ObjectMapper mapper = new ObjectMapper();
        @SuppressWarnings("unchecked") KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        try (var context = context(url)) {
            var repository = context.getBean(OrderRepository.class);
            var order = order("NEW", "order-service");
            repository.create(order);
            assertThatThrownBy(() -> repository.create(order)).isInstanceOf(IllegalStateException.class);
            new KafkaConsumer(kafka, repository, mapper).onOrderResultEventReceived(
                    mapper.writeValueAsString(order("ACCEPT", "inventory-service")));
            assertThat(repository.findById("11111111-1111-4111-8111-111111111111").getOrderStatus()).isEqualTo("WAITING");
        }
        try (var context = context(url)) {
            var repository = context.getBean(OrderRepository.class);
            assertThat(repository.findAll()).hasSize(1);
            assertThat(repository.findById("11111111-1111-4111-8111-111111111111").getProductPrice()).isEqualByComparingTo("10.01");
            assertThat(repository.findById("11111111-1111-4111-8111-111111111111").getOrderStatus()).isEqualTo("WAITING");
            new KafkaConsumer(kafka, repository, mapper).onOrderResultEventReceived(
                    mapper.writeValueAsString(order("REJECT", "payment-service")));
            assertThat(repository.findById("11111111-1111-4111-8111-111111111111").getOrderStatus()).isEqualTo("CANCELLED");
        }
    }

    private static AnnotationConfigApplicationContext context(String url) {
        var context = new AnnotationConfigApplicationContext();
        context.getEnvironment().getPropertySources().addFirst(new MapPropertySource("test", Map.of("order.store.url", url)));
        context.register(OrderRepository.class);
        context.refresh();
        return context;
    }

    private static OrderDTO order(String status, String source) {
        return new OrderDTO("11111111-1111-4111-8111-111111111111", "user", "product", 1, new BigDecimal("10.01"), status, source);
    }
}
