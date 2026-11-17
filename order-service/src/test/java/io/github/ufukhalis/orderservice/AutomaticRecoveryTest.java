package io.github.ufukhalis.orderservice;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.ufukhalis.orderservice.model.OrderDTO;
import io.github.ufukhalis.orderservice.repository.OrderRepository;
import io.github.ufukhalis.orderservice.service.OrderService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.EnableScheduling;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class AutomaticRecoveryTest {
    @Configuration
    @EnableScheduling
    static class Scheduling { }

    @Test
    void restartSchedulesRetainedIntent(@TempDir Path directory) throws Exception {
        String url = "jdbc:h2:file:" + directory.resolve("orders");
        var before = new OrderRepository(url);
        String id = UUID.randomUUID().toString();
        before.createWithIntent(new OrderDTO(id, "1", "2", 1, new BigDecimal("1.00"),
                "NEW", "order-service"), "order-topic", "{}");
        @SuppressWarnings("unchecked") KafkaTemplate<String, String> template = mock(KafkaTemplate.class);
        CountDownLatch sent = new CountDownLatch(1);
        when(template.send(eq("order-topic"), eq(id), eq("{}"))).thenAnswer(call -> {
            sent.countDown();
            return CompletableFuture.completedFuture(null);
        });
        var reopened = new OrderRepository(url);
        try (var context = new AnnotationConfigApplicationContext()) {
            context.register(Scheduling.class);
            context.registerBean(OrderService.class, () -> new OrderService(reopened, template, new ObjectMapper()));
            context.refresh();
            assertTrue(sent.await(10, TimeUnit.SECONDS));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (!reopened.pendingIntents().isEmpty() && System.nanoTime() < deadline) Thread.sleep(20);
            assertTrue(reopened.pendingIntents().isEmpty());
        }
    }
}
