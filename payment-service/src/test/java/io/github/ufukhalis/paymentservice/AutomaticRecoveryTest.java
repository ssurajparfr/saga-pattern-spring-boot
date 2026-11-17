package io.github.ufukhalis.paymentservice;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.ufukhalis.paymentservice.repository.PaymentRepository;
import io.github.ufukhalis.paymentservice.service.PaymentService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.EnableScheduling;
import java.nio.file.Path;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class AutomaticRecoveryTest {
    @Configuration @EnableScheduling static class Scheduling { }
    @Test void restartSchedulesRetainedIntent(@TempDir Path directory) throws Exception {
        String url = "jdbc:h2:file:" + directory.resolve("store");
        var before = new PaymentRepository(url);
        String id = UUID.randomUUID().toString();
        before.reserveWithIntent("1", new java.math.BigDecimal("1.00"), id, "order-result-topic", accepted -> "{}");
        @SuppressWarnings("unchecked") KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        var latch = new CountDownLatch(1);
        when(kafka.send("order-result-topic", id, "{}")).thenAnswer(call -> {
            latch.countDown(); return CompletableFuture.completedFuture(null);
        });
        var reopened = new PaymentRepository(url);
        try (var context = new AnnotationConfigApplicationContext()) {
            context.register(Scheduling.class);
            context.registerBean(PaymentService.class, () -> new PaymentService(kafka, new ObjectMapper(), reopened));
            context.refresh();
            assertTrue(latch.await(10, TimeUnit.SECONDS));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (!reopened.pendingIntents().isEmpty() && System.nanoTime() < deadline) Thread.sleep(20);
            assertTrue(reopened.pendingIntents().isEmpty());
        }
    }
}
