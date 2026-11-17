package io.github.ufukhalis.paymentservice;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.ufukhalis.paymentservice.consumer.KafkaConsumer;
import io.github.ufukhalis.paymentservice.consumer.DeadLetterHandler;
import io.github.ufukhalis.paymentservice.repository.PaymentRepository;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.Path;
import java.sql.DriverManager;
import io.github.ufukhalis.paymentservice.service.PaymentService;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import java.math.BigDecimal;
import static org.mockito.Mockito.*;
import static org.junit.jupiter.api.Assertions.*;

class DecimalWorkflowTest {
    @TempDir Path directory;
    @Test void confirmationChecksUnknownUserEvenForOtherStatuses() throws Exception {
        var kafka = mock(KafkaTemplate.class);
        var mapper = new ObjectMapper();
        var service = new PaymentService(kafka, mapper, new PaymentRepository("jdbc:h2:file:" + directory.resolve("payment")));
        var order = mapper.readValue("{\"userId\":\"missing\",\"orderStatus\":\"ACCEPT\"}", io.github.ufukhalis.paymentservice.model.OrderDTO.class);
        assertThrows(IllegalArgumentException.class, () -> service.completePayment(order));
        order.setUserId("0");
        assertDoesNotThrow(() -> service.completePayment(order));
        verifyNoInteractions(kafka);
    }
    @Test void participantResultRetainsImmediateAndAsyncFailures() {
        String url = "jdbc:h2:file:" + directory.resolve("failed-result");
        KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        when(kafka.send(anyString(), anyString(), anyString()))
                .thenThrow(new IllegalStateException("immediate"))
                .thenReturn(java.util.concurrent.CompletableFuture.failedFuture(new IllegalStateException("async")))
                .thenReturn(java.util.concurrent.CompletableFuture.failedFuture(new IllegalStateException("async")));
        var mapper = new ObjectMapper();
        var repository = new PaymentRepository(url);
        var service = new PaymentService(kafka, mapper, repository);
        var consumer = new KafkaConsumer(service, mapper, new DeadLetterHandler(kafka, mapper));
        consumer.onOrderEventReceived("{\"orderId\":\"11111111-1111-4111-8111-111111111111\",\"userId\":\"0\",\"productId\":\"0\",\"productCount\":1,\"productPrice\":1.00,\"orderStatus\":\"NEW\",\"sourceService\":\"order-service\"}");
        assertEquals(1, repository.pendingIntents().size());
        assertEquals("11111111-1111-4111-8111-111111111111", repository.pendingIntents().get(0).correlationId());
        verify(kafka, timeout(5000).times(3)).send(eq("order-result-topic"), anyString(), anyString());
        doReturn(java.util.concurrent.CompletableFuture.completedFuture(null)).when(kafka).send(anyString(), anyString(), anyString());
        service.recoverPending();
        assertTrue(repository.pendingIntents().isEmpty());
    }
    @Test void committedReservationIsNotRetriedWhenOutboxReadFails() throws Exception {
        String url = "jdbc:h2:file:" + directory.resolve("read-failure");
        var repository = spy(new PaymentRepository(url));
        doThrow(new IllegalStateException("private details")).doCallRealMethod().when(repository).pendingBatch(anyLong(), anyInt());
        KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        var mapper = new ObjectMapper();
        var service = new PaymentService(kafka, mapper, repository);
        var consumer = new KafkaConsumer(service, mapper, new DeadLetterHandler(kafka, mapper));
        consumer.onOrderEventReceived("{\"orderId\":\"11111111-1111-4111-8111-111111111111\",\"userId\":\"0\",\"productId\":\"0\",\"productCount\":1,\"productPrice\":1.00,\"orderStatus\":\"NEW\",\"sourceService\":\"order-service\"}");
        verify(repository, timeout(5000)).pendingBatch(anyLong(), anyInt());
        verify(repository, times(1)).reserveWithIntent(anyString(), any(), anyString(), anyString(), any());
        assertEquals(1, repository.pendingIntents().size());
        verifyNoInteractions(kafka);
        assertEquals(new BigDecimal("1.00"), amount(url, "reserved"));
        when(kafka.send(anyString(), anyString(), anyString())).thenReturn(java.util.concurrent.CompletableFuture.completedFuture(null));
        service.recoverPending();
        assertTrue(repository.pendingIntents().isEmpty());
    }
    @Test void reservationRollbackAndCompletion() throws Exception {
        KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        when(kafka.send(anyString(), anyString(), anyString())).thenReturn(java.util.concurrent.CompletableFuture.completedFuture(null));
        var mapper = new ObjectMapper();
        String url = "jdbc:h2:file:" + directory.resolve("payment");
        var service = new PaymentService(kafka, mapper, new PaymentRepository(url));
        var consumer = new KafkaConsumer(service, mapper, new DeadLetterHandler(kafka, mapper));
        String event = "{\"orderId\":\"11111111-1111-4111-8111-111111111111\",\"userId\":\"0\",\"productId\":\"0\",\"productCount\":1,\"productPrice\":0.10,\"orderStatus\":\"NEW\",\"sourceService\":\"order-service\"}";
        consumer.onOrderEventReceived(event);
        assertEquals(new BigDecimal("99.90"), amount(url, "available"));
        assertEquals(new BigDecimal("0.10"), amount(url, "reserved"));
        var sent = org.mockito.ArgumentCaptor.forClass(String.class);
        verify(kafka, timeout(5000)).send(eq("order-result-topic"), eq("11111111-1111-4111-8111-111111111111"), sent.capture());
        assertTrue(mapper.readTree(sent.getValue()).get("productPrice").isNumber());
        assertEquals("11111111-1111-4111-8111-111111111111", mapper.readTree(sent.getValue()).get("orderId").asText());
        assertEquals("ACCEPT", mapper.readTree(sent.getValue()).get("orderStatus").asText());
        consumer.onOrderEventReceived(event.replace("NEW", "ROLLBACK"));
        assertEquals(new BigDecimal("100.00"), amount(url, "available"));
        assertEquals(0, amount(url, "reserved").signum());
        consumer.onOrderEventReceived(event);
        consumer.onOrderEventReceived(event.replace("NEW", "COMPLETED"));
        assertEquals(new BigDecimal("99.90"), amount(url, "available"));
        assertEquals(0, amount(url, "reserved").signum());
        clearInvocations(kafka);
        consumer.onOrderEventReceived(event.replace("0.10", "1e1000000000"));
        assertEquals(new BigDecimal("99.90"), amount(url, "available"));
        verify(kafka).send(eq("order-dead-letter-topic"), eq("11111111-1111-4111-8111-111111111111"), anyString());
    }
    private BigDecimal amount(String url, String column) throws Exception {
        try (var c = DriverManager.getConnection(url, "sa", ""); var s = c.createStatement(); var r = s.executeQuery("SELECT " + column + " FROM payments WHERE user_id = '0'")) {
            assertTrue(r.next());
            return r.getBigDecimal(1);
        }
    }
}
