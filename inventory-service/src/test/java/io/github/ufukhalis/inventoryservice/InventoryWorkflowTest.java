package io.github.ufukhalis.inventoryservice;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.ufukhalis.inventoryservice.consumer.KafkaConsumer;
import io.github.ufukhalis.inventoryservice.consumer.DeadLetterHandler;
import io.github.ufukhalis.inventoryservice.repository.InventoryRepository;
import io.github.ufukhalis.inventoryservice.service.InventoryService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.kafka.core.KafkaTemplate;
import java.nio.file.Path;
import java.sql.DriverManager;
import static org.mockito.Mockito.*;
import static org.junit.jupiter.api.Assertions.*;

class InventoryWorkflowTest {
    @TempDir Path directory;
    @Test void confirmationChecksUnknownProductEvenForOtherStatuses() throws Exception {
        var kafka = mock(KafkaTemplate.class);
        var mapper = new ObjectMapper();
        var service = new InventoryService(kafka, mapper, new InventoryRepository("jdbc:h2:file:" + directory.resolve("inventory")));
        var order = mapper.readValue("{\"productId\":\"missing\",\"orderStatus\":\"ACCEPT\"}", io.github.ufukhalis.inventoryservice.model.OrderDTO.class);
        assertThrows(IllegalArgumentException.class, () -> service.confirmInventory(order));
        order.setProductId("0");
        assertDoesNotThrow(() -> service.confirmInventory(order));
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
        var repository = new InventoryRepository(url);
        var service = new InventoryService(kafka, mapper, repository);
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
        var repository = spy(new InventoryRepository(url));
        doThrow(new IllegalStateException("private details")).doCallRealMethod().when(repository).pendingBatch(anyLong(), anyInt());
        KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        var mapper = new ObjectMapper();
        var service = new InventoryService(kafka, mapper, repository);
        var consumer = new KafkaConsumer(service, mapper, new DeadLetterHandler(kafka, mapper));
        consumer.onOrderEventReceived("{\"orderId\":\"11111111-1111-4111-8111-111111111111\",\"userId\":\"0\",\"productId\":\"0\",\"productCount\":1,\"productPrice\":1.00,\"orderStatus\":\"NEW\",\"sourceService\":\"order-service\"}");
        verify(repository, timeout(5000)).pendingBatch(anyLong(), anyInt());
        verify(repository, times(1)).reserveWithIntent(anyString(), anyInt(), anyString(), anyString(), any());
        assertEquals(1, repository.pendingIntents().size());
        verifyNoInteractions(kafka);
        try (var c = DriverManager.getConnection(url, "sa", ""); var st = c.createStatement(); var rows = st.executeQuery("SELECT reserved FROM inventory WHERE product_id = '0'")) { assertTrue(rows.next()); assertEquals(1, rows.getInt(1)); }
        when(kafka.send(anyString(), anyString(), anyString())).thenReturn(java.util.concurrent.CompletableFuture.completedFuture(null));
        service.recoverPending();
        assertTrue(repository.pendingIntents().isEmpty());
    }
    @Test void reservationConfirmationAndRestart() throws Exception {
        String url = "jdbc:h2:file:" + directory.resolve("inventory");
        KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        when(kafka.send(anyString(), anyString(), anyString())).thenReturn(java.util.concurrent.CompletableFuture.completedFuture(null));
        var mapper = new ObjectMapper();
        var service = new InventoryService(kafka, mapper, new InventoryRepository(url));
        var consumer = new KafkaConsumer(service, mapper, new DeadLetterHandler(kafka, mapper));
        String event = "{\"orderId\":\"11111111-1111-4111-8111-111111111111\",\"userId\":\"0\",\"productId\":\"0\",\"productCount\":1,\"productPrice\":0.10,\"orderStatus\":\"NEW\",\"sourceService\":\"order-service\"}";
        consumer.onOrderEventReceived(event);
        var sent = org.mockito.ArgumentCaptor.forClass(String.class);
        verify(kafka, timeout(5000)).send(eq("order-result-topic"), eq("11111111-1111-4111-8111-111111111111"), sent.capture());
        assertTrue(mapper.readTree(sent.getValue()).get("productPrice").isNumber());
        assertEquals("11111111-1111-4111-8111-111111111111", mapper.readTree(sent.getValue()).get("orderId").asText());
        assertEquals("ACCEPT", mapper.readTree(sent.getValue()).get("orderStatus").asText());
        var reopened = new InventoryRepository(url);
        try (var connection = DriverManager.getConnection(url, "sa", ""); var statement = connection.createStatement(); var rows = statement.executeQuery("SELECT available, reserved FROM inventory WHERE product_id = '0'")) {
            assertTrue(rows.next()); assertEquals(99, rows.getInt(1)); assertEquals(1, rows.getInt(2));
        }
        service = new InventoryService(kafka, mapper, reopened);
        consumer = new KafkaConsumer(service, mapper, new DeadLetterHandler(kafka, mapper));
        consumer.onOrderEventReceived(event.replace("NEW", "COMPLETED"));
        clearInvocations(kafka);
        consumer.onOrderEventReceived(event.replace("0.10", "1e-1000000000"));
        verify(kafka).send(eq("order-dead-letter-topic"), eq("11111111-1111-4111-8111-111111111111"), anyString());
        try (var connection = DriverManager.getConnection(url, "sa", ""); var statement = connection.createStatement(); var rows = statement.executeQuery("SELECT available, reserved FROM inventory WHERE product_id = '0'")) {
            assertTrue(rows.next()); assertEquals(99, rows.getInt(1)); assertEquals(0, rows.getInt(2));
        }
    }
}
