package io.github.ufukhalis.inventoryservice;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.ufukhalis.inventoryservice.consumer.DeadLetterHandler;
import io.github.ufukhalis.inventoryservice.consumer.KafkaConsumer;
import io.github.ufukhalis.inventoryservice.service.InventoryService;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import java.util.concurrent.CompletableFuture;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class ListenerFailureTest {
    private static final String ID = "11111111-1111-4111-8111-111111111111";
    private static final String EVENT = "{\"orderId\":\"" + ID + "\",\"userId\":\"0\",\"productId\":\"0\",\"productCount\":1,\"productPrice\":1.00,\"orderStatus\":\"NEW\",\"sourceService\":\"order-service\"}";

    @Test void retriesProcessingAndRequiresDeadLetterAcknowledgement() {
        var mapper = new ObjectMapper();
        @SuppressWarnings("unchecked") KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        when(kafka.send(anyString(), anyString(), anyString())).thenReturn(CompletableFuture.completedFuture(null));
        var service = mock(InventoryService.class);
        var consumer = new KafkaConsumer(service, mapper, new DeadLetterHandler(kafka, mapper));
        doThrow(new IllegalStateException("secret")).doNothing().when(service).reserveInventory(any());
        consumer.onOrderEventReceived(EVENT);
        verify(service, times(2)).reserveInventory(any());
        verifyNoInteractions(kafka);
        reset(service);
        doThrow(new IllegalStateException("secret")).when(service).reserveInventory(any());
        consumer.onOrderEventReceived(EVENT);
        verify(service, times(3)).reserveInventory(any());
        verify(kafka).send(eq("order-dead-letter-topic"), eq(ID), contains("processing-exhausted"));
        clearInvocations(kafka, service);
        consumer.onOrderEventReceived(EVENT.replace(ID, "unsafe-secret"));
        verifyNoInteractions(service);
        verify(kafka).send(eq("order-dead-letter-topic"), argThat(CorrelationId::isSafe), argThat(payload -> !payload.contains("secret")));
        clearInvocations(kafka);
        doReturn(CompletableFuture.failedFuture(new IllegalStateException("secret"))).when(kafka).send(anyString(), anyString(), anyString());
        assertThrows(IllegalStateException.class, () -> consumer.onOrderEventReceived("{bad secret"));
        verify(kafka).send(eq("order-dead-letter-topic"), anyString(), argThat(payload -> !payload.contains("secret")));
    }
}
