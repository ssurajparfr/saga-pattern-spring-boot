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
    @Test void malformedCasesAreCorrelatedAndDoNotLeakPayload() {
        var mapper = new ObjectMapper();
        @SuppressWarnings("unchecked") KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        when(kafka.send(anyString(), anyString(), anyString())).thenReturn(CompletableFuture.completedFuture(null));
        var service = mock(InventoryService.class);
        var consumer = new KafkaConsumer(service, mapper, new DeadLetterHandler(kafka, mapper));
        var logger = (ch.qos.logback.classic.Logger) org.slf4j.LoggerFactory.getLogger(KafkaConsumer.class);
        var appender = new ch.qos.logback.core.read.ListAppender<ch.qos.logback.classic.spi.ILoggingEvent>();
        appender.start(); logger.addAppender(appender);
        try {
            for (String invalid : new String[]{"{secret-marker", EVENT.replace("\"orderId\":\"" + ID + "\",", ""),
                    EVENT.replace(ID, "unsafe-secret-marker"), EVENT.replace("\"productCount\":1,", ""),
                    EVENT.replace("1.00", "0")}) {
                consumer.onOrderEventReceived(invalid);
            }
            verifyNoInteractions(service);
            verify(kafka, times(5)).send(eq("order-dead-letter-topic"), argThat(CorrelationId::isSafe), argThat(payload -> !payload.contains("secret-marker")));
            assertTrue(appender.list.stream().noneMatch(event -> event.getFormattedMessage().contains("secret-marker")));
        } finally { logger.detachAppender(appender); }
    }

}
