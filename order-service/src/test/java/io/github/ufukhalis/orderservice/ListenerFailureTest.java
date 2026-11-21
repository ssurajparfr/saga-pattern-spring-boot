package io.github.ufukhalis.orderservice;

import tools.jackson.databind.ObjectMapper;
import io.github.ufukhalis.orderservice.consumer.KafkaConsumer;
import io.github.ufukhalis.orderservice.repository.OrderRepository;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import java.util.concurrent.CompletableFuture;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class ListenerFailureTest {
    private static final String ID = "11111111-1111-4111-8111-111111111111";
    private static final String EVENT = "{\"orderId\":\"" + ID + "\",\"userId\":\"0\",\"productId\":\"0\",\"productCount\":1,\"productPrice\":1.00,\"orderStatus\":\"ACCEPT\",\"sourceService\":\"inventory-service\"}";
    @Test void malformedAndExhaustedProcessingRequireAcknowledgement() {
        @SuppressWarnings("unchecked") KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        when(kafka.send(anyString(), anyString(), anyString())).thenReturn(CompletableFuture.completedFuture(null));
        var repository = mock(OrderRepository.class);
        when(repository.recordResponse(any(), any())).thenThrow(new IllegalStateException("secret"));
        var consumer = new KafkaConsumer(kafka, repository, new ObjectMapper());
        consumer.onOrderResultEventReceived(EVENT);
        verify(repository, times(3)).recordResponse(any(), any());
        verify(kafka).send(eq("order-dead-letter-topic"), eq(ID), contains("processing-exhausted"));
        clearInvocations(repository, kafka);
        consumer.onOrderResultEventReceived(EVENT.replace(ID, "unsafe-secret"));
        verifyNoInteractions(repository);
        verify(kafka).send(eq("order-dead-letter-topic"), argThat(CorrelationId::isSafe), argThat(payload -> !payload.contains("secret")));
        clearInvocations(kafka);
        doReturn(CompletableFuture.failedFuture(new IllegalStateException("secret"))).when(kafka).send(anyString(), anyString(), anyString());
        assertThrows(IllegalStateException.class, () -> consumer.onOrderResultEventReceived("{bad secret"));
    }
    @Test void malformedCasesAreCorrelatedAndDoNotLeakPayload() {
        var mapper = new ObjectMapper();
        @SuppressWarnings("unchecked") KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        when(kafka.send(anyString(), anyString(), anyString())).thenReturn(CompletableFuture.completedFuture(null));
        var repository = mock(OrderRepository.class);
        var consumer = new KafkaConsumer(kafka, repository, mapper);
        var logger = (ch.qos.logback.classic.Logger) org.slf4j.LoggerFactory.getLogger(KafkaConsumer.class);
        var appender = new ch.qos.logback.core.read.ListAppender<ch.qos.logback.classic.spi.ILoggingEvent>();
        appender.start(); logger.addAppender(appender);
        try {
            for (String invalid : new String[]{"{secret-marker", EVENT.replace("\"orderId\":\"" + ID + "\",", ""),
                    EVENT.replace(ID, "unsafe-secret-marker"), EVENT.replace("\"productCount\":1,", ""),
                    EVENT.replace("1.00", "0")}) {
                consumer.onOrderResultEventReceived(invalid);
            }
            verifyNoInteractions(repository);
            verify(kafka, times(5)).send(eq("order-dead-letter-topic"), argThat(CorrelationId::isSafe), argThat(payload -> !payload.contains("secret-marker")));
            assertTrue(appender.list.stream().noneMatch(event -> event.getFormattedMessage().contains("secret-marker")));
        } finally { logger.detachAppender(appender); }
    }

}
