package io.github.ufukhalis.inventoryservice;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.ufukhalis.inventoryservice.consumer.DeadLetterHandler;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class DeadLetterHandlerTest {
    @Test
    void requiresAcknowledgementAndNeverIncludesInput() {
        @SuppressWarnings("unchecked") KafkaTemplate<String, String> template = mock(KafkaTemplate.class);
        var handler = new DeadLetterHandler(template, new ObjectMapper());
        String id = handler.correlation("{bad secret");
        assertTrue(CorrelationId.isSafe(id));
        when(template.send(eq("order-dead-letter-topic"), eq(id), anyString()))
                .thenReturn(CompletableFuture.completedFuture(null));
        handler.publish(id, "invalid");
        verify(template).send(eq("order-dead-letter-topic"), eq(id), argThat(payload -> !payload.contains("secret") && payload.contains(id)));
        when(template.send(anyString(), anyString(), anyString())).thenThrow(new IllegalStateException("secret"));
        assertThrows(IllegalStateException.class, () -> handler.publish(id, "invalid"));
        doReturn(CompletableFuture.failedFuture(new IllegalStateException("secret"))).when(template).send(anyString(), anyString(), anyString());
        assertThrows(IllegalStateException.class, () -> handler.publish(id, "invalid"));
    }
}
