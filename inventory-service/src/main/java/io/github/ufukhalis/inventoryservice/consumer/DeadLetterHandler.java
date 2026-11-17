package io.github.ufukhalis.inventoryservice.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.core.JsonToken;
import io.github.ufukhalis.inventoryservice.CorrelationId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonContainerStoppingErrorHandler;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.TimeUnit;

@Component
public class DeadLetterHandler {
    private static final Logger logger = LoggerFactory.getLogger(DeadLetterHandler.class);
    private final KafkaTemplate<String, String> template;
    private final ObjectMapper mapper;

    public DeadLetterHandler(KafkaTemplate<String, String> template, ObjectMapper mapper) {
        this.template = template;
        this.mapper = mapper;
    }

    public String correlation(String message) {
        String candidate = null;
        try (var parser = mapper.getFactory().createParser(message)) {
            if (parser.nextToken() == JsonToken.START_OBJECT) {
                while (parser.nextToken() == JsonToken.FIELD_NAME) {
                    String name = parser.currentName();
                    JsonToken value = parser.nextToken();
                    if ("orderId".equals(name) && value == JsonToken.VALUE_STRING
                            && CorrelationId.isSafe(parser.getText())) candidate = parser.getText();
                    parser.skipChildren();
                }
            }
        } catch (Exception e) {
            // A preceding safe identifier can still correlate a truncated event.
        }
        return CorrelationId.recoverOrGenerate(candidate);
    }

    public void publish(String correlation, String outcome) {
        try {
            String payload = mapper.writeValueAsString(Map.of("orderId", correlation, "outcome", outcome));
            template.send("order-dead-letter-topic", correlation, payload).get(5, TimeUnit.SECONDS);
            logger.warn("Dead letter acknowledged correlation={} outcome={}", correlation, outcome);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            logger.error("Dead letter failed correlation={} outcome={}", correlation, outcome);
            throw new IllegalStateException("Dead letter not acknowledged");
        } catch (Exception e) {
            logger.error("Dead letter failed correlation={} outcome={}", correlation, outcome);
            throw new IllegalStateException("Dead letter not acknowledged");
        }
    }

    @Configuration
    static class ListenerFailureConfiguration {
        @Bean
        CommonContainerStoppingErrorHandler kafkaErrorHandler() {
            return new CommonContainerStoppingErrorHandler();
        }
    }
}
