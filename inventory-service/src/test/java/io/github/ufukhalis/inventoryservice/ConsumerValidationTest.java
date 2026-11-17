package io.github.ufukhalis.inventoryservice;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.ufukhalis.inventoryservice.consumer.KafkaConsumer;
import io.github.ufukhalis.inventoryservice.consumer.DeadLetterHandler;
import io.github.ufukhalis.inventoryservice.service.InventoryService;
import org.junit.jupiter.api.Test;
import static org.mockito.Mockito.*;

class ConsumerValidationTest {
    @Test void validatesBeforeDispatch() {
        var service = mock(InventoryService.class);
        var consumer = new KafkaConsumer(service, new ObjectMapper(), mock(DeadLetterHandler.class));
        String valid = "{\"orderId\":\"11111111-1111-4111-8111-111111111111\",\"userId\":\"0\",\"productId\":\"0\",\"productCount\":1,\"productPrice\":0.10,\"orderStatus\":\"NEW\",\"sourceService\":\"order-service\"}";
        consumer.onOrderEventReceived(valid);
        verify(service).reserveInventory(any());
        clearInvocations(service);
        for (String count : new String[]{"0", "-1", "2147483647", "-2147483648"}) {
            consumer.onOrderEventReceived(valid.replace("\"productCount\":1", "\"productCount\":" + count));
        }
        verify(service, times(4)).reserveInventory(any());
        clearInvocations(service);
        for (String invalid : new String[]{"{", valid.replace("\"productCount\":1,", ""), valid.replace("\"productCount\":1", "\"productCount\":null"), valid.replace("0.10", "0"), valid.replace("0.10", "1.000"), valid.replace("0.10", "1e1000000000"), valid.replace("0.10", "1e-1000000000")}) {
            consumer.onOrderEventReceived(invalid);
        }
        for (String field : new String[]{"orderId", "userId", "productId", "productCount", "productPrice", "orderStatus", "sourceService"}) {
            try {
                var mapper = new ObjectMapper();
                var object = (com.fasterxml.jackson.databind.node.ObjectNode) mapper.readTree(valid);
                object.remove(field);
                consumer.onOrderEventReceived(mapper.writeValueAsString(object));
                object.putNull(field);
                consumer.onOrderEventReceived(mapper.writeValueAsString(object));
            } catch (Exception e) { throw new AssertionError(e); }
        }
        for (String value : new String[]{"1.9", "\"\"", "\"1\"", "true", "2147483648", "-2147483649", "{}", "[]"}) {
            consumer.onOrderEventReceived(valid.replace("\"productCount\":1", "\"productCount\":" + value));
        }
        for (String field : new String[]{"orderId", "userId", "productId", "orderStatus", "sourceService"}) {
            try {
                var mapper = new ObjectMapper();
                for (String value : new String[]{"1", "true", "{}", "[]"}) {
                    var object = (com.fasterxml.jackson.databind.node.ObjectNode) mapper.readTree(valid);
                    object.set(field, mapper.readTree(value));
                    consumer.onOrderEventReceived(mapper.writeValueAsString(object));
                }
            } catch (Exception e) { throw new AssertionError(e); }
        }
        for (String value : new String[]{"\"0.10\"", "true", "{}", "[]"}) {
            consumer.onOrderEventReceived(valid.replace("0.10", value));
        }
        verifyNoInteractions(service);
    }
    @Test void rejectionLogsSafeIdNotPayload() {
        var logger = (ch.qos.logback.classic.Logger) org.slf4j.LoggerFactory.getLogger(KafkaConsumer.class);
        var appender = new ch.qos.logback.core.read.ListAppender<ch.qos.logback.classic.spi.ILoggingEvent>();
        appender.start();
        logger.addAppender(appender);
        try {
            var consumer = new KafkaConsumer(mock(InventoryService.class), new ObjectMapper(), new DeadLetterHandler(mock(org.springframework.kafka.core.KafkaTemplate.class, invocation -> java.util.concurrent.CompletableFuture.completedFuture(null)), new ObjectMapper()));
            String payload = "{\"orderId\":\"11111111-1111-4111-8111-111111111111\",\"private\":\"secret-marker\"}";
            consumer.onOrderEventReceived(payload);
            String message = appender.list.get(0).getFormattedMessage();
            org.junit.jupiter.api.Assertions.assertTrue(message.contains("11111111-1111-4111-8111-111111111111"));
            org.junit.jupiter.api.Assertions.assertFalse(message.contains("secret-marker"));
        } finally {
            logger.detachAppender(appender);
        }
    }
}
