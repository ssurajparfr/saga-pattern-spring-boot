package io.github.ufukhalis.inventoryservice;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.ufukhalis.inventoryservice.consumer.KafkaConsumer;
import io.github.ufukhalis.inventoryservice.model.Inventory;
import io.github.ufukhalis.inventoryservice.service.InventoryService;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import java.util.Map;
import static org.mockito.Mockito.*;
import static org.junit.jupiter.api.Assertions.*;

class InventoryWorkflowTest {
    @Test void reservationConfirmationAndRejection() throws Exception {
        KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        var mapper = new ObjectMapper();
        var service = new InventoryService(kafka, mapper);
        service.initInventories();
        var field = InventoryService.class.getDeclaredField("inventoryDB");
        field.setAccessible(true);
        Inventory item = ((Map<String, Inventory>) field.get(service)).get("0");
        var consumer = new KafkaConsumer(service, mapper);
        String event = "{\"orderId\":\"o1\",\"userId\":\"0\",\"productId\":\"0\",\"productCount\":1,\"productPrice\":0.10,\"orderStatus\":\"NEW\",\"sourceService\":\"order-service\"}";
        consumer.onOrderEventReceived(event);
        assertEquals(99, item.getAvailableItems());
        assertEquals(1, item.getReservedItems());
        var sent = org.mockito.ArgumentCaptor.forClass(String.class);
        verify(kafka).send(eq("order-result-topic"), eq("o1"), sent.capture());
        assertTrue(mapper.readTree(sent.getValue()).get("productPrice").isNumber());
        consumer.onOrderEventReceived(event.replace("NEW", "COMPLETED"));
        assertEquals(0, item.getReservedItems());
        clearInvocations(kafka);
        consumer.onOrderEventReceived(event.replace("0.10", "1e-1000000000"));
        assertEquals(99, item.getAvailableItems());
        assertEquals(0, item.getReservedItems());
        verifyNoInteractions(kafka);
    }
}
