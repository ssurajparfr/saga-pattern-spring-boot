package io.github.ufukhalis.paymentservice;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.ufukhalis.paymentservice.consumer.KafkaConsumer;
import io.github.ufukhalis.paymentservice.model.User;
import io.github.ufukhalis.paymentservice.service.PaymentService;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import java.util.Map;
import java.math.BigDecimal;
import static org.mockito.Mockito.*;
import static org.junit.jupiter.api.Assertions.*;

class DecimalWorkflowTest {
    @Test void reservationRollbackAndCompletion() throws Exception {
        KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        var mapper = new ObjectMapper();
        var service = new PaymentService(kafka, mapper);
        service.initUsers();
        var field = PaymentService.class.getDeclaredField("userDB");
        field.setAccessible(true);
        User user = ((Map<String, User>) field.get(service)).get("0");
        var consumer = new KafkaConsumer(service, mapper);
        String event = "{\"orderId\":\"o1\",\"userId\":\"0\",\"productId\":\"0\",\"productCount\":1,\"productPrice\":0.10,\"orderStatus\":\"NEW\",\"sourceService\":\"order-service\"}";
        consumer.onOrderEventReceived(event);
        assertEquals(new BigDecimal("99.90"), user.getAvailableAmount());
        assertEquals(new BigDecimal("0.10"), user.getReservedAmount());
        var sent = org.mockito.ArgumentCaptor.forClass(String.class);
        verify(kafka).send(eq("order-result-topic"), eq("o1"), sent.capture());
        assertTrue(mapper.readTree(sent.getValue()).get("productPrice").isNumber());
        consumer.onOrderEventReceived(event.replace("NEW", "ROLLBACK"));
        assertEquals(new BigDecimal("100.00"), user.getAvailableAmount());
        assertEquals(0, user.getReservedAmount().signum());
        consumer.onOrderEventReceived(event);
        consumer.onOrderEventReceived(event.replace("NEW", "COMPLETED"));
        assertEquals(new BigDecimal("99.90"), user.getAvailableAmount());
        assertEquals(0, user.getReservedAmount().signum());
        clearInvocations(kafka);
        consumer.onOrderEventReceived(event.replace("0.10", "1e1000000000"));
        assertEquals(new BigDecimal("99.90"), user.getAvailableAmount());
        verifyNoInteractions(kafka);
    }
}
