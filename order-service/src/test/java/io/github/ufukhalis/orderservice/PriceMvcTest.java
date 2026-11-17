package io.github.ufukhalis.orderservice;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.ufukhalis.orderservice.controller.OrderController;
import io.github.ufukhalis.orderservice.repository.OrderRepository;
import io.github.ufukhalis.orderservice.service.OrderService;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.http.MediaType;
import org.mockito.ArgumentCaptor;
import java.math.BigDecimal;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class PriceMvcTest {
    @Test void priceEnvelopeAndPublishedNumbers() throws Exception {
        ObjectMapper mapper = new ObjectMapper();
        OrderRepository repo = new OrderRepository("jdbc:h2:mem:" + java.util.UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        KafkaTemplate<String, String> kafka = mock(KafkaTemplate.class);
        when(kafka.send(anyString(), anyString(), anyString())).thenReturn(java.util.concurrent.CompletableFuture.completedFuture(null));
        MockMvc mvc = MockMvcBuilders.standaloneSetup(new OrderController(new OrderService(repo, kafka, mapper))).build();
        for (String price : new String[]{"0.01", "9999999999.99", "12.34"}) {
            mvc.perform(post("/v1/order").contentType(MediaType.APPLICATION_JSON).content("{\"productPrice\":" + price + "}"))
                .andExpect(status().isOk());
        }
        ArgumentCaptor<String> payload = ArgumentCaptor.forClass(String.class);
        verify(kafka, timeout(5000).times(3)).send(eq("order-topic"), anyString(), payload.capture());
        int i = 0;
        for (String price : new String[]{"0.01", "9999999999.99", "12.34"}) {
            var node = mapper.readTree(payload.getAllValues().get(i++)).get("productPrice");
            assertTrue(node.isNumber());
            assertEquals(0, new BigDecimal(price).compareTo(node.decimalValue()));
        }
        clearInvocations(kafka);
        for (String value : new String[]{"", "null", "0", "-1", "0.001", "10000000000", "1.000", "1e1000000000", "1e-1000000000", "\"1.00\""}) {
            String json = value.isEmpty() ? "{}" : "{\"productPrice\":" + value + "}";
            mvc.perform(post("/v1/order").contentType(MediaType.APPLICATION_JSON).content(json)).andExpect(status().isBadRequest());
        }
        assertEquals(3, repo.findAll().size());
        verifyNoInteractions(kafka);
    }
}
