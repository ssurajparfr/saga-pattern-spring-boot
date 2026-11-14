package io.github.ufukhalis.paymentservice;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest(properties = {"spring.kafka.listener.auto-startup=false", "payment.store.url=jdbc:h2:mem:payment-context;DB_CLOSE_DELAY=-1"})
class PaymentServiceApplicationTests {
    @Test
    void contextLoads() {
    }
}
