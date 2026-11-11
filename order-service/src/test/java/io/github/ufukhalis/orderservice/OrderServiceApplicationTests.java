package io.github.ufukhalis.orderservice;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest(properties = "spring.kafka.listener.auto-startup=false")
class OrderServiceApplicationTests {
    @Test
    void contextLoads() {
    }
}
