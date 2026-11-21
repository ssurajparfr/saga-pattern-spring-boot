package io.github.ufukhalis.orderservice;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import tools.jackson.databind.ObjectMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "spring.kafka.listener.auto-startup=false", "spring.kafka.admin.auto-create=false",
        "order.store.url=jdbc:h2:mem:swagger-test;DB_CLOSE_DELAY=-1"})
class SwaggerIntegrationTest {
    @LocalServerPort int port;
    @Autowired ObjectMapper mapper;
    @MockitoBean KafkaTemplate<String, String> kafka;

    @Test void swaggerAndOrderOperationsWork() throws Exception {
        when(kafka.send(anyString(), anyString(), anyString())).thenReturn(CompletableFuture.completedFuture(null));
        var client = HttpClient.newHttpClient();
        var ui = get(client, "/swagger-ui/index.html?configUrl=/v3/api-docs/swagger-config");
        assertThat(ui.statusCode()).isEqualTo(200);
        assertThat(ui.body()).contains("Swagger UI", "swagger-ui-bundle.js");
        assertThat(get(client, "/swagger-ui/swagger-ui-bundle.js").statusCode()).isEqualTo(200);
        assertThat(get(client, "/v3/api-docs/swagger-config").body()).contains("/v3/api-docs");
        var docs = get(client, "/v3/api-docs");
        assertThat(docs.statusCode()).isEqualTo(200);
        var operations = mapper.readTree(docs.body()).path("paths").path("/v1/order");
        assertThat(operations.has("post")).isTrue();
        assertThat(operations.has("get")).isTrue();
        var request = HttpRequest.newBuilder(uri("/v1/order")).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("{\"userId\":\"0\",\"productId\":\"0\",\"productPrice\":12.34,\"productCount\":1}"))
                .build();
        assertThat(client.send(request, HttpResponse.BodyHandlers.ofString()).statusCode()).isEqualTo(200);
        var orders = get(client, "/v1/order");
        assertThat(orders.statusCode()).isEqualTo(200);
        assertThat(mapper.readTree(orders.body()).get(0).path("productPrice").decimalValue()).isEqualByComparingTo("12.34");
    }

    private URI uri(String path) { return URI.create("http://localhost:" + port + path); }
    private HttpResponse<String> get(HttpClient client, String path) throws Exception {
        return client.send(HttpRequest.newBuilder(uri(path)).GET().build(), HttpResponse.BodyHandlers.ofString());
    }
}
