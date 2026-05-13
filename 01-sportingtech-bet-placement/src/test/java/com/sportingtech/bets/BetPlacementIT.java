package com.sportingtech.bets;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.redis.testcontainers.RedisContainer;
import com.sportingtech.bets.api.dto.PlaceBetRequest;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.*;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.*;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("test")
@Testcontainers
class BetPlacementIT {

    @Container
    static PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:16-alpine"))
                    .withDatabaseName("bets").withUsername("bets").withPassword("bets");

    @Container
    static RedisContainer REDIS =
            new RedisContainer(DockerImageName.parse("redis:7-alpine"));

    @Container
    static KafkaContainer KAFKA =
            new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.7.1"));

    @DynamicPropertySource
    static void wire(DynamicPropertyRegistry r) {
        r.add("spring.datasource.url",          POSTGRES::getJdbcUrl);
        r.add("spring.datasource.username",     POSTGRES::getUsername);
        r.add("spring.datasource.password",     POSTGRES::getPassword);
        r.add("spring.data.redis.host",         REDIS::getHost);
        r.add("spring.data.redis.port",         () -> REDIS.getMappedPort(6379));
        r.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
    }

    @LocalServerPort int port;
    @Autowired TestRestTemplate rest;
    @Autowired ObjectMapper mapper;

    @Test
    void placeBetReturnsAcceptedAndPublishesOutboxEvent() throws Exception {
        var headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("Idempotency-Key", "it-key-1");
        headers.set("X-User-Id", "99");

        var body = mapper.writeValueAsString(validRequest());

        var resp = rest.postForEntity("/v1/bets", new HttpEntity<>(body, headers), String.class);

        assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(resp.getBody()).contains("ACCEPTED");

        // Outbox publisher polls every 50ms in test profile — wait for Kafka delivery.
        try (KafkaConsumer<String, String> consumer = consumer("bets.placed.v1")) {
            await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
                var records = consumer.poll(Duration.ofMillis(500));
                assertThat(records.iterator()).hasNext();
            });
        }
    }

    @Test
    void duplicatePlacementReturnsCachedResponse() throws Exception {
        var headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("Idempotency-Key", "it-key-dup");
        headers.set("X-User-Id", "99");

        var body = mapper.writeValueAsString(validRequest());
        var entity = new HttpEntity<>(body, headers);

        var first  = rest.postForEntity("/v1/bets", entity, String.class);
        var second = rest.postForEntity("/v1/bets", entity, String.class);

        assertThat(first.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(second.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(second.getBody()).isEqualTo(first.getBody());
    }

    @Test
    void sameKeyDifferentBodyConflicts() throws Exception {
        var headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("Idempotency-Key", "it-key-conflict");
        headers.set("X-User-Id", "99");

        rest.postForEntity("/v1/bets",
                new HttpEntity<>(mapper.writeValueAsString(validRequest()), headers), String.class);

        // Different stake → different request hash
        var altered = new PlaceBetRequest(
                new PlaceBetRequest.Stake(BigDecimal.valueOf(99), "EUR"),
                validRequest().legs(),
                PlaceBetRequest.AcceptOddsChange.NONE);
        var second = rest.postForEntity("/v1/bets",
                new HttpEntity<>(mapper.writeValueAsString(altered), headers), String.class);

        assertThat(second.getStatusCode()).isEqualTo(HttpStatus.UNPROCESSABLE_ENTITY);
        assertThat(second.getBody()).contains("idempotency_conflict");
    }

    private PlaceBetRequest validRequest() {
        return new PlaceBetRequest(
                new PlaceBetRequest.Stake(BigDecimal.valueOf(10), "EUR"),
                List.of(new PlaceBetRequest.Leg(1001L, 1L, 10011L, BigDecimal.valueOf(2.10), 1L)),
                PlaceBetRequest.AcceptOddsChange.NONE);
    }

    private KafkaConsumer<String, String> consumer(String topic) {
        Properties p = new Properties();
        p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        p.put(ConsumerConfig.GROUP_ID_CONFIG, "test-" + UUID.randomUUID());
        p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        p.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        p.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        var c = new KafkaConsumer<String, String>(p);
        c.subscribe(List.of(topic));
        return c;
    }
}
