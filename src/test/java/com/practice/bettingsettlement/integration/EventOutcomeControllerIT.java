package com.practice.bettingsettlement.integration;

import com.practice.bettingsettlement.domain.Bet;
import com.practice.bettingsettlement.domain.BetStatus;
import com.practice.bettingsettlement.domain.OutboxEvent;
import com.practice.bettingsettlement.domain.OutboxStatus;
import com.practice.bettingsettlement.repository.BetRepository;
import com.practice.bettingsettlement.repository.OutboxEventRepository;
import com.practice.bettingsettlement.rocketmq.producer.BetSettlementProducer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static java.util.concurrent.TimeUnit.SECONDS;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("test")
@EmbeddedKafka(
        partitions = 1,
        topics = "event-outcomes",
        bootstrapServersProperty = "spring.kafka.bootstrap-servers"
)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
class EventOutcomeControllerIT {

    private static final String BASE = "";

    @Autowired private TestRestTemplate restTemplate;
    @Autowired private BetRepository betRepository;
    @Autowired private OutboxEventRepository outboxEventRepository;

    @MockBean
    private BetSettlementProducer betSettlementProducer;

    @BeforeEach
    void clearDatabase() {
        outboxEventRepository.deleteAll();
        betRepository.deleteAll();
    }

    @Test
    void publishEventOutcome_withValidPayload_returns200WithSuccessMessage() {
        ResponseEntity<String> response = restTemplate.postForEntity(
                BASE + "/event-outcomes/publish",
                jsonRequest(Map.of(
                        "eventId", "EVT-IT-01",
                        "eventName", "Integration Test Event",
                        "eventWinnerId", "TEAM_A"
                )),
                String.class
        );

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getBody()).contains("EVT-IT-01");
    }

    @Test
    void publishEventOutcome_withMissingEventId_returns400() {
        ResponseEntity<String> response = restTemplate.postForEntity(
                BASE + "/event-outcomes/publish",
                jsonRequest(Map.of(
                        "eventName", "Missing Event ID",
                        "eventWinnerId", "TEAM_A"
                )),
                String.class
        );

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(response.getBody()).contains("VALIDATION_ERROR");
    }

    @Test
    void publishEventOutcome_withEmptyBody_returns400() {
        ResponseEntity<String> response = restTemplate.postForEntity(
                BASE + "/event-outcomes/publish",
                jsonRequest(Map.of()),
                String.class
        );

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    }

    @Test
    void publishEventOutcome_triggersKafkaConsumerAndCreatesOutboxEventsForMatchingBets() {
        Bet bet1 = betRepository.save(buildBet("EVT-IT-FLOW", "TEAM_A"));
        Bet bet2 = betRepository.save(buildBet("EVT-IT-FLOW", "TEAM_B"));

        restTemplate.postForEntity(
                BASE + "/event-outcomes/publish",
                jsonRequest(Map.of(
                        "eventId", "EVT-IT-FLOW",
                        "eventName", "Kafka Flow Test",
                        "eventWinnerId", "TEAM_A"
                )),
                String.class
        );

        await().atMost(10, SECONDS)
                .untilAsserted(() -> {
                    List<OutboxEvent> events = outboxEventRepository.findAll();
                    assertThat(events).hasSize(2);
                });

        List<OutboxEvent> events = outboxEventRepository.findAll();
        List<String> aggregateIds = events.stream()
                .map(OutboxEvent::getAggregateId)
                .toList();

        assertThat(aggregateIds).containsExactlyInAnyOrder(
                String.valueOf(bet1.getId()),
                String.valueOf(bet2.getId())
        );
        assertThat(events).allMatch(e -> e.getStatus() == OutboxStatus.PENDING);
    }

    @Test
    void publishEventOutcome_whenNoPendingBetsForEvent_createsNoOutboxEvents() {
        restTemplate.postForEntity(
                BASE + "/event-outcomes/publish",
                jsonRequest(Map.of(
                        "eventId", "EVT-NO-BETS",
                        "eventName", "Event With No Bets",
                        "eventWinnerId", "TEAM_A"
                )),
                String.class
        );

        await().atMost(5, SECONDS)
                .untilAsserted(() ->
                        assertThat(outboxEventRepository.findAll()).isEmpty()
                );
    }

    @Test
    void getAllBets_whenNoBets_returnsEmptyList() {
        ResponseEntity<String> response = restTemplate.getForEntity(BASE + "/bets", String.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getBody()).contains("\"data\":[]");
    }

    @Test
    void getAllBets_returnsAllPersistedBets() {
        betRepository.save(buildBet("EVT-001", "TEAM_A"));
        betRepository.save(buildBet("EVT-002", "TEAM_B"));

        ResponseEntity<String> response = restTemplate.getForEntity(BASE + "/bets", String.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getBody()).contains("EVT-001").contains("EVT-002");
    }

    @Test
    void getBetById_whenBetExists_returns200WithBet() {
        Bet saved = betRepository.save(buildBet("EVT-GET", "TEAM_X"));

        ResponseEntity<String> response = restTemplate.getForEntity(
                BASE + "/bets/" + saved.getId(), String.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getBody()).contains("EVT-GET");
    }

    @Test
    void getBetById_whenBetDoesNotExist_returns404() {
        ResponseEntity<String> response = restTemplate.getForEntity(
                BASE + "/bets/99999", String.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
        assertThat(response.getBody()).contains("RESOURCE_NOT_FOUND");
    }

    @Test
    void getBetsByUser_whenUserHasBets_returnsThem() {
        Bet bet = betRepository.save(buildBetForUser(7L, "EVT-USER", "TEAM_A"));

        ResponseEntity<String> response = restTemplate.getForEntity(
                BASE + "/bets/user/7", String.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getBody()).contains(String.valueOf(bet.getId()));
    }

    @Test
    void getBetsByUser_whenUserHasNoBets_returnsEmptyList() {
        ResponseEntity<String> response = restTemplate.getForEntity(
                BASE + "/bets/user/99999", String.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getBody()).contains("\"data\":[]");
    }

    private Bet buildBet(String eventId, String eventWinnerId) {
        return buildBetForUser(1L, eventId, eventWinnerId);
    }

    private Bet buildBetForUser(Long userId, String eventId, String eventWinnerId) {
        return Bet.builder()
                .userId(userId)
                .eventId(eventId)
                .eventMarketId("MATCH_RESULT")
                .eventWinnerId(eventWinnerId)
                .betAmount(new BigDecimal("50.00"))
                .status(BetStatus.PENDING)
                .build();
    }

    private HttpEntity<Map<String, Object>> jsonRequest(Map<String, Object> body) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        return new HttpEntity<>(body, headers);
    }
}
