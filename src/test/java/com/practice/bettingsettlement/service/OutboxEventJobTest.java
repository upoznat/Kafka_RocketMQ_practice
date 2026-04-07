package com.practice.bettingsettlement.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.practice.bettingsettlement.domain.BetStatus;
import com.practice.bettingsettlement.domain.OutboxEvent;
import com.practice.bettingsettlement.domain.OutboxStatus;
import com.practice.bettingsettlement.repository.OutboxEventRepository;
import com.practice.bettingsettlement.rocketmq.dto.BetSettlementMessage;
import com.practice.bettingsettlement.rocketmq.producer.BetSettlementProducer;
import com.practice.bettingsettlement.scheduler.OutboxEventJob;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.domain.Pageable;
import org.springframework.test.util.ReflectionTestUtils;

import java.math.BigDecimal;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class OutboxEventJobTest {

    @Mock private OutboxEventRepository outboxEventRepository;
    @Mock private BetSettlementProducer betSettlementProducer;
    @Mock private ObjectMapper objectMapper;

    @InjectMocks
    private OutboxEventJob outboxEventJob;

    @BeforeEach
    void setUp() {
        ReflectionTestUtils.setField(outboxEventJob, "maxRetries", 3);
        ReflectionTestUtils.setField(outboxEventJob, "batchSize", 100);
    }

    @Test
    void relayPendingEvents_whenNoPendingEvents_doesNothing() {
        when(outboxEventRepository.findByStatusOrderByCreatedAtAsc(eq(OutboxStatus.PENDING), any(Pageable.class)))
                .thenReturn(List.of());

        outboxEventJob.relayPendingEvents();

        verifyNoInteractions(betSettlementProducer, objectMapper);
    }

    @Test
    void relayPendingEvents_whenSendSucceeds_marksEventAsSent() throws JsonProcessingException {
        OutboxEvent event = buildEvent(1L, "{}", 0);
        BetSettlementMessage message = buildMessage(1L);

        when(outboxEventRepository.findByStatusOrderByCreatedAtAsc(eq(OutboxStatus.PENDING), any(Pageable.class)))
                .thenReturn(List.of(event));
        when(objectMapper.readValue(anyString(), eq(BetSettlementMessage.class)))
                .thenReturn(message);

        outboxEventJob.relayPendingEvents();

        assertThat(event.getStatus()).isEqualTo(OutboxStatus.SENT);
        assertThat(event.getProcessedAt()).isNotNull();
        verify(betSettlementProducer).sendBetSettlement(message);
        verify(outboxEventRepository).save(event);
    }

    @Test
    void relayPendingEvents_whenSendFails_incrementsRetryCountAndKeepsPending() throws JsonProcessingException {
        OutboxEvent event = buildEvent(1L, "{}", 0);
        BetSettlementMessage message = buildMessage(1L);

        when(outboxEventRepository.findByStatusOrderByCreatedAtAsc(eq(OutboxStatus.PENDING), any(Pageable.class)))
                .thenReturn(List.of(event));
        when(objectMapper.readValue(anyString(), eq(BetSettlementMessage.class)))
                .thenReturn(message);
        doThrow(new RuntimeException("broker down")).when(betSettlementProducer).sendBetSettlement(any());

        outboxEventJob.relayPendingEvents();

        assertThat(event.getStatus()).isEqualTo(OutboxStatus.PENDING);
        assertThat(event.getRetryCount()).isEqualTo(1);
        assertThat(event.getProcessedAt()).isNull();
        verify(outboxEventRepository).save(event);
    }

    @Test
    void relayPendingEvents_whenRetriesExhausted_marksEventAsFailed() throws JsonProcessingException {
        OutboxEvent event = buildEvent(1L, "{}", 2);
        BetSettlementMessage message = buildMessage(1L);

        when(outboxEventRepository.findByStatusOrderByCreatedAtAsc(eq(OutboxStatus.PENDING), any(Pageable.class)))
                .thenReturn(List.of(event));
        when(objectMapper.readValue(anyString(), eq(BetSettlementMessage.class)))
                .thenReturn(message);
        doThrow(new RuntimeException("broker down")).when(betSettlementProducer).sendBetSettlement(any());

        outboxEventJob.relayPendingEvents();

        assertThat(event.getStatus()).isEqualTo(OutboxStatus.FAILED);
        assertThat(event.getProcessedAt()).isNotNull();
        assertThat(event.getRetryCount()).isEqualTo(3);
    }

    @Test
    void relayPendingEvents_whenPayloadIsCorrupted_marksEventAsFailedImmediately() throws JsonProcessingException {
        OutboxEvent event = buildEvent(1L, "not-valid-json", 0);

        when(outboxEventRepository.findByStatusOrderByCreatedAtAsc(eq(OutboxStatus.PENDING), any(Pageable.class)))
                .thenReturn(List.of(event));
        when(objectMapper.readValue(anyString(), eq(BetSettlementMessage.class)))
                .thenThrow(new JsonProcessingException("corrupt payload") {});

        outboxEventJob.relayPendingEvents();

        assertThat(event.getStatus()).isEqualTo(OutboxStatus.FAILED);
        assertThat(event.getRetryCount()).isEqualTo(0);
        verifyNoInteractions(betSettlementProducer);
    }

    @Test
    void relayPendingEvents_oneFailedEventDoesNotBlockProcessingOfOthers() throws JsonProcessingException {
        OutboxEvent failingEvent = buildEvent(1L, "bad", 0);
        OutboxEvent goodEvent = buildEvent(2L, "{}", 0);
        BetSettlementMessage message = buildMessage(2L);

        when(outboxEventRepository.findByStatusOrderByCreatedAtAsc(eq(OutboxStatus.PENDING), any(Pageable.class)))
                .thenReturn(List.of(failingEvent, goodEvent));
        when(objectMapper.readValue(eq("bad"), eq(BetSettlementMessage.class)))
                .thenThrow(new JsonProcessingException("corrupt") {});
        when(objectMapper.readValue(eq("{}"), eq(BetSettlementMessage.class)))
                .thenReturn(message);

        outboxEventJob.relayPendingEvents();

        assertThat(failingEvent.getStatus()).isEqualTo(OutboxStatus.FAILED);
        assertThat(goodEvent.getStatus()).isEqualTo(OutboxStatus.SENT);
    }

    private OutboxEvent buildEvent(Long id, String payload, int retryCount) {
        OutboxEvent event = OutboxEvent.builder()
                .id(id)
                .aggregateId(String.valueOf(id))
                .eventType("BET_SETTLEMENT")
                .payload(payload)
                .status(OutboxStatus.PENDING)
                .build();
        event.setRetryCount(retryCount);
        return event;
    }

    private BetSettlementMessage buildMessage(Long betId) {
        return new BetSettlementMessage(
                betId, 1L, "EVT-001", "MATCH_RESULT",
                "TEAM_A", "TEAM_A", BigDecimal.TEN, BetStatus.WON);
    }
}
