package com.practice.bettingsettlement.kafka.producer;

import com.practice.bettingsettlement.exception.BetSettlementException;
import com.practice.bettingsettlement.kafka.dto.EventOutcomeMessage;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.util.concurrent.ListenableFuture;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class EventOutcomeProducerTest {

    @Mock
    private KafkaTemplate<String, EventOutcomeMessage> kafkaTemplate;

    @InjectMocks
    private EventOutcomeProducer eventOutcomeProducer;

    @BeforeEach
    void setUp() {
        ReflectionTestUtils.setField(eventOutcomeProducer, "topic", "event-outcomes");
    }

    @Test
    @SuppressWarnings("unchecked")
    void publishEventOutcome_whenBrokerAcknowledges_doesNotThrow() throws Exception {
        EventOutcomeMessage message = new EventOutcomeMessage("EVT-001", "Test Event", "TEAM_A");

        RecordMetadata metadata = new RecordMetadata(
                new TopicPartition("event-outcomes", 0), 1L, 0, 0L, 0, 0);
        SendResult<String, EventOutcomeMessage> sendResult = mock(SendResult.class);
        when(sendResult.getRecordMetadata()).thenReturn(metadata);

        ListenableFuture<SendResult<String, EventOutcomeMessage>> future = mock(ListenableFuture.class);
        when(future.get(anyLong(), any(TimeUnit.class))).thenReturn(sendResult);
        when(kafkaTemplate.send(anyString(), anyString(), any())).thenReturn(future);

        assertThatCode(() -> eventOutcomeProducer.publishEventOutcome(message))
                .doesNotThrowAnyException();
    }

    @Test
    @SuppressWarnings("unchecked")
    void publishEventOutcome_whenBrokerDoesNotRespondInTime_throwsBetSettlementException() throws Exception {
        EventOutcomeMessage message = new EventOutcomeMessage("EVT-001", "Test Event", "TEAM_A");

        ListenableFuture<SendResult<String, EventOutcomeMessage>> future = mock(ListenableFuture.class);
        when(future.get(anyLong(), any(TimeUnit.class))).thenThrow(new TimeoutException("no ack"));
        when(kafkaTemplate.send(anyString(), anyString(), any())).thenReturn(future);

        assertThatThrownBy(() -> eventOutcomeProducer.publishEventOutcome(message))
                .isInstanceOf(BetSettlementException.class)
                .hasMessageContaining("did not acknowledge")
                .hasMessageContaining("EVT-001");
    }

    @Test
    @SuppressWarnings("unchecked")
    void publishEventOutcome_whenBrokerRejectsMessage_throwsBetSettlementException() throws Exception {
        EventOutcomeMessage message = new EventOutcomeMessage("EVT-002", "Match Day", "TEAM_B");

        ListenableFuture<SendResult<String, EventOutcomeMessage>> future = mock(ListenableFuture.class);
        when(future.get(anyLong(), any(TimeUnit.class)))
                .thenThrow(new ExecutionException("rejected", new RuntimeException("leader not available")));
        when(kafkaTemplate.send(anyString(), anyString(), any())).thenReturn(future);

        assertThatThrownBy(() -> eventOutcomeProducer.publishEventOutcome(message))
                .isInstanceOf(BetSettlementException.class)
                .hasMessageContaining("Failed to publish")
                .hasMessageContaining("EVT-002");
    }

    @Test
    @SuppressWarnings("unchecked")
    void publishEventOutcome_whenThreadInterrupted_throwsAndRestoresInterruptFlag() throws Exception {
        EventOutcomeMessage message = new EventOutcomeMessage("EVT-003", "Cup Final", "TEAM_C");

        ListenableFuture<SendResult<String, EventOutcomeMessage>> future = mock(ListenableFuture.class);
        when(future.get(anyLong(), any(TimeUnit.class))).thenThrow(new InterruptedException("interrupted"));
        when(kafkaTemplate.send(anyString(), anyString(), any())).thenReturn(future);

        assertThatThrownBy(() -> eventOutcomeProducer.publishEventOutcome(message))
                .isInstanceOf(BetSettlementException.class)
                .hasMessageContaining("interrupted");

        assertThat(Thread.interrupted()).isTrue();
    }
}
