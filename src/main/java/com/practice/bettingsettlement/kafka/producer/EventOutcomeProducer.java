package com.practice.bettingsettlement.kafka.producer;

import com.practice.bettingsettlement.exception.BetSettlementException;
import com.practice.bettingsettlement.kafka.dto.EventOutcomeMessage;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Slf4j
@Service
@RequiredArgsConstructor
public class EventOutcomeProducer {

    private static final int SEND_TIMEOUT_SECONDS = 10;

    private final KafkaTemplate<String, EventOutcomeMessage> kafkaTemplate;

    @Value("${kafka.topics.event-outcomes:event-outcomes}")
    private String topic;

    public void publishEventOutcome(EventOutcomeMessage message) {
        log.info("Publishing event outcome to Kafka topic='{}' — eventId={}, eventName={}",
                topic, message.eventId(), message.eventName());

        try {
            SendResult<String, EventOutcomeMessage> result = kafkaTemplate
                    .send(topic, message.eventId(), message)
                    .get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);

            log.info("Event outcome published — eventId={}, partition={}, offset={}",
                    message.eventId(),
                    result.getRecordMetadata().partition(),
                    result.getRecordMetadata().offset());

        } catch (TimeoutException e) {
            throw new BetSettlementException(
                    "Kafka broker did not acknowledge within " + SEND_TIMEOUT_SECONDS + "s — eventId=" + message.eventId(), e);
        } catch (ExecutionException e) {
            throw new BetSettlementException(
                    "Failed to publish event outcome to Kafka — eventId=" + message.eventId(), e.getCause());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new BetSettlementException(
                    "Kafka send interrupted — eventId=" + message.eventId(), e);
        }
    }
}
