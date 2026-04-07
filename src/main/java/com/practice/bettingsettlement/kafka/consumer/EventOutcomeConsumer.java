package com.practice.bettingsettlement.kafka.consumer;

import com.practice.bettingsettlement.kafka.dto.EventOutcomeMessage;
import com.practice.bettingsettlement.service.BetSettlementService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

@Slf4j
@Service
@RequiredArgsConstructor
public class EventOutcomeConsumer {

    private final BetSettlementService betSettlementService;

    @KafkaListener(
            topics = "${kafka.topics.event-outcomes:event-outcomes}",
            groupId = "${spring.kafka.consumer.group-id:betting-settlement-consumer-group}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consume(
            @Payload EventOutcomeMessage message,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_PARTITION_ID) int partition,
            @Header(KafkaHeaders.OFFSET) long offset) {

        log.info("Received event outcome from Kafka — topic={}, partition={}, offset={}, eventId={}",
                topic, partition, offset, message.eventId());

        betSettlementService.processEventOutcome(message);
    }
}
