package com.practice.bettingsettlement.scheduler;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.practice.bettingsettlement.domain.OutboxEvent;
import com.practice.bettingsettlement.domain.OutboxStatus;
import com.practice.bettingsettlement.repository.OutboxEventRepository;
import com.practice.bettingsettlement.rocketmq.dto.BetSettlementMessage;
import com.practice.bettingsettlement.rocketmq.producer.BetSettlementProducer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import net.javacrumbs.shedlock.spring.annotation.SchedulerLock;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.domain.PageRequest;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.util.List;

@Slf4j
@Component
@RequiredArgsConstructor
public class OutboxEventJob {

    private final OutboxEventRepository outboxEventRepository;
    private final BetSettlementProducer betSettlementProducer;
    private final ObjectMapper objectMapper;

    @Value("${outbox.relay.max-retries:5}")
    private int maxRetries;

    @Value("${outbox.relay.batch-size:100}")
    private int batchSize;

    @Scheduled(fixedDelayString = "${outbox.relay.poll-interval-ms:5000}")
    @SchedulerLock(
            name = "outboxEventRelay",
            lockAtMostFor = "${shedlock.relay.lock-at-most-for:PT1M}",
            lockAtLeastFor = "${shedlock.relay.lock-at-least-for:PT4S}"
    )
    public void relayPendingEvents() {
        List<OutboxEvent> pending = outboxEventRepository.findByStatusOrderByCreatedAtAsc(
                OutboxStatus.PENDING, PageRequest.of(0, batchSize));

        if (pending.isEmpty()) {
            return;
        }

        log.debug("Outbox relay — processing {} pending event(s)", pending.size());

        pending.forEach(this::relaySingleEvent);
    }

    private void relaySingleEvent(OutboxEvent event) {
        try {
            BetSettlementMessage message = objectMapper.readValue(event.getPayload(), BetSettlementMessage.class);

            betSettlementProducer.sendBetSettlement(message);

            event.setStatus(OutboxStatus.SENT);
            event.setProcessedAt(LocalDateTime.now());
            outboxEventRepository.save(event);

            log.info("Outbox event relayed — id={}, aggregateId={}", event.getId(), event.getAggregateId());

        } catch (JsonProcessingException ex) {
            log.error("Outbox event has unparseable payload — marking FAILED immediately, id={}", event.getId(), ex);
            failEvent(event);

        } catch (Exception ex) {
            int attempts = event.getRetryCount() + 1;
            log.warn("Outbox event relay failed (attempt {}/{}) — id={}, error={}",
                    attempts, maxRetries, event.getId(), ex.getMessage());

            event.setRetryCount(attempts);

            if (attempts >= maxRetries) {
                log.error("Outbox event exhausted all retries — marking FAILED, id={}, aggregateId={}",
                        event.getId(), event.getAggregateId());
                failEvent(event);
            } else {
                outboxEventRepository.save(event);
            }
        }
    }

    private void failEvent(OutboxEvent event) {
        event.setStatus(OutboxStatus.FAILED);
        event.setProcessedAt(LocalDateTime.now());
        outboxEventRepository.save(event);
    }
}
