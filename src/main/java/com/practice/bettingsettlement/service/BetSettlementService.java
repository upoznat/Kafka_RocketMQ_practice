package com.practice.bettingsettlement.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.practice.bettingsettlement.domain.Bet;
import com.practice.bettingsettlement.domain.BetStatus;
import com.practice.bettingsettlement.domain.OutboxEvent;
import com.practice.bettingsettlement.exception.BetSettlementException;
import com.practice.bettingsettlement.exception.BettingApplicationException;
import com.practice.bettingsettlement.exception.ResourceNotFoundException;
import com.practice.bettingsettlement.kafka.dto.EventOutcomeMessage;
import com.practice.bettingsettlement.repository.BetRepository;
import com.practice.bettingsettlement.repository.OutboxEventRepository;
import com.practice.bettingsettlement.rocketmq.dto.BetSettlementMessage;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.List;

@Slf4j
@Service
@RequiredArgsConstructor
public class BetSettlementService {

    private final BetRepository betRepository;
    private final OutboxEventRepository outboxEventRepository;
    private final ObjectMapper objectMapper;

    @Transactional
    public void processEventOutcome(EventOutcomeMessage outcome) {
        log.info("Processing event outcome — eventId={}, eventName={}, winnerId={}",
                outcome.eventId(), outcome.eventName(), outcome.eventWinnerId());

        List<Bet> pendingBets = betRepository.findByEventIdAndStatus(outcome.eventId(), BetStatus.PENDING);

        if (pendingBets.isEmpty()) {
            log.info("No pending bets found for eventId={}", outcome.eventId());
            return;
        }

        log.info("Found {} pending bet(s) for eventId={} — writing to outbox", pendingBets.size(), outcome.eventId());

        pendingBets.stream()
                .map(bet -> toOutboxEvent(bet, outcome))
                .forEach(outboxEventRepository::save);

        log.info("Outbox events written for eventId={} — relay will forward to RocketMQ", outcome.eventId());
    }

    @Transactional
    public void settleBet(BetSettlementMessage message) {
        Bet bet = betRepository.findById(message.betId())
                .orElseThrow(() -> new ResourceNotFoundException("Bet", message.betId()));

        if (bet.getStatus() != BetStatus.PENDING) {
            throw new BetSettlementException(
                    String.format("Bet %d cannot be settled — current status: %s", bet.getId(), bet.getStatus()));
        }

        bet.setStatus(message.result());
        bet.setSettledAt(LocalDateTime.now());
        betRepository.save(bet);

        log.info("Bet {} settled — userId={}, result={}, amount={}",
                bet.getId(), bet.getUserId(), bet.getStatus(), bet.getBetAmount());
    }

    private OutboxEvent toOutboxEvent(Bet bet, EventOutcomeMessage outcome) {
        BetStatus result = outcome.eventWinnerId().equals(bet.getEventWinnerId())
                ? BetStatus.WON
                : BetStatus.LOST;

        BetSettlementMessage message = new BetSettlementMessage(
                bet.getId(),
                bet.getUserId(),
                bet.getEventId(),
                bet.getEventMarketId(),
                outcome.eventWinnerId(),
                bet.getEventWinnerId(),
                bet.getBetAmount(),
                result
        );

        try {
            return OutboxEvent.builder()
                    .aggregateId(String.valueOf(bet.getId()))
                    .eventType("BET_SETTLEMENT")
                    .payload(objectMapper.writeValueAsString(message))
                    .build();
        } catch (JsonProcessingException ex) {
            throw new BettingApplicationException(
                    "Failed to serialize BetSettlementMessage for betId=" + bet.getId(), ex);
        }
    }

    public List<Bet> getAllBets() {
        return betRepository.findAll();
    }

    public Bet getBetById(Long id) {
        return betRepository.findById(id)
                .orElseThrow(() -> new ResourceNotFoundException("Bet", id));
    }

    public List<Bet> getBetsByUserId(Long userId) {
        return betRepository.findByUserId(userId);
    }
}
