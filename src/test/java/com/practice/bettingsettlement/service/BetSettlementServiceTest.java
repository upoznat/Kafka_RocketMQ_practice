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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class BetSettlementServiceTest {

    @Mock private BetRepository betRepository;
    @Mock private OutboxEventRepository outboxEventRepository;
    @Mock private ObjectMapper objectMapper;

    @InjectMocks
    private BetSettlementService betSettlementService;

    @Test
    void processEventOutcome_whenPendingBetsExist_savesOneOutboxEventPerBet() throws JsonProcessingException {
        Bet bet1 = buildBet(1L, "EVT-001", "TEAM_A");
        Bet bet2 = buildBet(2L, "EVT-001", "TEAM_B");
        EventOutcomeMessage outcome = new EventOutcomeMessage("EVT-001", "Event A", "TEAM_A");

        when(betRepository.findByEventIdAndStatus("EVT-001", BetStatus.PENDING)).thenReturn(List.of(bet1, bet2));
        when(objectMapper.writeValueAsString(any())).thenReturn("{\"betId\":1}");

        betSettlementService.processEventOutcome(outcome);

        verify(outboxEventRepository, times(2)).save(any(OutboxEvent.class));
    }

    @Test
    void processEventOutcome_whenNoPendingBets_savesNoOutboxEvents() {
        when(betRepository.findByEventIdAndStatus(anyString(), eq(BetStatus.PENDING))).thenReturn(List.of());

        betSettlementService.processEventOutcome(new EventOutcomeMessage("EVT-UNKNOWN", "No Bets", "TEAM_X"));

        verifyNoInteractions(outboxEventRepository);
    }

    @Test
    void processEventOutcome_whenBetPickMatchesWinner_setsResultWonInPayload() throws JsonProcessingException {
        Bet bet = buildBet(1L, "EVT-001", "TEAM_A");
        EventOutcomeMessage outcome = new EventOutcomeMessage("EVT-001", "Event A", "TEAM_A");

        when(betRepository.findByEventIdAndStatus("EVT-001", BetStatus.PENDING)).thenReturn(List.of(bet));
        when(objectMapper.writeValueAsString(any(BetSettlementMessage.class))).thenReturn("{}");

        betSettlementService.processEventOutcome(outcome);

        ArgumentCaptor<BetSettlementMessage> captor = ArgumentCaptor.forClass(BetSettlementMessage.class);
        verify(objectMapper).writeValueAsString(captor.capture());
        assertThat(captor.getValue().result()).isEqualTo(BetStatus.WON);
    }

    @Test
    void processEventOutcome_whenBetPickDoesNotMatchWinner_setsResultLostInPayload() throws JsonProcessingException {
        Bet bet = buildBet(1L, "EVT-001", "TEAM_B");
        EventOutcomeMessage outcome = new EventOutcomeMessage("EVT-001", "Event A", "TEAM_A");

        when(betRepository.findByEventIdAndStatus("EVT-001", BetStatus.PENDING)).thenReturn(List.of(bet));
        when(objectMapper.writeValueAsString(any(BetSettlementMessage.class))).thenReturn("{}");

        betSettlementService.processEventOutcome(outcome);

        ArgumentCaptor<BetSettlementMessage> captor = ArgumentCaptor.forClass(BetSettlementMessage.class);
        verify(objectMapper).writeValueAsString(captor.capture());
        assertThat(captor.getValue().result()).isEqualTo(BetStatus.LOST);
    }

    @Test
    void processEventOutcome_whenSerializationFails_throwsBettingApplicationException() throws JsonProcessingException {
        Bet bet = buildBet(1L, "EVT-001", "TEAM_A");
        EventOutcomeMessage outcome = new EventOutcomeMessage("EVT-001", "Event A", "TEAM_A");

        when(betRepository.findByEventIdAndStatus("EVT-001", BetStatus.PENDING)).thenReturn(List.of(bet));
        when(objectMapper.writeValueAsString(any())).thenThrow(new JsonProcessingException("bad json") {});

        assertThatThrownBy(() -> betSettlementService.processEventOutcome(outcome))
                .isInstanceOf(BettingApplicationException.class)
                .hasMessageContaining("betId=1");

        verify(outboxEventRepository, never()).save(any());
    }

    @Test
    void processEventOutcome_outboxEventContainsCorrectAggregateId() throws JsonProcessingException {
        Bet bet = buildBet(42L, "EVT-001", "TEAM_A");
        EventOutcomeMessage outcome = new EventOutcomeMessage("EVT-001", "Event A", "TEAM_A");

        when(betRepository.findByEventIdAndStatus("EVT-001", BetStatus.PENDING)).thenReturn(List.of(bet));
        when(objectMapper.writeValueAsString(any())).thenReturn("{}");

        betSettlementService.processEventOutcome(outcome);

        ArgumentCaptor<OutboxEvent> captor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxEventRepository).save(captor.capture());
        assertThat(captor.getValue().getAggregateId()).isEqualTo("42");
        assertThat(captor.getValue().getEventType()).isEqualTo("BET_SETTLEMENT");
    }

    @Test
    void settleBet_whenResultIsWon_persistsWonStatus() {
        Bet bet = buildBet(1L, "EVT-001", "TEAM_A");
        BetSettlementMessage msg = buildSettlementMsg(1L, BetStatus.WON);

        when(betRepository.findById(1L)).thenReturn(Optional.of(bet));

        betSettlementService.settleBet(msg);

        assertThat(bet.getStatus()).isEqualTo(BetStatus.WON);
        assertThat(bet.getSettledAt()).isNotNull();
        verify(betRepository).save(bet);
    }

    @Test
    void settleBet_whenResultIsLost_persistsLostStatus() {
        Bet bet = buildBet(1L, "EVT-001", "TEAM_B");
        BetSettlementMessage msg = buildSettlementMsg(1L, BetStatus.LOST);

        when(betRepository.findById(1L)).thenReturn(Optional.of(bet));

        betSettlementService.settleBet(msg);

        assertThat(bet.getStatus()).isEqualTo(BetStatus.LOST);
        verify(betRepository).save(bet);
    }

    @Test
    void settleBet_whenBetAlreadySettled_throwsBetSettlementException_andDoesNotSave() {
        Bet bet = buildBet(1L, "EVT-001", "TEAM_A");
        bet.setStatus(BetStatus.WON);
        BetSettlementMessage msg = buildSettlementMsg(1L, BetStatus.WON);

        when(betRepository.findById(1L)).thenReturn(Optional.of(bet));

        assertThatThrownBy(() -> betSettlementService.settleBet(msg))
                .isInstanceOf(BetSettlementException.class)
                .hasMessageContaining("cannot be settled")
                .hasMessageContaining("WON");

        verify(betRepository, never()).save(any());
    }

    @Test
    void settleBet_whenBetNotFound_throwsResourceNotFoundException() {
        when(betRepository.findById(99L)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> betSettlementService.settleBet(buildSettlementMsg(99L, BetStatus.WON)))
                .isInstanceOf(ResourceNotFoundException.class);
    }

    private Bet buildBet(Long id, String eventId, String eventWinnerId) {
        return Bet.builder()
                .id(id)
                .userId(1L)
                .eventId(eventId)
                .eventMarketId("MATCH_RESULT")
                .eventWinnerId(eventWinnerId)
                .betAmount(BigDecimal.TEN)
                .status(BetStatus.PENDING)
                .build();
    }

    private BetSettlementMessage buildSettlementMsg(Long betId, BetStatus result) {
        return new BetSettlementMessage(
                betId, 1L, "EVT-001", "MATCH_RESULT",
                "TEAM_A", "TEAM_A", BigDecimal.TEN, result);
    }
}
