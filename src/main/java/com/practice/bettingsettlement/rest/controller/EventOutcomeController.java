package com.practice.bettingsettlement.rest.controller;

import com.practice.bettingsettlement.domain.Bet;
import com.practice.bettingsettlement.kafka.dto.EventOutcomeMessage;
import com.practice.bettingsettlement.kafka.producer.EventOutcomeProducer;
import com.practice.bettingsettlement.rest.dto.ApiResponse;
import com.practice.bettingsettlement.rest.dto.EventOutcomeRequest;
import com.practice.bettingsettlement.service.BetSettlementService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import javax.validation.Valid;
import java.util.List;

@Slf4j
@RestController
@RequiredArgsConstructor
public class EventOutcomeController {

    private final EventOutcomeProducer eventOutcomeProducer;
    private final BetSettlementService betSettlementService;

    @PostMapping("/event-outcomes/publish")
    public ResponseEntity<ApiResponse<String>> publishEventOutcome(
            @Valid @RequestBody EventOutcomeRequest request) {

        log.info("Publishing event outcome — eventId={}, eventName={}, winnerId={}",
                request.eventId(), request.eventName(), request.eventWinnerId());

        EventOutcomeMessage message = new EventOutcomeMessage(
                request.eventId(),
                request.eventName(),
                request.eventWinnerId()
        );

        eventOutcomeProducer.publishEventOutcome(message);

        return ResponseEntity.ok(
                ApiResponse.success("Event outcome published to Kafka — eventId=" + request.eventId()));
    }

    @GetMapping("/bets")
    public ResponseEntity<ApiResponse<List<Bet>>> getAllBets() {
        return ResponseEntity.ok(ApiResponse.success("All bets", betSettlementService.getAllBets()));
    }

    @GetMapping("/bets/{id}")
    public ResponseEntity<ApiResponse<Bet>> getBetById(@PathVariable Long id) {
        return ResponseEntity.ok(ApiResponse.success(betSettlementService.getBetById(id)));
    }

    @GetMapping("/bets/user/{userId}")
    public ResponseEntity<ApiResponse<List<Bet>>> getBetsByUser(@PathVariable Long userId) {
        return ResponseEntity.ok(ApiResponse.success(
                "Bets for userId=" + userId, betSettlementService.getBetsByUserId(userId)));
    }
}
