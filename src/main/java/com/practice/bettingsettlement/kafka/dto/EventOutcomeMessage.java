package com.practice.bettingsettlement.kafka.dto;


public record EventOutcomeMessage(
        String eventId,
        String eventName,
        String eventWinnerId
) {}
