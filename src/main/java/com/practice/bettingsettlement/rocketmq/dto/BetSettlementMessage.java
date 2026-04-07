package com.practice.bettingsettlement.rocketmq.dto;

import com.practice.bettingsettlement.domain.BetStatus;

import java.math.BigDecimal;

public record BetSettlementMessage(
        Long betId,
        Long userId,
        String eventId,
        String eventMarketId,
        String actualWinnerId,
        String betWinnerId,
        BigDecimal betAmount,
        BetStatus result
) {}
