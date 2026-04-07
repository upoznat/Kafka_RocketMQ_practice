package com.practice.bettingsettlement.rocketmq.consumer;

import com.practice.bettingsettlement.rocketmq.dto.BetSettlementMessage;
import com.practice.bettingsettlement.service.BetSettlementService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.springframework.stereotype.Service;

@Slf4j
@Service
@RequiredArgsConstructor
@RocketMQMessageListener(
        topic = "${app.rocketmq.bet-settlements-topic:bet-settlements}",
        consumerGroup = "${app.rocketmq.consumer-group:betting-settlement-consumer-group}"
)
public class BetSettlementConsumer implements RocketMQListener<BetSettlementMessage> {

    private final BetSettlementService betSettlementService;

    @Override
    public void onMessage(BetSettlementMessage message) {
        log.info("Received bet settlement from RocketMQ — betId={}, userId={}, result={}",
                message.betId(), message.userId(), message.result());

        betSettlementService.settleBet(message);

        log.info("Bet settlement processed successfully — betId={}", message.betId());
    }
}
