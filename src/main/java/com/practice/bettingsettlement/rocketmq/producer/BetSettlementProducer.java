package com.practice.bettingsettlement.rocketmq.producer;

import com.practice.bettingsettlement.rocketmq.configuration.RocketMQProperties;
import com.practice.bettingsettlement.rocketmq.dto.BetSettlementMessage;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.client.producer.SendStatus;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.springframework.stereotype.Service;

@Slf4j
@Service
@RequiredArgsConstructor
public class BetSettlementProducer {

    private final RocketMQTemplate rocketMQTemplate;
    private final RocketMQProperties properties;

    public void sendBetSettlement(BetSettlementMessage message) {
        String topic = properties.getBetSettlementsTopic();

        try {
            SendResult result = rocketMQTemplate.syncSend(topic, message);

            if (result.getSendStatus() == SendStatus.SEND_OK) {
                log.info("Bet settlement sent successfully — betId={}, msgId={}",
                        message.betId(), result.getMsgId());
            } else {
                log.warn("Bet settlement sent with non-OK status — betId={}, status={}, msgId={}",
                        message.betId(), result.getSendStatus(), result.getMsgId());
                throw new RuntimeException(
                        "RocketMQ returned non-OK status=" + result.getSendStatus() + " for betId=" + message.betId());
            }
        } catch (RuntimeException ex) {
            throw ex;
        } catch (Exception ex) {
            log.error("Failed to send bet settlement — betId={}, error={}",
                    message.betId(), ex.getMessage(), ex);
            throw new RuntimeException("RocketMQ send failed for betId=" + message.betId(), ex);
        }
    }
}
