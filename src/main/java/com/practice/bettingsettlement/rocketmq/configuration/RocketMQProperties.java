package com.practice.bettingsettlement.rocketmq.configuration;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;

@Data
@ConfigurationProperties(prefix = "app.rocketmq")
public class RocketMQProperties {

    private String betSettlementsTopic = "bet-settlements";
    private String producerGroup = "betting-settlement-producer-group";
    private String consumerGroup = "betting-settlement-consumer-group";
}
