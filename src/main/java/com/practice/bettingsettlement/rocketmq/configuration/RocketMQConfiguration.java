package com.practice.bettingsettlement.rocketmq.configuration;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Configuration;

import javax.annotation.PostConstruct;

@Slf4j
@Configuration
@EnableConfigurationProperties(RocketMQProperties.class)
public class RocketMQConfiguration {

    @Autowired
    private RocketMQProperties properties;

    @PostConstruct
    public void logConfiguration() {
        log.info("RocketMQ configuration initialized — betSettlementsTopic={}, producerGroup={}, consumerGroup={}",
                properties.getBetSettlementsTopic(),
                properties.getProducerGroup(),
                properties.getConsumerGroup());
    }
}
