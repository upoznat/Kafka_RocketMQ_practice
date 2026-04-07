package com.practice.bettingsettlement.kafka;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;


@Configuration
public class Topics {

    @Value("${kafka.topics.event-outcomes:event-outcomes}")
    private String eventOutcomesTopic;

    @Bean
    public NewTopic eventOutcomesTopic() {
        return TopicBuilder.name(eventOutcomesTopic)
                .partitions(3)
                .replicas(1)
                .build();
    }
}
