package com.lucky.frauddetectionsystem.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.stereotype.Component;

@Component
public class KafkaConfig {

    @Bean
    public NewTopic createTopic() {
        return new NewTopic("transactions", 3, (short) 1);
    }

    @Bean
    public NewTopic createFraudTopic() {
        return new NewTopic("fraud-transactions", 3, (short) 1);
    }
}
