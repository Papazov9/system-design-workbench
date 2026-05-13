package com.sportingtech.bets.config;

import com.sportingtech.bets.infra.kafka.KafkaTopics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class KafkaConfig {

    /**
     * Auto-create topics on startup. In production these are usually created
     * out-of-band (Terraform, an admin job, or platform team) — but for local
     * dev this saves a step.
     */
    @Bean
    NewTopic betsPlaced()  { return new NewTopic(KafkaTopics.BETS_PLACED,   8, (short) 1); }
    @Bean
    NewTopic betsVoided()  { return new NewTopic(KafkaTopics.BETS_VOIDED,   4, (short) 1); }
    @Bean
    NewTopic betsRejected(){ return new NewTopic(KafkaTopics.BETS_REJECTED, 4, (short) 1); }
    @Bean
    NewTopic oddsChanged() { return new NewTopic(KafkaTopics.ODDS_CHANGED,  16, (short) 1); }
}
