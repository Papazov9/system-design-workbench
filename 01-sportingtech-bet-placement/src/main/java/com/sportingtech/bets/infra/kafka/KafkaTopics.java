package com.sportingtech.bets.infra.kafka;

public final class KafkaTopics {

    public static final String BETS_PLACED   = "bets.placed.v1";
    public static final String BETS_VOIDED   = "bets.voided.v1";
    public static final String BETS_REJECTED = "bets.rejected.v1";
    public static final String ODDS_CHANGED  = "odds.changed.v1";

    private KafkaTopics() {}

    /** Maps an outbox eventType to its destination topic. */
    public static String topicFor(String eventType) {
        return switch (eventType) {
            case "BET_PLACED"   -> BETS_PLACED;
            case "BET_VOIDED"   -> BETS_VOIDED;
            case "BET_REJECTED" -> BETS_REJECTED;
            default -> throw new IllegalArgumentException("no topic mapping for " + eventType);
        };
    }
}
