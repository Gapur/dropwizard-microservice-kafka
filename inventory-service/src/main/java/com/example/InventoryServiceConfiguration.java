package com.example;

import io.dropwizard.core.Configuration;
import com.fasterxml.jackson.annotation.JsonProperty;

public class InventoryServiceConfiguration extends Configuration {
    @JsonProperty("kafka")
    private KafkaConfig kafkaConfig;

    public KafkaConfig getKafkaConfig() {
        return kafkaConfig;
    }

    public static class KafkaConfig {
        @JsonProperty
        private String bootstrapServers;

        @JsonProperty
        private String topic;

        public String getBootstrapServers() {
            return bootstrapServers;
        }

        public void setBootstrapServers(String bootstrapServers) {
            this.bootstrapServers = bootstrapServers;
        }

        public String getTopic() {
            return topic;
        }

        public void setTopic(String topic) {
            this.topic = topic;
        }
    }
}
