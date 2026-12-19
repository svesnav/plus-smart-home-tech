package ru.yandex.practicum.telemetry.collector.config;

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.EnumMap;
import java.util.Map;
import java.util.Properties;

@Getter
@Setter
@ConfigurationProperties("collector.kafka")
public class KafkaConfig {
    private ProducerConfig producer = new ProducerConfig();

    @Getter
    @Setter
    public static class ProducerConfig {
        private Properties properties = new Properties();
        private Map<TopicType, String> topics = new EnumMap<>(TopicType.class);
    }

    public enum TopicType {
        SENSORS_EVENTS,
        HUBS_EVENTS
    }
}
