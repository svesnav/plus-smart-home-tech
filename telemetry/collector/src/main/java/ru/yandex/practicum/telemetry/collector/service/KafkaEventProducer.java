package ru.yandex.practicum.telemetry.collector.service;

import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.apache.avro.specific.SpecificRecordBase;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.telemetry.collector.config.KafkaConfig;
import ru.yandex.practicum.telemetry.collector.config.KafkaConfig.TopicType;

import java.time.Duration;
import java.time.Instant;
import java.util.EnumMap;
import java.util.Map;

@Slf4j
@Component
public class KafkaEventProducer {
    private final Producer<String, SpecificRecordBase> producer;
    private final Map<TopicType, String> topics;

    public KafkaEventProducer(KafkaConfig config) {
        this.topics = new EnumMap<>(config.getProducer().getTopics());
        this.producer = new KafkaProducer<>(config.getProducer().getProperties());
    }

    public void send(SpecificRecordBase event, String hubId, Instant timestamp, TopicType topicType) {
        String topic = topics.get(topicType);
        if (topic == null || topic.isBlank()) {
            throw new IllegalStateException("Топик не настроен для типа: " + topicType);
        }
        long epochMillis = timestamp != null ? timestamp.toEpochMilli() : Instant.now().toEpochMilli();
        ProducerRecord<String, SpecificRecordBase> record =
                new ProducerRecord<>(topic, null, epochMillis, hubId, event);
        log.trace("Отправка сообщения {} в топик {}", event, topic);
        producer.send(record, (metadata, exception) -> {
            if (exception != null) {
                log.error("Ошибка отправки сообщения в топик {} для хаба {}", topic, hubId, exception);
            } else {
                log.trace("Сообщение отправлено в топик {} partition={} offset={}",
                        metadata.topic(), metadata.partition(), metadata.offset());
            }
        });
    }

    @PreDestroy
    public void close() {
        try {
            producer.flush();
        } finally {
            producer.close(Duration.ofSeconds(10));
        }
    }
}
