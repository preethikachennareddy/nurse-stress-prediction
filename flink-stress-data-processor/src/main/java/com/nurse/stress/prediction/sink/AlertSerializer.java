package com.nurse.stress.prediction.sink;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.nurse.stress.prediction.model.Alert;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.nio.charset.StandardCharsets;

/** Alerts as snake_case JSON on the alerts topic, keyed by nurse id (per-nurse order is kept). */
public class AlertSerializer implements KafkaRecordSerializationSchema<Alert> {

    private final String topic;
    private transient ObjectMapper mapper;

    public AlertSerializer(String topic) {
        this.topic = topic;
    }

    static ObjectMapper mapper() {
        return new ObjectMapper().setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE);
    }

    public byte[] toJson(Alert a) {
        if (mapper == null) {
            mapper = mapper();
        }
        try {
            return mapper.writeValueAsBytes(a);
        } catch (Exception e) {
            throw new IllegalStateException("cannot serialize alert", e);
        }
    }

    @Override
    public void open(SerializationSchema.InitializationContext context, KafkaSinkContext sinkContext) {
        mapper = mapper();
    }

    @Override
    public ProducerRecord<byte[], byte[]> serialize(Alert a, KafkaSinkContext context, Long timestamp) {
        return new ProducerRecord<>(topic, a.nurseId.getBytes(StandardCharsets.UTF_8), toJson(a));
    }
}
