package com.nurse.stress.prediction.sink;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.nurse.stress.prediction.model.DeadLetter;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.nio.charset.StandardCharsets;

/** Writes each dead letter as JSON to its target topic, keyed by nurse id. */
public class DeadLetterSerializer implements KafkaRecordSerializationSchema<DeadLetter> {

    private transient ObjectMapper mapper;

    @Override
    public void open(SerializationSchema.InitializationContext context, KafkaSinkContext sinkContext) {
        mapper = new ObjectMapper();
    }

    @Override
    public ProducerRecord<byte[], byte[]> serialize(DeadLetter d, KafkaSinkContext context, Long timestamp) {
        if (mapper == null) {
            mapper = new ObjectMapper();
        }
        try {
            byte[] key = d.nurseId == null ? null : d.nurseId.getBytes(StandardCharsets.UTF_8);
            return new ProducerRecord<>(d.targetTopic, key, mapper.writeValueAsBytes(d));
        } catch (Exception e) {
            throw new IllegalStateException("cannot serialize dead letter", e);
        }
    }
}
