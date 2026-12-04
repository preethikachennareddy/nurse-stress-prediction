package com.nurse.stress.prediction.source;

import com.nurse.stress.prediction.model.ParsedRecord;
import com.nurse.stress.prediction.processing.EventValidator;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.DecoderFactory;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.io.InputStream;
import java.util.Base64;

/**
 * Avro decoding + schema/semantic validation in one place.
 *
 * The stock AvroDeserializationSchema throws on a bad message, which fails the
 * whole job and puts it in a restart loop on the same poison message. This
 * deserializer never throws: every message becomes a ParsedRecord, valid or
 * not, and invalid ones are routed to the dead-letter topic downstream.
 *
 * The schema is loaded from schemas/sensor_event.avsc (copied into the jar),
 * the same file the producer uses.
 */
public class SensorRecordDeserializer implements KafkaRecordDeserializationSchema<ParsedRecord> {

    private transient GenericDatumReader<GenericRecord> reader;
    private transient BinaryDecoder decoder;

    @Override
    public void open(DeserializationSchema.InitializationContext context) throws Exception {
        try (InputStream in = getClass().getResourceAsStream("/sensor_event.avsc")) {
            if (in == null) {
                throw new IllegalStateException("sensor_event.avsc not found on classpath");
            }
            reader = new GenericDatumReader<>(new Schema.Parser().parse(in));
        }
    }

    @Override
    public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<ParsedRecord> out) {
        out.collect(parse(record.value()).withSource(
                record.topic(), record.partition(), record.offset(), record.timestamp()));
    }

    ParsedRecord parse(byte[] value) {
        if (value == null || value.length == 0) {
            return invalidRaw("corrupt_avro", "empty message", value, null);
        }
        GenericRecord r;
        try {
            decoder = DecoderFactory.get().binaryDecoder(value, decoder);
            r = reader.read(null, decoder);
            if (!decoder.isEnd()) {
                return invalidRaw("corrupt_avro", "trailing bytes after record", value, null);
            }
        } catch (Exception e) {
            return invalidRaw("corrupt_avro", e.getClass().getSimpleName() + ": " + e.getMessage(), value, null);
        }
        String id = str(r.get("id"));
        ParsedRecord parsed = EventValidator.validate(
                id, str(r.get("datetime")),
                (Float) r.get("X"), (Float) r.get("Y"), (Float) r.get("Z"),
                (Float) r.get("EDA"), (Float) r.get("HR"), (Float) r.get("TEMP"));
        if (!parsed.isValid()) {
            parsed.rawBase64 = Base64.getEncoder().encodeToString(value);
        }
        return parsed;
    }

    private static ParsedRecord invalidRaw(String type, String detail, byte[] value, String id) {
        ParsedRecord p = ParsedRecord.invalid(type, detail, id);
        p.rawBase64 = value == null ? null : Base64.getEncoder().encodeToString(value);
        return p;
    }

    private static String str(Object o) {
        return o == null ? null : o.toString();
    }

    @Override
    public TypeInformation<ParsedRecord> getProducedType() {
        return TypeInformation.of(ParsedRecord.class);
    }
}
