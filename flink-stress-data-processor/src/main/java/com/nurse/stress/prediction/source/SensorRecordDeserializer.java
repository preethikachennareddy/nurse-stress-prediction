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
import java.util.ArrayList;
import java.util.List;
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
 *
 * Schema evolution without a registry: messages carry no schema id, so a record
 * that does not decode with the current schema is retried as written with each
 * older schema in schemas/history/ (resolved to the current one, so new fields
 * get their defaults: an old producer's events land in the default site). A
 * message is invalid only if no known version reads it exactly.
 */
public class SensorRecordDeserializer implements KafkaRecordDeserializationSchema<ParsedRecord> {

    static final String[] HISTORY = {"/history/sensor_event.v1.avsc"};

    private transient GenericDatumReader<GenericRecord> reader;
    private transient List<GenericDatumReader<GenericRecord>> olderReaders;
    private transient BinaryDecoder decoder;

    @Override
    public void open(DeserializationSchema.InitializationContext context) throws Exception {
        try (InputStream in = getClass().getResourceAsStream("/sensor_event.avsc")) {
            if (in == null) {
                throw new IllegalStateException("sensor_event.avsc not found on classpath");
            }
            Schema current = new Schema.Parser().parse(in);
            reader = new GenericDatumReader<>(current);
            olderReaders = new ArrayList<>();
            for (String path : HISTORY) {
                try (InputStream old = getClass().getResourceAsStream(path)) {
                    if (old == null) {
                        throw new IllegalStateException(path + " not found on classpath");
                    }
                    olderReaders.add(new GenericDatumReader<>(new Schema.Parser().parse(old), current));
                }
            }
        }
    }

    /** Decodes with the current schema, then with each older one; null if none reads all bytes. */
    private GenericRecord decode(byte[] value, String[] error) {
        List<GenericDatumReader<GenericRecord>> all = new ArrayList<>();
        all.add(reader);
        all.addAll(olderReaders);
        for (GenericDatumReader<GenericRecord> r : all) {
            try {
                decoder = DecoderFactory.get().binaryDecoder(value, decoder);
                GenericRecord rec = r.read(null, decoder);
                if (decoder.isEnd()) {
                    return rec;
                }
                if (error[0] == null) {
                    error[0] = "trailing bytes after record";
                }
            } catch (Exception e) {
                if (error[0] == null) {
                    error[0] = e.getClass().getSimpleName() + ": " + e.getMessage();
                }
            }
        }
        return null;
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
        String[] error = new String[1];
        GenericRecord r = decode(value, error);
        if (r == null) {
            return invalidRaw("corrupt_avro", error[0], value, null);
        }
        String id = str(r.get("id"));
        ParsedRecord parsed = EventValidator.validate(
                str(r.get("site")), id, str(r.get("datetime")),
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
