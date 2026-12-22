package com.nurse.stress.prediction.source;

import com.nurse.stress.prediction.model.ParsedRecord;
import com.nurse.stress.prediction.processing.EventValidator;
import org.apache.avro.Schema;
import org.apache.avro.SchemaCompatibility;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.DecoderFactory;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.io.InputStream;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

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
 * Two wire formats:
 * <ul>
 *   <li>Confluent framing (magic byte 0, 4-byte schema id, Avro): the writer schema is fetched
 *   from the Schema Registry by id (cached) and resolved to the current schema, so fields a
 *   writer does not have get their defaults. Unknown id: {@code unknown_schema}; registry
 *   not reachable: {@code schema_registry_unavailable} (the payload is kept in the dead
 *   letter, so the record can be replayed once the registry is back).</li>
 *   <li>Plain Avro, no schema id (producers from before the registry): decoded with the
 *   current schema, then as written with each older schema in schemas/history/.</li>
 * </ul>
 * A plain record whose first field is null also starts with byte 0, so a message that fails
 * as framed is retried as plain before it is rejected. A message is invalid only if no path
 * reads it exactly (all bytes consumed).
 */
public class SensorRecordDeserializer implements KafkaRecordDeserializationSchema<ParsedRecord> {

    static final String[] HISTORY = {"/history/sensor_event.v2.avsc", "/history/sensor_event.v1.avsc"};
    public static final String SUBJECT = "stress-topic-value";

    /** Schema Registry URL; null = plain Avro only (framed messages are dead-lettered). */
    private final String registryUrl;
    private transient SchemaLookup lookup;
    private transient Schema current;
    private transient Map<Integer, GenericDatumReader<GenericRecord>> framedReaders;
    private transient MetricGroup metrics;
    private transient Map<String, Counter> decodedBy;

    private transient GenericDatumReader<GenericRecord> reader;
    private transient List<GenericDatumReader<GenericRecord>> olderReaders;
    private transient BinaryDecoder decoder;

    public SensorRecordDeserializer() {
        this((String) null);
    }

    public SensorRecordDeserializer(String registryUrl) {
        this.registryUrl = registryUrl == null || registryUrl.isBlank() ? null : registryUrl;
    }

    /** For tests: a lookup instead of an HTTP registry. Call {@link #open} before use. */
    SensorRecordDeserializer(SchemaLookup lookup) {
        this.registryUrl = null;
        this.lookup = lookup;
    }

    @Override
    public void open(DeserializationSchema.InitializationContext context) throws Exception {
        if (lookup == null && registryUrl != null) {
            lookup = new RegistrySchemaLookup(registryUrl, SUBJECT);
        }
        framedReaders = new HashMap<>();
        decodedBy = new HashMap<>();
        metrics = context == null ? null : context.getMetricGroup();
        try (InputStream in = getClass().getResourceAsStream("/sensor_event.avsc")) {
            if (in == null) {
                throw new IllegalStateException("sensor_event.avsc not found on classpath");
            }
            current = new Schema.Parser().parse(in);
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

    /** Counts decoded events per writer schema ("v3", "unframed"): label writer_schema in Prometheus. */
    private void count(String label) {
        if (metrics == null) {
            return;
        }
        decodedBy.computeIfAbsent(label, l -> metrics.addGroup("writer_schema", l).counter("stressEventsDecoded")).inc();
    }

    /** Framed message: [error type, detail] on failure, null on success (record in out[0]). */
    private String[] decodeFramed(byte[] value, GenericRecord[] out, String[] label) {
        int id = ByteBuffer.wrap(value, 1, 4).getInt();
        if (lookup == null) {
            return new String[]{"unknown_schema", "framed message (schema id " + id + ") but no SCHEMA_REGISTRY_URL"};
        }
        SchemaLookup.Entry entry;
        try {
            entry = lookup.byId(id);
        } catch (SchemaLookup.UnknownSchemaException e) {
            return new String[]{"unknown_schema", e.getMessage()};
        } catch (SchemaLookup.RegistryUnavailableException e) {
            return new String[]{"schema_registry_unavailable", e.getMessage()};
        } catch (RuntimeException e) {
            return new String[]{"schema_registry_unavailable", e.getClass().getSimpleName() + ": " + e.getMessage()};
        }
        GenericDatumReader<GenericRecord> r = framedReaders.get(id);
        if (r == null) {
            SchemaCompatibility.SchemaPairCompatibility c =
                    SchemaCompatibility.checkReaderWriterCompatibility(current, entry.schema);
            if (c.getType() != SchemaCompatibility.SchemaCompatibilityType.COMPATIBLE) {
                return new String[]{"unknown_schema", "schema id " + id + " (" + entry.label
                        + ") cannot be read with the current schema: " + c.getDescription()};
            }
            r = new GenericDatumReader<>(entry.schema, current);
            framedReaders.put(id, r);
        }
        try {
            decoder = DecoderFactory.get().binaryDecoder(value, 5, value.length - 5, decoder);
            GenericRecord rec = r.read(null, decoder);
            if (!decoder.isEnd()) {
                return new String[]{"corrupt_avro", "trailing bytes after record (schema " + entry.label + ")"};
            }
            out[0] = rec;
            label[0] = entry.label;
            return null;
        } catch (Exception e) {
            return new String[]{"corrupt_avro", e.getClass().getSimpleName() + ": " + e.getMessage()
                    + " (schema " + entry.label + ")"};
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
        GenericRecord r = null;
        String label = "unframed";
        String[] framedError = null;
        if (value.length >= 5 && value[0] == 0) {
            GenericRecord[] out = new GenericRecord[1];
            String[] lbl = new String[1];
            framedError = decodeFramed(value, out, lbl);
            if (framedError == null) {
                r = out[0];
                label = lbl[0];
            }
        }
        if (r == null) {
            String[] error = new String[1];
            r = decode(value, error);
            if (r == null) {
                return framedError != null ? invalidRaw(framedError[0], framedError[1], value, null)
                        : invalidRaw("corrupt_avro", error[0], value, null);
            }
        }
        count(label);
        String id = str(r.get("id"));
        ParsedRecord parsed = EventValidator.validate(
                str(r.get("site")), id, str(r.get("datetime")),
                (Float) r.get("X"), (Float) r.get("Y"), (Float) r.get("Z"),
                (Float) r.get("EDA"), (Float) r.get("HR"), (Float) r.get("TEMP"),
                (Float) r.get("battery_level"));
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
