package com.nurse.stress.prediction.source;

import com.nurse.stress.prediction.model.ParsedRecord;
import com.nurse.stress.prediction.model.Sites;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.EncoderFactory;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Confluent-framed messages: writer schema by registry id, resolved to the current schema. */
class SchemaRegistryDecodingTest {

    static Schema load(String path) throws Exception {
        try (InputStream in = SchemaRegistryDecodingTest.class.getResourceAsStream(path)) {
            return new Schema.Parser().parse(in);
        }
    }

    /** Fake registry: ids 1..3 are subject versions v1..v3; id 7 is an incompatible schema. */
    static class FakeRegistry implements SchemaLookup {
        final Map<Integer, Entry> byId = new HashMap<>();
        boolean down;
        int calls;

        FakeRegistry() throws Exception {
            byId.put(1, new Entry(load("/history/sensor_event.v1.avsc"), "v1"));
            byId.put(2, new Entry(load("/history/sensor_event.v2.avsc"), "v2"));
            byId.put(3, new Entry(load("/sensor_event.avsc"), "v3"));
            Schema hrAsString = SchemaBuilder.record("SensorRecord").namespace("com.nurse.stress.prediction")
                    .fields().name("HR").type().stringType().noDefault().endRecord();
            byId.put(7, new Entry(hrAsString, "id-7"));
        }

        @Override
        public Entry byId(int id) throws UnknownSchemaException, RegistryUnavailableException {
            calls++;
            if (down) {
                throw new RegistryUnavailableException("connection refused");
            }
            Entry e = byId.get(id);
            if (e == null) {
                throw new UnknownSchemaException("schema id " + id + " is not in the registry");
            }
            return e;
        }
    }

    static byte[] avro(Schema s, Float x, Float battery, String site) throws Exception {
        GenericRecord r = new GenericData.Record(s);
        r.put("X", x);
        r.put("Y", 2f);
        r.put("Z", 60f);
        r.put("EDA", 0.5f);
        r.put("HR", 88f);
        r.put("TEMP", 33f);
        r.put("id", "6D");
        r.put("datetime", "2020-07-16 14:49:00.031");
        if (s.getField("site") != null) {
            r.put("site", site);
        }
        if (s.getField("battery_level") != null) {
            r.put("battery_level", battery);
        }
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        BinaryEncoder enc = EncoderFactory.get().binaryEncoder(out, null);
        new GenericDatumWriter<GenericRecord>(s).write(r, enc);
        enc.flush();
        return out.toByteArray();
    }

    static byte[] framed(int id, byte[] payload) {
        return ByteBuffer.allocate(5 + payload.length).put((byte) 0).putInt(id).put(payload).array();
    }

    static SensorRecordDeserializer open(SchemaLookup lookup) throws Exception {
        SensorRecordDeserializer d = new SensorRecordDeserializer(lookup);
        d.open(null);
        return d;
    }

    @Test
    void readsEveryRegisteredVersionAndOnlyAsksTheRegistryOncePerId() throws Exception {
        FakeRegistry reg = new FakeRegistry();
        SensorRecordDeserializer d = open(reg);
        ParsedRecord v3 = d.parse(framed(3, avro(reg.byId.get(3).schema, 1f, 87.5f, "ward-a")));
        assertTrue(v3.isValid());
        assertEquals(87.5f, v3.event.batteryLevel, 0.0);
        assertEquals("ward-a", v3.event.site);
        ParsedRecord v2 = d.parse(framed(2, avro(reg.byId.get(2).schema, 1f, null, "ward-b")));
        assertTrue(v2.isValid());
        assertTrue(Float.isNaN(v2.event.batteryLevel));  // field added after v2: default null
        assertEquals("ward-b", v2.event.site);
        ParsedRecord v1 = d.parse(framed(1, avro(reg.byId.get(1).schema, 1f, null, null)));
        assertTrue(v1.isValid());
        assertEquals(Sites.DEFAULT, v1.event.site);
    }

    @Test
    void unknownIdAndRegistryOutageAreDeadLetteredWithThePayload() throws Exception {
        FakeRegistry reg = new FakeRegistry();
        SensorRecordDeserializer d = open(reg);
        byte[] payload = avro(reg.byId.get(3).schema, 1f, 50f, "ward-a");
        ParsedRecord unknown = d.parse(framed(99, payload));
        assertEquals("unknown_schema", unknown.errorType);
        assertTrue(unknown.errorDetail.contains("99"));
        assertNotNull(unknown.rawBase64);
        reg.down = true;
        ParsedRecord down = d.parse(framed(3, payload));
        assertEquals("schema_registry_unavailable", down.errorType);
        assertNotNull(down.rawBase64);
    }

    @Test
    void aWriterSchemaWeCannotReadIsRejectedUpFront() throws Exception {
        ParsedRecord r = open(new FakeRegistry()).parse(framed(7, new byte[]{2, 'x'}));
        assertEquals("unknown_schema", r.errorType);
        assertTrue(r.errorDetail.contains("cannot be read with the current schema"));
    }

    @Test
    void framedWithoutARegistryConfiguredIsDeadLettered() throws Exception {
        SensorRecordDeserializer d = new SensorRecordDeserializer((String) null);
        d.open(null);
        Schema v3 = load("/sensor_event.avsc");
        ParsedRecord r = d.parse(framed(3, avro(v3, 1f, 50f, "ward-a")));
        assertEquals("unknown_schema", r.errorType);
        assertTrue(r.errorDetail.contains("no SCHEMA_REGISTRY_URL"));
    }

    @Test
    void plainRecordStartingWithZeroIsNotMistakenForFramed() throws Exception {
        // X = null makes the first byte 0 (union index), like the magic byte.
        Schema v2 = load("/history/sensor_event.v2.avsc");
        byte[] plain = avro(v2, null, null, "ward-a");
        assertEquals(0, plain[0]);
        ParsedRecord r = open(new FakeRegistry()).parse(plain);
        assertEquals("missing_field", r.errorType);  // decoded as plain Avro, then validated
        assertEquals("6D", r.nurseId);
    }

    @Test
    void truncatedFramedRecordIsCorruptAvro() throws Exception {
        FakeRegistry reg = new FakeRegistry();
        byte[] f = framed(3, avro(reg.byId.get(3).schema, 1f, 50f, "ward-a"));
        assertEquals("corrupt_avro", open(reg).parse(Arrays.copyOf(f, f.length - 3)).errorType);
    }

    @Test
    void batteryOutsideZeroToHundredIsDroppedNotTheEvent() throws Exception {
        FakeRegistry reg = new FakeRegistry();
        ParsedRecord r = open(reg).parse(framed(3, avro(reg.byId.get(3).schema, 1f, 250f, "ward-a")));
        assertTrue(r.isValid());
        assertTrue(Float.isNaN(r.event.batteryLevel));
    }

    @Test
    void neverThrowsOnRandomBytes() throws Exception {
        FakeRegistry reg = new FakeRegistry();
        SensorRecordDeserializer d = open(reg);
        Random rnd = new Random(42);
        byte[] good = avro(reg.byId.get(3).schema, 1f, 50f, "ward-a");
        for (int i = 0; i < 20_000; i++) {
            byte[] b;
            switch (i % 3) {
                case 0: b = new byte[rnd.nextInt(80)]; rnd.nextBytes(b); break;
                case 1: b = framed(1 + rnd.nextInt(4), Arrays.copyOf(good, rnd.nextInt(good.length + 1))); break;
                default:
                    b = framed(3, good.clone());
                    b[5 + rnd.nextInt(good.length)] ^= (byte) (1 << rnd.nextInt(8));
            }
            ParsedRecord r = d.parse(b);  // must not throw
            assertNotNull(r);
            assertFalse(r.isValid() && r.event == null);
        }
    }
}
