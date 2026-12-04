package com.nurse.stress.prediction.source;

import com.nurse.stress.prediction.model.ParsedRecord;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.EncoderFactory;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Uses the real shared schema (schemas/sensor_event.avsc) and real Avro encoding. */
class SensorRecordDeserializerTest {

    static Schema schema() throws Exception {
        try (InputStream in = SensorRecordDeserializerTest.class.getResourceAsStream("/sensor_event.avsc")) {
            return new Schema.Parser().parse(in);
        }
    }

    static byte[] encode(Float hr, String datetime) throws Exception {
        Schema s = schema();
        GenericRecord r = new GenericData.Record(s);
        r.put("X", 1f);
        r.put("Y", 2f);
        r.put("Z", 60f);
        r.put("EDA", 0.5f);
        r.put("HR", hr);
        r.put("TEMP", 33f);
        r.put("id", "6D");
        r.put("datetime", datetime);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        BinaryEncoder enc = EncoderFactory.get().binaryEncoder(out, null);
        new GenericDatumWriter<GenericRecord>(s).write(r, enc);
        enc.flush();
        return out.toByteArray();
    }

    static SensorRecordDeserializer deserializer() throws Exception {
        SensorRecordDeserializer d = new SensorRecordDeserializer();
        d.open(null);
        return d;
    }

    @Test
    void decodesValidRecord() throws Exception {
        ParsedRecord r = deserializer().parse(encode(88f, "2020-07-16 14:49:00.031"));
        assertTrue(r.isValid());
        assertEquals(88f, r.event.hr, 0.0);
        assertEquals(1594910940031L, r.event.eventTimeMs);
    }

    @Test
    void truncatedBytesBecomeCorruptAvroNotAnException() throws Exception {
        byte[] good = encode(88f, "2020-07-16 14:49:00.031");
        ParsedRecord r = deserializer().parse(Arrays.copyOf(good, 3));
        assertEquals("corrupt_avro", r.errorType);
        assertTrue(r.rawBase64 != null && !r.rawBase64.isEmpty());
    }

    @Test
    void trailingGarbageIsRejected() throws Exception {
        byte[] good = encode(88f, "2020-07-16 14:49:00.031");
        byte[] longer = Arrays.copyOf(good, good.length + 4);
        assertEquals("corrupt_avro", deserializer().parse(longer).errorType);
    }

    @Test
    void semanticErrorsAreClassified() throws Exception {
        assertEquals("missing_field", deserializer().parse(encode(null, "2020-07-16 14:49:00")).errorType);
        assertEquals("out_of_range", deserializer().parse(encode(999f, "2020-07-16 14:49:00")).errorType);
        assertEquals("bad_timestamp", deserializer().parse(encode(80f, "not-a-timestamp")).errorType);
        assertEquals("corrupt_avro", deserializer().parse(new byte[0]).errorType);
    }
}
