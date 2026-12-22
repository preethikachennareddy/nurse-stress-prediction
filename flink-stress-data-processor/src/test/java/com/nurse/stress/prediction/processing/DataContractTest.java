package com.nurse.stress.prediction.processing;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.nurse.stress.prediction.config.JobConfig;
import com.nurse.stress.prediction.model.ParsedRecord;
import com.nurse.stress.prediction.model.Sites;
import java.io.InputStream;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * EventValidator and the job's timeliness settings against schemas/data_contract.json, the file
 * the Python validation and the pandera training checks are built from (tests/test_data_contract.py).
 */
class DataContractTest {
    private static JsonNode fields;
    private static JsonNode contract;

    @BeforeAll
    static void load() throws Exception {
        try (InputStream in = DataContractTest.class.getResourceAsStream("/data_contract.json")) {
            assertNotNull(in, "data_contract.json is not on the classpath (pom.xml resources)");
            contract = new ObjectMapper().readTree(in);
        }
        fields = contract.path("event").path("fields");
    }

    @Test
    void sensorRangesMatchTheContract() {
        for (int i = 0; i < EventValidator.SENSOR_NAMES.length; i++) {
            JsonNode f = fields.path(EventValidator.SENSOR_NAMES[i]);
            assertEquals(f.path("min").asDouble(), EventValidator.RANGES[i][0], EventValidator.SENSOR_NAMES[i]);
            assertEquals(f.path("max").asDouble(), EventValidator.RANGES[i][1], EventValidator.SENSOR_NAMES[i]);
        }
        assertEquals(fields.path("battery_level").path("min").asDouble(), EventValidator.BATTERY_RANGE[0]);
        assertEquals(fields.path("battery_level").path("max").asDouble(), EventValidator.BATTERY_RANGE[1]);
    }

    @Test
    void idPatternsAndDefaultSiteMatchTheContract() {
        assertEquals(fields.path("id").path("pattern").asText(), EventValidator.NURSE_ID.pattern());
        assertEquals(fields.path("site").path("pattern").asText(), Sites.SITE_ID.pattern());
        assertEquals(fields.path("site").path("default").asText(), Sites.DEFAULT);
    }

    @Test
    void boundariesAreInclusive() {
        for (int i = 0; i < EventValidator.SENSOR_NAMES.length; i++) {
            float lo = (float) EventValidator.RANGES[i][0];
            float hi = (float) EventValidator.RANGES[i][1];
            assertTrue(validate(i, lo).isValid(), EventValidator.SENSOR_NAMES[i] + " min");
            assertTrue(validate(i, hi).isValid(), EventValidator.SENSOR_NAMES[i] + " max");
            ParsedRecord below = validate(i, lo - 0.5f);
            assertFalse(below.isValid(), EventValidator.SENSOR_NAMES[i] + " below min");
            assertEquals("out_of_range", below.errorType);
            assertFalse(validate(i, hi + 0.5f).isValid(), EventValidator.SENSOR_NAMES[i] + " above max");
        }
    }

    @Test
    void timelinessMatchesTheContract() {
        JobConfig c = new JobConfig();
        assertEquals(contract.path("timeliness").path("out_of_orderness_ms").asLong(), c.outOfOrdernessMs);
        assertEquals(contract.path("timeliness").path("allowed_lateness_ms").asLong(), c.allowedLatenessMs);
    }

    private static ParsedRecord validate(int sensor, float value) {
        Float[] v = {1f, 1f, 1f, 1f, 70f, 33f};
        v[sensor] = value;
        return EventValidator.validate("ward-a", "6D", "2020-07-08 14:03:00.250", v[0], v[1], v[2], v[3], v[4], v[5]);
    }
}
