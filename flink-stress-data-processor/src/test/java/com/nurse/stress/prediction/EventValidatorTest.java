package com.nurse.stress.prediction;

import com.nurse.stress.prediction.model.ParsedRecord;
import com.nurse.stress.prediction.processing.EventValidator;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class EventValidatorTest {

    private static ParsedRecord v(String id, String ts, Float hr, Float temp) {
        return EventValidator.validate(id, ts, 1f, -2f, 60f, 0.5f, hr, temp);
    }

    @Test
    void acceptsValidEventAndParsesUtcMillis() {
        ParsedRecord r = v("6D", "2020-07-16 14:49:00.031", 88f, 33f);
        assertTrue(r.isValid());
        assertEquals(1594910940031L, r.event.eventTimeMs);
        assertEquals("6D", r.event.id);
    }

    @Test
    void acceptsNanosecondTimestampsFromSourceData() {
        assertEquals(1594910940031L, EventValidator.parseTimestamp("2020-07-16 14:49:00.031249920"));
        assertEquals(1594910940000L, EventValidator.parseTimestamp("2020-07-16 14:49:00"));
    }

    @Test
    void rejectsMissingField() {
        ParsedRecord r = v("6D", "2020-07-16 14:49:00.000", null, 33f);
        assertFalse(r.isValid());
        assertEquals("missing_field", r.errorType);
    }

    @Test
    void rejectsOutOfRange() {
        assertEquals("out_of_range", v("6D", "2020-07-16 14:49:00.000", 999f, 33f).errorType);
        assertEquals("out_of_range", v("6D", "2020-07-16 14:49:00.000", 0f, 33f).errorType);
        assertEquals("out_of_range", v("6D", "2020-07-16 14:49:00.000", 80f, Float.NaN).errorType);
    }

    @Test
    void rejectsBadTimestampInsteadOfUsingWallClock() {
        ParsedRecord r = v("6D", "not-a-timestamp", 80f, 33f);
        assertEquals("bad_timestamp", r.errorType);
    }

    @Test
    void rejectsUnsafeNurseIds() {
        assertEquals("invalid_id", v("6D' OR 1=1", "2020-07-16 14:49:00", 80f, 33f).errorType);
        assertEquals("invalid_id", v(null, "2020-07-16 14:49:00", 80f, 33f).errorType);
    }
}
