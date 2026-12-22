package com.nurse.stress.prediction.processing;

import com.nurse.stress.prediction.model.ParsedRecord;
import com.nurse.stress.prediction.model.SensorEvent;
import com.nurse.stress.prediction.model.Sites;

import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoField;
import java.util.regex.Pattern;

/**
 * Semantic validation of a decoded event. The Avro schema guarantees types;
 * this checks what the schema cannot: required fields, plausible physiological
 * ranges and a parseable event time.
 *
 * Ranges are deliberately wide (they reject sensor faults, not unusual people):
 *   accelerometer  [-128, 128]  (E4 range is +-2 g in 1/64 g units)
 *   EDA            [0, 100]     microsiemens
 *   HR             [25, 250]    bpm
 *   TEMP           [15, 45]     Celsius (skin)
 */
public final class EventValidator {
    public static final Pattern NURSE_ID = Pattern.compile("^[A-Za-z0-9_-]{1,32}$");

    /** Sensor fields and their inclusive ranges: schemas/data_contract.json (DataContractTest). */
    static final String[] SENSOR_NAMES = {"X", "Y", "Z", "EDA", "HR", "TEMP"};
    static final double[][] RANGES = {{-128, 128}, {-128, 128}, {-128, 128}, {0, 100}, {25, 250}, {15, 45}};
    static final double[] BATTERY_RANGE = {0, 100};

    static final DateTimeFormatter FORMATTER = new DateTimeFormatterBuilder()
            .appendPattern("yyyy-MM-dd HH:mm:ss")
            .optionalStart()
            .appendFraction(ChronoField.NANO_OF_SECOND, 0, 9, true)
            .optionalEnd()
            .toFormatter();

    private EventValidator() {}

    public static ParsedRecord validate(String id, String datetime, Float x, Float y, Float z,
                                        Float eda, Float hr, Float temp) {
        return validate(null, id, datetime, x, y, z, eda, hr, temp);
    }

    /** {@code site} may be null (producers older than the field): the event goes to the default site. */
    public static ParsedRecord validate(String site, String id, String datetime, Float x, Float y, Float z,
                                        Float eda, Float hr, Float temp) {
        return validate(site, id, datetime, x, y, z, eda, hr, temp, null);
    }

    /**
     * {@code battery} (schema v3) may be null. A battery reading outside 0..100 is dropped (NaN),
     * not the event: the battery does not affect scoring.
     */
    public static ParsedRecord validate(String site, String id, String datetime, Float x, Float y, Float z,
                                        Float eda, Float hr, Float temp, Float battery) {
        if (site != null && !Sites.SITE_ID.matcher(site).matches()) {
            return ParsedRecord.invalid("invalid_site", "site=" + site, id);
        }
        if (id == null || !NURSE_ID.matcher(id).matches()) {
            return ParsedRecord.invalid("invalid_id", "id=" + id, null);
        }
        if (datetime == null) {
            return ParsedRecord.invalid("missing_field", "datetime is null", id);
        }
        long eventTime;
        try {
            eventTime = parseTimestamp(datetime);
        } catch (DateTimeParseException e) {
            return ParsedRecord.invalid("bad_timestamp", "cannot parse '" + datetime + "'", id);
        }
        String[] names = SENSOR_NAMES;
        Float[] values = {x, y, z, eda, hr, temp};
        double[][] ranges = RANGES;
        for (int i = 0; i < values.length; i++) {
            if (values[i] == null) {
                return ParsedRecord.invalid("missing_field", names[i] + " is null", id);
            }
            float v = values[i];
            if (Float.isNaN(v) || v < ranges[i][0] || v > ranges[i][1]) {
                return ParsedRecord.invalid("out_of_range",
                        names[i] + "=" + v + " outside [" + ranges[i][0] + ", " + ranges[i][1] + "]", id);
            }
        }
        SensorEvent e = new SensorEvent(id, eventTime, x, y, z, eda, hr, temp, 0L);
        e.site = site == null ? Sites.DEFAULT : site;
        if (battery != null && battery >= BATTERY_RANGE[0] && battery <= BATTERY_RANGE[1]) {
            e.batteryLevel = battery;
        }
        return ParsedRecord.valid(e);
    }

    /** 'yyyy-MM-dd HH:mm:ss[.fraction]', interpreted as UTC. */
    public static long parseTimestamp(String ts) {
        return LocalDateTime.parse(ts, FORMATTER).toInstant(ZoneOffset.UTC).toEpochMilli();
    }
}
