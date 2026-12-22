package com.nurse.stress.prediction.alerting;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Java side of tests/fixtures/alert_parity.json (Python side: tests/test_alerts.py). */
class AlertParityTest {

    @Test
    void stateMachineMatchesSharedFixture() throws Exception {
        JsonNode cases = new ObjectMapper().readTree(new File("../tests/fixtures/alert_parity.json")).get("cases");
        assertEquals(6, cases.size());
        for (JsonNode c : cases) {
            JsonNode p = c.get("params");
            AlertParams params = new AlertParams(p.get("threshold_on").asDouble(), p.get("threshold_off").asDouble(),
                    p.get("k_on").asInt(), p.get("k_off").asInt(), p.get("max_gap_ms").asLong());
            AlertState s = new AlertState();
            List<String> got = new ArrayList<>();
            for (JsonNode w : c.get("windows")) {
                for (AlertEvent e : AlertStateMachine.step(s, params, w.get(0).asLong(), w.get(1).asDouble())) {
                    got.add(e.toString());
                }
            }
            List<String> expected = new ArrayList<>();
            for (JsonNode e : c.get("events")) {
                expected.add("[" + e.get(0).asText() + ", " + e.get(1).asText() + ", " + e.get(2).asLong() + ", "
                        + e.get(3).asLong() + "]");
            }
            assertEquals(expected, got, c.get("name").asText());
        }
    }

    @Test
    void invalidParamsAreRejected() {
        assertThrows(IllegalArgumentException.class, () -> new AlertParams(0.5, 0.6, 1, 1, 1000));
        assertThrows(IllegalArgumentException.class, () -> new AlertParams(0.6, 0.4, 0, 1, 1000));
    }
}
