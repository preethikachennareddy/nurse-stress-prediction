package com.nurse.stress.prediction.alerting;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.nurse.stress.prediction.config.JobConfig;
import org.junit.jupiter.api.Test;

import java.io.File;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class SiteAlertParamsTest {

    static JsonNode json(String s) throws Exception {
        return new ObjectMapper().readTree(s);
    }

    static final String MODEL = "{\"threshold_on\": 0.65, \"threshold_off\": 0.5, \"k_on\": 3, \"k_off\": 2}";

    @Test
    void siteOverridesOnlyTheFieldsItSetsAndUnknownSitesUseTheModelRule() throws Exception {
        SiteAlertParams p = SiteAlertParams.resolve(new JobConfig(), json(MODEL), json(
                "{\"sites\": {\"ward-a\": {\"display_name\": \"Ward A\", \"alerting\": {\"threshold_on\": 0.8}},"
                        + " \"ward-b\": {\"alerting\": {\"k_on\": 5}}, \"ward-c\": {}}}"));
        assertEquals(0.8, p.forSite("ward-a").thresholdOn, 0.0);
        assertEquals(3, p.forSite("ward-a").kOn);
        assertEquals(0.65, p.forSite("ward-b").thresholdOn, 0.0);
        assertEquals(5, p.forSite("ward-b").kOn);
        assertEquals(0.65, p.forSite("ward-c").thresholdOn, 0.0);
        assertEquals(0.65, p.forSite("not-configured").thresholdOn, 0.0);
        assertEquals(0.65, p.forSite("default").thresholdOn, 0.0);
    }

    @Test
    void envOverridesEverySite() throws Exception {
        JobConfig cfg = new JobConfig();
        cfg.alertThresholdOn = 0.0;
        cfg.alertThresholdOff = 0.0;
        SiteAlertParams p = SiteAlertParams.resolve(cfg, json(MODEL),
                json("{\"sites\": {\"ward-a\": {\"alerting\": {\"threshold_on\": 0.8, \"k_on\": 1}}}}"));
        assertEquals(0.0, p.forSite("ward-a").thresholdOn, 0.0);
        assertEquals(1, p.forSite("ward-a").kOn);
        assertEquals(0.0, p.forSite("elsewhere").thresholdOn, 0.0);
    }

    @Test
    void badSitesFileFailsAtStartupNotSilently() throws Exception {
        assertThrows(IllegalArgumentException.class, () -> SiteAlertParams.resolve(new JobConfig(), null,
                json("{\"sites\": {\"Ward A\": {}}}")));
        // threshold_off above threshold_on is invalid for that site.
        assertThrows(IllegalArgumentException.class, () -> SiteAlertParams.resolve(new JobConfig(), json(MODEL),
                json("{\"sites\": {\"ward-a\": {\"alerting\": {\"threshold_off\": 0.9}}}}")));
    }

    @Test
    void theRepositorySitesFilesAreValid() throws Exception {
        for (String name : new String[] {"../config/sites.json", "../config/sites.ci.json"}) {
            JsonNode doc = new ObjectMapper().readTree(new File(name));
            SiteAlertParams.resolve(new JobConfig(), json(MODEL), doc);
        }
    }
}
