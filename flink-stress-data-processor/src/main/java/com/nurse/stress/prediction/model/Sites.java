package com.nurse.stress.prediction.model;

import java.util.regex.Pattern;

/**
 * A site is one hospital or ward feeding the pipeline. Nurse ids are only unique
 * within a site, so state is keyed by "site/nurse" (nurse ids cannot contain '/').
 * Events without a site (producers older than the "site" field) belong to DEFAULT.
 */
public final class Sites {
    public static final String DEFAULT = "default";
    /** Lower case, digits, '-' and '_': safe as an InfluxDB tag, a URL segment and a Grafana variable. */
    public static final Pattern SITE_ID = Pattern.compile("^[a-z0-9][a-z0-9_-]{0,31}$");

    private Sites() {}

    public static String key(String site, String nurseId) {
        return site + "/" + nurseId;
    }

    public static String siteOf(String key) {
        int i = key.indexOf('/');
        return i < 0 ? DEFAULT : key.substring(0, i);
    }

    public static String nurseOf(String key) {
        int i = key.indexOf('/');
        return i < 0 ? key : key.substring(i + 1);
    }
}
