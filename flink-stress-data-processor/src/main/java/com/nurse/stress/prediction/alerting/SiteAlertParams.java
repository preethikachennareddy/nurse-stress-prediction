package com.nurse.stress.prediction.alerting;

import com.fasterxml.jackson.databind.JsonNode;
import com.nurse.stress.prediction.config.JobConfig;
import com.nurse.stress.prediction.model.Sites;

import java.io.Serializable;
import java.util.Iterator;
import java.util.Map;
import java.util.TreeMap;

/**
 * Alert rule per site. A site's rule starts from the model's (chosen on held-out
 * nurses at training time) and overrides only the fields its entry in the sites
 * file sets; ALERT_* env vars override every site (used by tests and drills).
 *
 * Sites file (SITES_CONFIG, default config/sites.json):
 * <pre>
 * {"sites": {"ward-a": {"display_name": "Ward A", "alerting": {"threshold_on": 0.7, "k_on": 4}}}}
 * </pre>
 */
public class SiteAlertParams implements Serializable {
    private static final long serialVersionUID = 1L;

    private final AlertParams fallback;
    private final TreeMap<String, AlertParams> bySite;

    private SiteAlertParams(AlertParams fallback, TreeMap<String, AlertParams> bySite) {
        this.fallback = fallback.validate();
        this.bySite = bySite;
    }

    public static SiteAlertParams single(AlertParams p) {
        return new SiteAlertParams(p, new TreeMap<>());
    }

    public static SiteAlertParams resolve(JobConfig cfg, JsonNode fromModel, JsonNode sitesDoc) {
        TreeMap<String, AlertParams> bySite = new TreeMap<>();
        JsonNode sites = sitesDoc == null ? null : sitesDoc.path("sites");
        if (sites != null && sites.isObject()) {
            Iterator<Map.Entry<String, JsonNode>> it = sites.fields();
            while (it.hasNext()) {
                Map.Entry<String, JsonNode> e = it.next();
                if (!Sites.SITE_ID.matcher(e.getKey()).matches()) {
                    throw new IllegalArgumentException("invalid site id in sites file: '" + e.getKey() + "'");
                }
                bySite.put(e.getKey(), AlertParams.resolve(cfg, fromModel, e.getValue().path("alerting")));
            }
        }
        return new SiteAlertParams(AlertParams.resolve(cfg, fromModel, null), bySite);
    }

    public AlertParams forSite(String site) {
        return bySite.getOrDefault(site, fallback);
    }

    @Override
    public String toString() {
        return "default: " + fallback + (bySite.isEmpty() ? "" : ", per site: " + bySite);
    }
}
