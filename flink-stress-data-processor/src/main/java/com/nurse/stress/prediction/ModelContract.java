package com.nurse.stress.prediction;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

/**
 * Asks the prediction service which window size its model was trained on, so
 * the job builds windows the model understands. The service also rejects
 * mismatched windows (HTTP 422), so a stale config cannot silently produce
 * bad scores.
 */
final class ModelContract {
    private static final Logger LOG = LoggerFactory.getLogger(ModelContract.class);

    private ModelContract() {}

    static int windowSeconds(String predictionUrl, int fallback, int attempts) {
        HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(2)).build();
        HttpRequest req = HttpRequest.newBuilder(URI.create(predictionUrl + "/v1/model"))
                .timeout(Duration.ofSeconds(3)).GET().build();
        for (int i = 1; i <= attempts; i++) {
            try {
                HttpResponse<String> resp = client.send(req, HttpResponse.BodyHandlers.ofString());
                if (resp.statusCode() == 200) {
                    JsonNode node = new ObjectMapper().readTree(resp.body());
                    int w = node.get("window_seconds").asInt();
                    LOG.info("Model {} expects {}s windows", node.path("model_version").asText(), w);
                    return w;
                }
            } catch (Exception e) {
                LOG.info("Prediction service not ready ({}), attempt {}/{}", e.getMessage(), i, attempts);
            }
            try {
                Thread.sleep(2000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        LOG.warn("Could not reach prediction service; using WINDOW_SECONDS={}", fallback);
        return fallback;
    }
}
