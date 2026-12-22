package com.nurse.stress.prediction.source;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.avro.Schema;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Confluent Schema Registry over its REST API. Ids are immutable, so a schema fetched once is
 * cached for the life of the task; only the first message with a new id pays for a request.
 */
public class RegistrySchemaLookup implements SchemaLookup {

    private static final ObjectMapper JSON = new ObjectMapper();
    private final String baseUrl;
    private final String subject;
    private final HttpClient http;
    private final Map<Integer, Entry> cache = new ConcurrentHashMap<>();

    public RegistrySchemaLookup(String baseUrl, String subject) {
        this.baseUrl = baseUrl.replaceAll("/+$", "");
        this.subject = subject;
        this.http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
    }

    @Override
    public Entry byId(int id) throws UnknownSchemaException, RegistryUnavailableException {
        Entry cached = cache.get(id);
        if (cached != null) {
            return cached;
        }
        JsonNode schema = get("/schemas/ids/" + id, id);
        Schema parsed;
        try {
            parsed = new Schema.Parser().parse(schema.get("schema").asText());
        } catch (RuntimeException e) {
            throw new RegistryUnavailableException("registry returned an unparsable schema for id " + id);
        }
        String label = "id-" + id;
        for (JsonNode v : get("/schemas/ids/" + id + "/versions", id)) {
            if (subject.equals(v.path("subject").asText())) {
                label = "v" + v.path("version").asInt();
            }
        }
        Entry e = new Entry(parsed, label);
        cache.put(id, e);
        return e;
    }

    private JsonNode get(String path, int id) throws UnknownSchemaException, RegistryUnavailableException {
        try {
            HttpResponse<String> r = http.send(
                    HttpRequest.newBuilder(URI.create(baseUrl + path)).timeout(Duration.ofSeconds(3)).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            if (r.statusCode() == 404) {
                throw new UnknownSchemaException("schema id " + id + " is not in the registry");
            }
            if (r.statusCode() != 200) {
                throw new RegistryUnavailableException("registry answered HTTP " + r.statusCode() + " for " + path);
            }
            return JSON.readTree(r.body());
        } catch (UnknownSchemaException | RegistryUnavailableException e) {
            throw e;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RegistryUnavailableException("interrupted");
        } catch (Exception e) {
            throw new RegistryUnavailableException(e.getClass().getSimpleName() + ": " + e.getMessage());
        }
    }
}
