package com.nurse.stress.prediction.source;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** The HTTP lookup against a local fake of the registry's REST API. */
class RegistrySchemaLookupTest {

    @Test
    void fetchesOncePerIdMapsErrorsAndKeepsCachedIdsWhenTheRegistryGoesAway() throws Exception {
        String schema;
        try (InputStream in = getClass().getResourceAsStream("/sensor_event.avsc")) {
            schema = new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
        String quoted = new com.fasterxml.jackson.databind.ObjectMapper().writeValueAsString(schema);
        AtomicInteger hits = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/schemas/ids/", ex -> {
            hits.incrementAndGet();
            String path = ex.getRequestURI().getPath();
            String body;
            int status = 200;
            if (path.equals("/schemas/ids/3")) {
                body = "{\"schema\":" + quoted + "}";
            } else if (path.equals("/schemas/ids/3/versions")) {
                body = "[{\"subject\":\"other-value\",\"version\":9},{\"subject\":\"stress-topic-value\",\"version\":3}]";
            } else if (path.equals("/schemas/ids/5")) {
                status = 500;
                body = "{}";
            } else {
                status = 404;
                body = "{\"error_code\":40403}";
            }
            byte[] b = body.getBytes(StandardCharsets.UTF_8);
            ex.sendResponseHeaders(status, b.length);
            try (OutputStream o = ex.getResponseBody()) {
                o.write(b);
            }
        });
        server.start();
        RegistrySchemaLookup lookup = new RegistrySchemaLookup(
                "http://127.0.0.1:" + server.getAddress().getPort() + "/", "stress-topic-value");
        try {
            SchemaLookup.Entry e = lookup.byId(3);
            assertEquals("v3", e.label);
            assertEquals("SensorRecord", e.schema.getName());
            int after = hits.get();
            lookup.byId(3);
            lookup.byId(3);
            assertEquals(after, hits.get());  // cached
            assertThrows(SchemaLookup.UnknownSchemaException.class, () -> lookup.byId(4));
            assertThrows(SchemaLookup.RegistryUnavailableException.class, () -> lookup.byId(5));
        } finally {
            server.stop(0);
        }
        assertEquals("v3", lookup.byId(3).label);  // still served from the cache
        assertThrows(SchemaLookup.RegistryUnavailableException.class, () -> lookup.byId(6));
    }
}
