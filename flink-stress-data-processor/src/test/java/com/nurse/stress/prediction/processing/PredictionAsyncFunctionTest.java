package com.nurse.stress.prediction.processing;

import com.nurse.stress.prediction.model.Prediction;
import com.nurse.stress.prediction.model.WindowFeatures;
import com.sun.net.httpserver.HttpServer;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.junit.jupiter.api.Test;

import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PredictionAsyncFunctionTest {

    @Test
    void sendsKeyAndRequestIdAndRetriesWhenRateLimited() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        List<String> keys = new CopyOnWriteArrayList<>();
        List<String> ids = new CopyOnWriteArrayList<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/predict", ex -> {
            ex.getRequestBody().readAllBytes();
            keys.add(ex.getRequestHeaders().getFirst("X-API-Key"));
            ids.add(ex.getRequestHeaders().getFirst("X-Request-ID"));
            boolean limited = calls.incrementAndGet() == 1;
            byte[] b = (limited ? "{\"detail\":\"rate limit exceeded\"}"
                    : "{\"stress_level\":1,\"probabilities\":{\"no_stress\":0.2,\"moderate_stress\":0.6,"
                    + "\"high_stress\":0.2},\"model_version\":\"v\"}").getBytes(StandardCharsets.UTF_8);
            ex.sendResponseHeaders(limited ? 429 : 200, b.length);
            try (OutputStream o = ex.getResponseBody()) {
                o.write(b);
            }
        });
        server.start();
        try {
            PredictionAsyncFunction f = new PredictionAsyncFunction(
                    "http://127.0.0.1:" + server.getAddress().getPort(), 3, 2000, 10).withApiKey("k1");
            f.open((org.apache.flink.configuration.Configuration) null);
            WindowFeatures w = new WindowFeatures();
            w.site = "ward-a";
            w.nurseId = "6D";
            w.windowStartMs = 1_700_000_000_000L;
            w.windowSeconds = 30;
            w.values = new double[com.nurse.stress.prediction.processing.Features.FEATURE_NAMES.length];
            CompletableFuture<Collection<Prediction>> out = new CompletableFuture<>();
            f.asyncInvoke(w, new ResultFuture<Prediction>() {
                @Override
                public void complete(Collection<Prediction> result) {
                    out.complete(result);
                }

                @Override
                public void completeExceptionally(Throwable error) {
                    out.completeExceptionally(error);
                }
            });
            Prediction p = out.get(10, TimeUnit.SECONDS).iterator().next();
            assertTrue(p.ok, String.valueOf(p.error));
            assertEquals(2, calls.get());
            assertEquals(List.of("k1", "k1"), keys);
            assertEquals("ward-a/6D/1700000000000", ids.get(0));
        } finally {
            server.stop(0);
        }
    }
}
