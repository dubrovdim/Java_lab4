package ua.kpi.comsys.vthreads;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

final class TelemetrySupport {
    static final List<String> REPLICAS = List.of("Replica-A", "Replica-B", "Replica-C");
    static final int WORKER_COUNT = 64;

    private static final Pattern DEVICE_ID = Pattern.compile("DEV-[A-Z0-9]{4,8}");
    private static final Set<String> METRIC_TYPES = Set.of("TEMPERATURE", "HUMIDITY", "PRESSURE", "VOLTAGE");

    private TelemetrySupport() {
    }

    static void validate(SensorQuery query) {
        if (query == null) {
            throw new IllegalArgumentException("Query cannot be null");
        }
        if (query.deviceId() == null || !DEVICE_ID.matcher(query.deviceId()).matches()) {
            throw new IllegalArgumentException("Invalid deviceId");
        }
        if (query.metricType() == null || !METRIC_TYPES.contains(query.metricType())) {
            throw new IllegalArgumentException("Invalid metricType");
        }
    }

    static TelemetryReport fetchWithExecutor(SensorQuery query, ExecutorService executor,
                                             ReplicaSimulator simulator) {
        validate(query);
        long startedAt = System.nanoTime();
        var completion = new ExecutorCompletionService<SensorPing>(executor);
        var pending = new ArrayList<Future<SensorPing>>(REPLICAS.size());
        SensorPing fastest;
        try {
            for (String node : REPLICAS) {
                pending.add(completion.submit(() -> simulator.prepare(query, node).await()));
            }
            fastest = firstSuccessful(completion);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Telemetry request was interrupted", e);
        } finally {
            pending.forEach(task -> task.cancel(true));
        }

        return report(query, fastest, startedAt);
    }

    private static SensorPing firstSuccessful(ExecutorCompletionService<SensorPing> completion)
            throws InterruptedException {
        Throwable lastFailure = null;
        for (int i = 0; i < REPLICAS.size(); i++) {
            try {
                return completion.take().get();
            } catch (ExecutionException e) {
                lastFailure = e.getCause();
            }
        }
        throw new IllegalStateException("All replicas failed", lastFailure);
    }

    static TelemetryReport report(SensorQuery query, SensorPing fastest, long startedAt) {
        long latencyMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt);
        return new TelemetryReport("TRACE-IOT-" + createTraceId(), query, fastest, latencyMs);
    }

    private static UUID createTraceId() {
        var random = ThreadLocalRandom.current();
        long mostSignificantBits = (random.nextLong() & 0xffffffffffff0fffL) | 0x4000L;
        long leastSignificantBits = (random.nextLong() & 0x3fffffffffffffffL) | 0x8000000000000000L;
        return new UUID(mostSignificantBits, leastSignificantBits);
    }
}
