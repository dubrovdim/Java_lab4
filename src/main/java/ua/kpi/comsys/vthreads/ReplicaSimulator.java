package ua.kpi.comsys.vthreads;

import java.time.Instant;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Supplier;

@FunctionalInterface
interface ReplicaSimulator {
    Request prepare(SensorQuery query, String replicaNode);

    record Request(long delayMs, Supplier<SensorPing> response) {
        SensorPing await() throws InterruptedException {
            Thread.sleep(delayMs);
            return response.get();
        }
    }

    static ReplicaSimulator standard() {
        return (query, node) -> new Request(
                ThreadLocalRandom.current().nextLong(100, 601),
                () -> new SensorPing(query.deviceId(), node, randomMetric(query.metricType()), Instant.now()));
    }

    private static double randomMetric(String metricType) {
        var random = ThreadLocalRandom.current();
        return switch (metricType) {
            case "TEMPERATURE" -> random.nextDouble(-40, 85);
            case "HUMIDITY" -> random.nextDouble(0, 100);
            case "PRESSURE" -> random.nextDouble(900, 1100);
            case "VOLTAGE" -> random.nextDouble(3, 24);
            default -> throw new IllegalArgumentException("Unsupported metricType");
        };
    }
}
