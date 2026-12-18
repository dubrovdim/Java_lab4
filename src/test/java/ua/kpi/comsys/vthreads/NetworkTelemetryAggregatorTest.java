package ua.kpi.comsys.vthreads;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(5)
class NetworkTelemetryAggregatorTest {
    private static final SensorQuery QUERY = new SensorQuery("DEV-IOT01", "TEMPERATURE");

    @ParameterizedTest
    @EnumSource(Implementation.class)
    void returnsTheFirstSuccessfulReplica(Implementation implementation) throws Exception {
        var service = create(implementation, (query, node) -> new ReplicaSimulator.Request(
                switch (node) {
                    case "Replica-A" -> 350;
                    case "Replica-B" -> 15;
                    default -> 500;
                }, () -> ping(query, node, 21.5)));

        try (var resource = (AutoCloseable) service) {
            var report = service.fetchFastestMetric(QUERY);

            assertSame(QUERY, report.query());
            assertEquals("Replica-B", report.fastestPing().replicaNode());
            assertEquals(QUERY.deviceId(), report.fastestPing().deviceId());
            assertEquals(21.5, report.fastestPing().metricValue());
            assertNotNull(report.fastestPing().timestamp());
            assertTrue(report.totalLatencyMs() >= 0);
            assertTrue(report.traceId().startsWith("TRACE-IOT-"));
            var uuid = UUID.fromString(report.traceId().substring("TRACE-IOT-".length()));
            assertEquals(4, uuid.version());
            assertEquals(2, uuid.variant());
        }
    }

    @ParameterizedTest
    @EnumSource(Implementation.class)
    void continuesAfterTheFirstReplicaFails(Implementation implementation) throws Exception {
        var service = create(implementation, (query, node) -> new ReplicaSimulator.Request(
                switch (node) {
                    case "Replica-A" -> 10;
                    case "Replica-B" -> 80;
                    default -> 450;
                }, () -> {
                    if (node.equals("Replica-A")) {
                        throw new IllegalStateException("Simulated I/O failure");
                    }
                    return ping(query, node, 22);
                }));

        try (var resource = (AutoCloseable) service) {
            assertEquals("Replica-B", service.fetchFastestMetric(QUERY).fastestPing().replicaNode());
        }
    }

    @ParameterizedTest
    @EnumSource(Implementation.class)
    void continuesAfterReplicaPreparationFails(Implementation implementation) throws Exception {
        var service = create(implementation, (query, node) -> {
            if (node.equals("Replica-A")) {
                throw new IllegalStateException("Replica unavailable");
            }
            return new ReplicaSimulator.Request(node.equals("Replica-B") ? 10 : 400,
                    () -> ping(query, node, 20));
        });

        try (var resource = (AutoCloseable) service) {
            assertEquals("Replica-B", service.fetchFastestMetric(QUERY).fastestPing().replicaNode());
        }
    }

    @ParameterizedTest
    @EnumSource(Implementation.class)
    void failsWhenAllReplicasFail(Implementation implementation) throws Exception {
        var service = create(implementation, (query, node) -> new ReplicaSimulator.Request(10, () -> {
            throw new IllegalStateException("Simulated I/O failure");
        }));

        try (var resource = (AutoCloseable) service) {
            var error = assertThrows(IllegalStateException.class, () -> service.fetchFastestMetric(QUERY));
            assertEquals("All replicas failed", error.getMessage());
            assertNotNull(error.getCause());
        }
    }

    @ParameterizedTest
    @EnumSource(Implementation.class)
    void cancelsPendingReplicasBeforeTheyProduceResponses(Implementation implementation) throws Exception {
        var lateResponse = new CountDownLatch(1);
        var service = create(implementation, (query, node) -> new ReplicaSimulator.Request(
                node.equals("Replica-A") ? 20 : 400, () -> {
                    if (!node.equals("Replica-A")) {
                        lateResponse.countDown();
                    }
                    return ping(query, node, 18);
                }));

        try (var resource = (AutoCloseable) service) {
            assertEquals("Replica-A", service.fetchFastestMetric(QUERY).fastestPing().replicaNode());
            assertFalse(lateResponse.await(650, TimeUnit.MILLISECONDS));
        }
    }

    @ParameterizedTest
    @EnumSource(Implementation.class)
    void restoresInterruptFlagWhenWaitingThreadIsInterrupted(Implementation implementation) throws Exception {
        var service = create(implementation, (query, node) -> new ReplicaSimulator.Request(500,
                () -> ping(query, node, 20)));

        try (var resource = (AutoCloseable) service) {
            Thread.currentThread().interrupt();
            try {
                assertThrows(IllegalStateException.class, () -> service.fetchFastestMetric(QUERY));
                assertTrue(Thread.currentThread().isInterrupted());
            } finally {
                Thread.interrupted();
            }
        }
    }

    @ParameterizedTest
    @EnumSource(Implementation.class)
    void handlesConcurrentRequestsIndependently(Implementation implementation) throws Exception {
        var service = create(implementation, (query, node) -> new ReplicaSimulator.Request(
                node.equals("Replica-C") ? 10 : 350, () -> ping(query, node, 25)));

        try (var resource = (AutoCloseable) service; var clients = Executors.newVirtualThreadPerTaskExecutor()) {
            var requests = new ArrayList<Future<TelemetryReport>>();
            for (int i = 0; i < 8; i++) {
                var query = new SensorQuery("DEV-REQ" + i, "HUMIDITY");
                requests.add(clients.submit(() -> service.fetchFastestMetric(query)));
            }

            var traces = new HashSet<String>();
            for (int i = 0; i < requests.size(); i++) {
                var report = requests.get(i).get(2, TimeUnit.SECONDS);
                assertEquals("DEV-REQ" + i, report.query().deviceId());
                assertEquals(report.query().deviceId(), report.fastestPing().deviceId());
                assertEquals("Replica-C", report.fastestPing().replicaNode());
                traces.add(report.traceId());
            }
            assertEquals(requests.size(), traces.size());
        }
    }

    @ParameterizedTest
    @EnumSource(Implementation.class)
    void usesTheExpectedKindOfWorkerThread(Implementation implementation) throws Exception {
        var virtualWorker = new AtomicBoolean();
        var service = create(implementation, (query, node) -> new ReplicaSimulator.Request(10, () -> {
            virtualWorker.set(Thread.currentThread().isVirtual());
            return ping(query, node, 20);
        }));

        try (var resource = (AutoCloseable) service) {
            service.fetchFastestMetric(QUERY);
            assertEquals(implementation == Implementation.VIRTUAL_THREADS, virtualWorker.get());
        }
    }

    @ParameterizedTest
    @MethodSource("invalidQueries")
    void validatesInputBeforeStartingReplicaRequests(Implementation implementation, SensorQuery query)
            throws Exception {
        var preparations = new AtomicInteger();
        var service = create(implementation, (validQuery, node) -> {
            preparations.incrementAndGet();
            return new ReplicaSimulator.Request(10, () -> ping(validQuery, node, 20));
        });

        try (var resource = (AutoCloseable) service) {
            assertThrows(IllegalArgumentException.class, () -> service.fetchFastestMetric(query));
            assertEquals(0, preparations.get());
        }
    }

    @ParameterizedTest
    @MethodSource("metricCases")
    void generatesMetricValuesWithinSpecifiedRange(Implementation implementation, String type,
                                                   double minimum, double maximum) throws Exception {
        var service = createDefault(implementation);
        var query = new SensorQuery("DEV-SENSOR99", type);

        try (var resource = (AutoCloseable) service) {
            var report = service.fetchFastestMetric(query);
            assertSame(query, report.query());
            assertTrue(TelemetrySupport.REPLICAS.contains(report.fastestPing().replicaNode()));
            assertTrue(report.fastestPing().metricValue() >= minimum);
            assertTrue(report.fastestPing().metricValue() <= maximum);
        }
    }

    @Test
    void standardReplicaDelayIsWithinTheSpecifiedRange() {
        var simulator = ReplicaSimulator.standard();
        for (String node : TelemetrySupport.REPLICAS) {
            for (int i = 0; i < 100; i++) {
                var request = simulator.prepare(QUERY, node);
                assertTrue(request.delayMs() >= 100 && request.delayMs() <= 600);
            }
        }
    }

    @Test
    void standardReplicaRejectsUnsupportedMetricType() {
        var request = ReplicaSimulator.standard()
                .prepare(new SensorQuery("DEV-IOT01", "SPEED"), "Replica-A");

        assertThrows(IllegalArgumentException.class, request.response()::get);
    }

    private static Stream<Arguments> invalidQueries() {
        return Arrays.stream(Implementation.values()).flatMap(implementation -> Stream.of(
                null,
                new SensorQuery(null, "TEMPERATURE"),
                new SensorQuery("", "TEMPERATURE"),
                new SensorQuery("DEV-ABC", "TEMPERATURE"),
                new SensorQuery("DEV-ABCDEFGHI", "TEMPERATURE"),
                new SensorQuery("DEV-abcd", "TEMPERATURE"),
                new SensorQuery("DEV-A!CD", "TEMPERATURE"),
                new SensorQuery("NODE-IOT1", "TEMPERATURE"),
                new SensorQuery("DEV-IOT01", null),
                new SensorQuery("DEV-IOT01", ""),
                new SensorQuery("DEV-IOT01", "temperature"),
                new SensorQuery("DEV-IOT01", "SPEED")
        ).map(query -> Arguments.of(implementation, query)));
    }

    private static Stream<Arguments> metricCases() {
        return Arrays.stream(Implementation.values()).flatMap(implementation -> Stream.of(
                Arguments.of(implementation, "TEMPERATURE", -40.0, 85.0),
                Arguments.of(implementation, "HUMIDITY", 0.0, 100.0),
                Arguments.of(implementation, "PRESSURE", 900.0, 1100.0),
                Arguments.of(implementation, "VOLTAGE", 3.0, 24.0)));
    }

    private static NetworkTelemetryAggregator create(Implementation implementation, ReplicaSimulator simulator) {
        return switch (implementation) {
            case THREAD_POOL -> new ThreadPoolTelemetryAggregator(simulator);
            case COMPLETABLE_FUTURE -> new CompletableFutureTelemetryAggregator(simulator);
            case VIRTUAL_THREADS -> new VirtualThreadTelemetryAggregator(simulator);
        };
    }

    private static NetworkTelemetryAggregator createDefault(Implementation implementation) {
        return switch (implementation) {
            case THREAD_POOL -> new ThreadPoolTelemetryAggregator();
            case COMPLETABLE_FUTURE -> new CompletableFutureTelemetryAggregator();
            case VIRTUAL_THREADS -> new VirtualThreadTelemetryAggregator();
        };
    }

    private static SensorPing ping(SensorQuery query, String node, double value) {
        return new SensorPing(query.deviceId(), node, value, Instant.now());
    }

    private enum Implementation {
        THREAD_POOL,
        COMPLETABLE_FUTURE,
        VIRTUAL_THREADS
    }
}
