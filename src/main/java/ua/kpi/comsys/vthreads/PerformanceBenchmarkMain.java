package ua.kpi.comsys.vthreads;

import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

public class PerformanceBenchmarkMain {
    private static final int WARM_UP_REQUESTS = 1_000;
    private static final int MEASURED_REQUESTS = 10_000;
    private static final SensorQuery QUERY = new SensorQuery("DEV-IOT01", "TEMPERATURE");

    public static void main(String[] args) throws InterruptedException, ExecutionException {
        System.out.println("Java " + Runtime.version() + ", available processors: "
                + Runtime.getRuntime().availableProcessors());
        System.out.println("Warm-up: " + WARM_UP_REQUESTS + ", measured requests: " + MEASURED_REQUESTS);

        var results = new ArrayList<BenchmarkResult>();
        try (var service = new ThreadPoolTelemetryAggregator()) {
            results.add(runBenchmark("ThreadPool", service));
        }
        try (var service = new CompletableFutureTelemetryAggregator()) {
            results.add(runBenchmark("CompletableFuture", service));
        }
        try (var service = new VirtualThreadTelemetryAggregator()) {
            results.add(runBenchmark("VirtualThreads", service));
        }

        System.out.printf("%n%-19s %11s %12s %11s %11s %11s %10s %12s%n",
                "Model", "Total (ms)", "ops/sec", "p50 (ms)", "p95 (ms)", "p99 (ms)",
                "Peak threads", "Heap (MB)");
        for (var result : results) {
            System.out.printf(Locale.ROOT, "%-19s %11.2f %12.2f %11.2f %11.2f %11.2f %10d %12.2f%n",
                    result.model(), result.totalMs(), result.throughput(), result.p50Ms(), result.p95Ms(),
                    result.p99Ms(), result.peakThreads(), result.heapMb());
        }
    }

    private static BenchmarkResult runBenchmark(String name, NetworkTelemetryAggregator service)
            throws InterruptedException, ExecutionException {
        System.out.println("Warming up " + name + "...");
        try (var clients = Executors.newVirtualThreadPerTaskExecutor()) {
            executeRequests(service, clients, WARM_UP_REQUESTS);
            var threadBean = ManagementFactory.getThreadMXBean();
            threadBean.resetPeakThreadCount();

            System.out.println("Measuring " + name + "...");
            long startedAt = System.nanoTime();
            long[] latencies = executeRequests(service, clients, MEASURED_REQUESTS);
            long elapsed = System.nanoTime() - startedAt;
            int peakThreads = threadBean.getPeakThreadCount();
            Runtime runtime = Runtime.getRuntime();
            double heapMb = (runtime.totalMemory() - runtime.freeMemory()) / (1024.0 * 1024.0);

            Arrays.sort(latencies);
            double throughput = MEASURED_REQUESTS / (elapsed / 1_000_000_000.0);
            var result = new BenchmarkResult(name, toMillis(elapsed), throughput,
                    percentile(latencies, 0.50), percentile(latencies, 0.95), percentile(latencies, 0.99),
                    peakThreads, heapMb);
            System.out.printf(Locale.ROOT, "%s completed: %.2f ms, %.2f ops/sec%n",
                    name, result.totalMs(), result.throughput());
            return result;
        }
    }

    private static long[] executeRequests(NetworkTelemetryAggregator service, ExecutorService clients, int count)
            throws InterruptedException, ExecutionException {
        List<Future<Long>> requests = new ArrayList<>(count);
        long[] latencies = new long[count];
        try {
            for (int i = 0; i < count; i++) {
                long startedAt = System.nanoTime();
                requests.add(clients.submit(() -> {
                    service.fetchFastestMetric(QUERY);
                    return System.nanoTime() - startedAt;
                }));
            }
            for (int i = 0; i < count; i++) {
                latencies[i] = requests.get(i).get();
            }
        } finally {
            requests.forEach(request -> request.cancel(true));
        }
        return latencies;
    }

    private static double percentile(long[] sortedLatencies, double percentile) {
        int index = (int) Math.ceil(percentile * sortedLatencies.length) - 1;
        return toMillis(sortedLatencies[index]);
    }

    private static double toMillis(long nanos) {
        return nanos / 1_000_000.0;
    }

    private record BenchmarkResult(String model, double totalMs, double throughput, double p50Ms,
                                   double p95Ms, double p99Ms, int peakThreads, double heapMb) {
    }
}
