package ua.kpi.comsys.vthreads;

import java.util.ArrayList;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

public class CompletableFutureTelemetryAggregator implements NetworkTelemetryAggregator, AutoCloseable {
    private final ScheduledThreadPoolExecutor executor;
    private final ReplicaSimulator simulator;

    public CompletableFutureTelemetryAggregator() {
        this(ReplicaSimulator.standard());
    }

    CompletableFutureTelemetryAggregator(ReplicaSimulator simulator) {
        this.simulator = simulator;
        executor = new ScheduledThreadPoolExecutor(TelemetrySupport.WORKER_COUNT);
        executor.setRemoveOnCancelPolicy(true);
        executor.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
    }

    @Override
    public TelemetryReport fetchFastestMetric(SensorQuery query) {
        TelemetrySupport.validate(query);
        long startedAt = System.nanoTime();
        var first = new CompletableFuture<SensorPing>();
        var lastFailure = new AtomicReference<Throwable>();
        var pending = new ArrayList<PendingPing>(TelemetrySupport.REPLICAS.size());
        var observations = new ArrayList<CompletableFuture<Void>>(TelemetrySupport.REPLICAS.size());
        SensorPing fastest;

        try {
            for (String node : TelemetrySupport.REPLICAS) {
                var response = new CompletableFuture<SensorPing>();
                observations.add(response.handle((ping, failure) -> {
                    if (failure == null) {
                        first.complete(ping);
                    } else {
                        lastFailure.set(failure);
                    }
                    return null;
                }));
                try {
                    var request = simulator.prepare(query, node);
                    var task = executor.schedule(() -> completeResponse(request, response),
                            request.delayMs(), TimeUnit.MILLISECONDS);
                    pending.add(new PendingPing(response, task));
                } catch (RuntimeException failure) {
                    response.completeExceptionally(failure);
                }
            }

            CompletableFuture.allOf(observations.toArray(CompletableFuture<?>[]::new))
                    .thenRun(() -> first.completeExceptionally(
                            new IllegalStateException("All replicas failed", lastFailure.get())));

            fastest = first.whenComplete((ping, failure) -> pending.forEach(PendingPing::cancel)).get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Telemetry request was interrupted", e);
        } catch (ExecutionException e) {
            throw new IllegalStateException("All replicas failed", e.getCause());
        } finally {
            pending.forEach(PendingPing::cancel);
        }

        return TelemetrySupport.report(query, fastest, startedAt);
    }

    private static void completeResponse(ReplicaSimulator.Request request, CompletableFuture<SensorPing> response) {
        try {
            response.complete(request.response().get());
        } catch (Throwable failure) {
            response.completeExceptionally(failure);
        }
    }

    private record PendingPing(CompletableFuture<SensorPing> response, ScheduledFuture<?> task) {
        void cancel() {
            if (!response.isDone()) {
                task.cancel(true);
                response.cancel(false);
            }
        }
    }

    @Override
    public void close() {
        executor.close();
    }
}
