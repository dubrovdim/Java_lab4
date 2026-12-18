package ua.kpi.comsys.vthreads;

import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

public class ThreadPoolTelemetryAggregator implements NetworkTelemetryAggregator, AutoCloseable {
    private final ThreadPoolExecutor executor;
    private final ReplicaSimulator simulator;

    public ThreadPoolTelemetryAggregator() {
        this(ReplicaSimulator.standard());
    }

    ThreadPoolTelemetryAggregator(ReplicaSimulator simulator) {
        this.simulator = simulator;
        executor = new ThreadPoolExecutor(TelemetrySupport.WORKER_COUNT, TelemetrySupport.WORKER_COUNT,
                0, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>());
    }

    @Override
    public TelemetryReport fetchFastestMetric(SensorQuery query) {
        return TelemetrySupport.fetchWithExecutor(query, executor, simulator);
    }

    @Override
    public void close() {
        executor.close();
    }
}
