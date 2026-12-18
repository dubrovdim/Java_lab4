package ua.kpi.comsys.vthreads;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class VirtualThreadTelemetryAggregator implements NetworkTelemetryAggregator, AutoCloseable {
    private final ExecutorService executor;
    private final ReplicaSimulator simulator;

    public VirtualThreadTelemetryAggregator() {
        this(ReplicaSimulator.standard());
    }

    VirtualThreadTelemetryAggregator(ReplicaSimulator simulator) {
        this.simulator = simulator;
        executor = Executors.newVirtualThreadPerTaskExecutor();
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
