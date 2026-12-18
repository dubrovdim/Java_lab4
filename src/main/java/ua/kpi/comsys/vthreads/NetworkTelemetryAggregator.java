package ua.kpi.comsys.vthreads;

public interface NetworkTelemetryAggregator {
    TelemetryReport fetchFastestMetric(SensorQuery query);
}
