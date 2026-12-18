package ua.kpi.comsys.vthreads;

public record TelemetryReport(String traceId, SensorQuery query, SensorPing fastestPing, long totalLatencyMs) {
}
