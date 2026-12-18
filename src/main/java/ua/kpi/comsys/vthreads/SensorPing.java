package ua.kpi.comsys.vthreads;

import java.time.Instant;

public record SensorPing(String deviceId, String replicaNode, double metricValue, Instant timestamp) {
}
