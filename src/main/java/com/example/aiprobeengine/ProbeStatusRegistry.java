package com.example.aiprobeengine;

import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
class ProbeStatusRegistry {
    private static final Logger LOGGER = LoggerFactory.getLogger(ProbeStatusRegistry.class);
    private final ConcurrentHashMap<ProbeId, Instant> lastSeen = new ConcurrentHashMap<>();
    private final long offlineAfterSeconds;

    ProbeStatusRegistry(@Value("${probe.status.offline-after-seconds:180}") long offlineAfterSeconds) {
        if (offlineAfterSeconds <= 0) {
            throw new IllegalArgumentException("probe.status.offline-after-seconds must be positive");
        }
        this.offlineAfterSeconds = offlineAfterSeconds;
    }

    void observe(String service, String instance) {
        if (service.isBlank() || instance.isBlank()) {
            return;
        }
        // 实例属性、心跳与链路使用同一标识。并发上报时保留最新时间。
        var now = Instant.now();
        lastSeen.compute(new ProbeId(service, instance), (id, previous) -> {
            // 仅首次观察到该实例时记录日志，避免每次上报刷屏。
            if (previous == null) {
                LOGGER.info("SkyWalking probe first seen: service={}, instance={}",
                        service.replace('\r', ' ').replace('\n', ' '),
                        instance.replace('\r', ' ').replace('\n', ' '));
                return now;
            }
            return previous.isAfter(now) ? previous : now;
        });
    }

    List<ProbeStatus> snapshot() {
        var cutoff = Instant.now().minusSeconds(offlineAfterSeconds);
        return lastSeen.entrySet().stream()
                .map(entry -> new ProbeStatus(entry.getKey().service(), entry.getKey().instance(),
                        entry.getValue().isAfter(cutoff) ? "online" : "offline", entry.getValue().toString()))
                .sorted(Comparator.comparing(ProbeStatus::service).thenComparing(ProbeStatus::instance))
                .toList();
    }

    private record ProbeId(String service, String instance) {}
    record ProbeStatus(String service, String instance, String status, String lastSeenAt) {}
}
