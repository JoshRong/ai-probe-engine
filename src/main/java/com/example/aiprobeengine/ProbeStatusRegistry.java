package com.example.aiprobeengine;

import java.time.Instant;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
class ProbeStatusRegistry {
    private static final Logger LOGGER = LoggerFactory.getLogger(ProbeStatusRegistry.class);
    private final ConcurrentHashMap<ProbeId, Presence> instances = new ConcurrentHashMap<>();
    private final long offlineAfterSeconds;

    ProbeStatusRegistry(@Value("${probe.status.offline-after-seconds:180}") long offlineAfterSeconds) {
        if (offlineAfterSeconds <= 0) {
            throw new IllegalArgumentException("probe.status.offline-after-seconds must be positive");
        }
        this.offlineAfterSeconds = offlineAfterSeconds;
    }

    void observe(Connection connection, String service, String instance) {
        if (connection == null || service.isBlank() || instance.isBlank()) {
            return;
        }
        connection.observe(new ProbeId(service, instance));
    }

    private void recordObservation(ProbeId probe, boolean newConnection) {
        var now = Instant.now();
        instances.compute(probe, (id, previous) -> {
            // 仅首次观察到该实例时记录日志，避免每次上报刷屏。
            if (previous == null) {
                LOGGER.info("SkyWalking probe first seen: service={}, instance={}",
                        id.service().replace('\r', ' ').replace('\n', ' '),
                        id.instance().replace('\r', ' ').replace('\n', ' '));
                return new Presence(now, 1);
            }
            var lastSeen = previous.lastSeen().isAfter(now) ? previous.lastSeen() : now;
            return new Presence(lastSeen, previous.connections() + (newConnection ? 1 : 0));
        });
    }

    List<ProbeStatus> onlineSnapshot() {
        var cutoff = Instant.now().minusSeconds(offlineAfterSeconds);
        return instances.entrySet().stream()
                // 最后一条连接关闭或上报超时后，该实例不再出现在绑定列表中。
                .filter(entry -> entry.getValue().connections() > 0 && entry.getValue().lastSeen().isAfter(cutoff))
                .map(entry -> new ProbeStatus(entry.getKey().service(), entry.getKey().instance(),
                        "online", entry.getValue().lastSeen().toString()))
                .sorted(Comparator.comparing(ProbeStatus::service).thenComparing(ProbeStatus::instance))
                .toList();
    }

    final class Connection {
        private final Set<ProbeId> observed = new HashSet<>();
        private boolean closed;

        synchronized void observe(ProbeId probe) {
            // 关闭和上报使用同一把锁，避免迟到的回调让已断开的连接重新上线。
            if (!closed) {
                recordObservation(probe, observed.add(probe));
            }
        }

        synchronized void close() {
            closed = true;
            for (var probe : observed) {
                instances.computeIfPresent(probe, (id, previous) ->
                        new Presence(previous.lastSeen(), previous.connections() - 1));
            }
            observed.clear();
        }
    }

    private record Presence(Instant lastSeen, int connections) {}
    private record ProbeId(String service, String instance) {}
    record ProbeStatus(String service, String instance, String status, String lastSeenAt) {}
}
