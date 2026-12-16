package com.example.aiprobeengine;

import java.time.Clock;
import java.time.Instant;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
class ProbeStatusRegistry {
    private static final Logger LOGGER = LoggerFactory.getLogger(ProbeStatusRegistry.class);
    private final ConcurrentHashMap<ProbeId, Presence> instances = new ConcurrentHashMap<>();
    private final long offlineAfterSeconds;

    private final long disconnectGraceSeconds;
    private final Clock clock;

    @Autowired
    ProbeStatusRegistry(@Value("${probe.status.offline-after-seconds:180}") long offlineAfterSeconds,
                        @Value("${probe.status.disconnect-grace-seconds:30}") long disconnectGraceSeconds) {
        this(offlineAfterSeconds, disconnectGraceSeconds, Clock.systemUTC());
    }

    ProbeStatusRegistry(long offlineAfterSeconds, long disconnectGraceSeconds, Clock clock) {
        if (offlineAfterSeconds <= 0) {
            throw new IllegalArgumentException("probe.status.offline-after-seconds must be positive");
        }
        this.offlineAfterSeconds = offlineAfterSeconds;
        if (disconnectGraceSeconds < 0) {
            throw new IllegalArgumentException("probe.status.disconnect-grace-seconds must be non-negative");
        }
        this.disconnectGraceSeconds = disconnectGraceSeconds;
        this.clock = clock;
    }

    void observe(Connection connection, String service, String instance) {
        if (connection == null || service.isBlank() || instance.isBlank()) {
            return;
        }
        connection.observe(new ProbeId(service, instance));
    }

    private void recordObservation(ProbeId probe, boolean newConnection) {
        instances.compute(probe, (id, previous) -> {
            var now = clock.instant();
            // 仅首次观察到该实例时记录日志，避免每次上报刷屏。
            if (previous == null) {
                LOGGER.info("SkyWalking probe first seen: service={}, instance={}",
                        id.service().replace('\r', ' ').replace('\n', ' '),
                        id.instance().replace('\r', ' ').replace('\n', ' '));
                return new Presence(now, 1, null);
            }
            var lastSeen = previous.lastSeen().isAfter(now) ? previous.lastSeen() : now;
            return new Presence(lastSeen, previous.connections() + (newConnection ? 1 : 0), null);
        });
    }

    List<ProbeStatus> onlineSnapshot() {
        var now = clock.instant();
        var cutoff = now.minusSeconds(offlineAfterSeconds);
        return instances.entrySet().stream()
                // 宽限期不延长心跳有效期，也不修改最后上报时间。
                .filter(entry -> entry.getValue().lastSeen().isAfter(cutoff)
                        && entry.getValue().onlineAt(now))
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
                instances.computeIfPresent(probe, (id, previous) -> {
                    int remaining = previous.connections() - 1;
                    // 同一实例可同时使用多条连接，只在最后一条关闭时开始计时。
                    Instant graceUntil = remaining == 0 ? clock.instant().plusSeconds(disconnectGraceSeconds) : null;
                    return new Presence(previous.lastSeen(), remaining, graceUntil);
                });
            }
            observed.clear();
        }
    }

    private record Presence(Instant lastSeen, int connections, Instant graceUntil) {
        boolean onlineAt(Instant now) {
            return connections > 0 || (graceUntil != null && now.isBefore(graceUntil));
        }
    }
    private record ProbeId(String service, String instance) {}
    record ProbeStatus(String service, String instance, String status, String lastSeenAt) {}
}
