package com.example.aiprobeengine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.time.Instant;
import org.junit.jupiter.api.Test;

class ProbeStatusRegistryTests {
    private final Clock clock = mock(Clock.class);
    private final ProbeStatusRegistry probes = new ProbeStatusRegistry(180, 30, clock);

    private void at(long seconds) {
        when(clock.instant()).thenReturn(Instant.ofEpochSecond(seconds));
    }

    @Test
    void graceStartsAtLastDisconnectAndReconnectClearsIt() {
        at(0);
        var first = probes.new Connection();
        var second = probes.new Connection();
        probes.observe(first, "app", "a");
        probes.observe(second, "app", "a");
        first.close();
        first.close();
        at(40);
        assertThat(probes.onlineSnapshot()).hasSize(1);
        second.close();
        at(69);
        assertThat(probes.onlineSnapshot().get(0).lastSeenAt()).isEqualTo(Instant.EPOCH.toString());
        var replacement = probes.new Connection();
        probes.observe(replacement, "app", "a");
        at(71);
        assertThat(probes.onlineSnapshot()).hasSize(1);
        replacement.close();
        at(101);
        probes.observe(second, "app", "a");
        assertThat(probes.onlineSnapshot()).isEmpty();
    }

    @Test
    void graceCannotExtendHeartbeatOrOverrideZeroGrace() {
        at(0);
        var connection = probes.new Connection();
        probes.observe(connection, "app", "a");
        at(179);
        connection.close();
        at(180);
        assertThat(probes.onlineSnapshot()).isEmpty();

        var immediate = new ProbeStatusRegistry(180, 0, clock);
        var other = immediate.new Connection();
        immediate.observe(other, "app", "a");
        other.close();
        assertThat(immediate.onlineSnapshot()).isEmpty();
    }
}
