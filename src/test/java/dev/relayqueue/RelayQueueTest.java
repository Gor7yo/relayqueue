package dev.relayqueue;

import java.io.IOException;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.*;

class RelayQueueTest {
    @TempDir Path dir;
    Instant now = Instant.EPOCH;
    final Duration lease = Duration.ofSeconds(10);
    final Clock clock = new Clock() {
        public Instant instant() { return now; }
        public ZoneId getZone() { return ZoneOffset.UTC; }
        public Clock withZone(ZoneId zone) { return Clock.fixed(now, zone); }
    };

    RelayQueue open() throws IOException {
        return new RelayQueue(dir, clock, 3);
    }

    @Test
    void restartPreservesLeaseAndRejectsStaleDelivery() throws Exception {
        RelayQueue.Delivery first;
        try (var queue = open()) {
            queue.submit("чек\n#42", Duration.ZERO);
            first = queue.poll(lease).orElseThrow();
        }
        try (var queue = open()) {
            assertTrue(queue.poll(lease).isEmpty());
            now = first.deadline();
            assertFalse(queue.ack(first));
            var second = queue.poll(lease).orElseThrow();
            assertEquals(first.id(), second.id());
            assertEquals(first.payload(), second.payload());
            assertEquals(2, second.attempt());
            assertFalse(queue.fail(first));
            assertFalse(queue.ack(first));
            assertTrue(queue.ack(second));
            assertFalse(queue.ack(second));
        }
        now = now.plus(lease);
        try (var queue = open()) {
            assertTrue(queue.poll(lease).isEmpty());
        }
    }

    @Test
    void backoffAndDeadLettersSurviveRestart() throws Exception {
        UUID id;
        try (var queue = open()) {
            id = queue.submit("report", Duration.ZERO);
            for (int delay : List.of(1, 2, 4)) {
                assertTrue(queue.fail(queue.poll(lease).orElseThrow()));
                now = now.plusSeconds(delay).minusNanos(1);
                assertTrue(queue.poll(lease).isEmpty());
                now = now.plusNanos(1);
            }
        }
        try (var queue = open()) {
            assertEquals(List.of(new RelayQueue.DeadLetter(id, "report", 3)), queue.deadLetters());
            assertTrue(queue.redrive(id));
            assertFalse(queue.redrive(id));
            var next = queue.poll(lease).orElseThrow();
            assertEquals(id, next.id());
            assertEquals(1, next.attempt());
        }
    }

    @Test
    void crashesConsumeAttemptBudget() throws Exception {
        try (var queue = open()) {
            queue.submit("x", Duration.ZERO);
            for (int attempt = 1; attempt <= 3; attempt++) {
                assertEquals(attempt, queue.poll(lease).orElseThrow().attempt());
                now = now.plus(lease);
            }
            assertTrue(queue.poll(lease).isEmpty());
            assertEquals(1, queue.deadLetters().size());
        }
    }

    @Test
    void onlyOneThreadCanClaimTheJob() throws Exception {
        try (var queue = open(); var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            queue.submit("x", Duration.ZERO);
            List<Future<Boolean>> claims = new ArrayList<>();
            for (int i = 0; i < 32; i++) claims.add(pool.submit(() -> queue.poll(lease).isPresent()));
            int winners = 0;
            for (var claim : claims) if (claim.get()) winners++;
            assertEquals(1, winners);
        }
    }

    @Test
    void earlierJobsTakePriority() throws Exception {
        try (var queue = open()) {
            var later = queue.submit("later", lease);
            var sooner = queue.submit("now", Duration.ZERO);
            var next = queue.poll(lease).orElseThrow();
            assertEquals(sooner, next.id());
            queue.ack(next);
            assertTrue(queue.poll(lease).isEmpty());
            now = now.plus(lease);
            assertEquals(later, queue.poll(lease).orElseThrow().id());
        }
    }

    @Test
    void directoryHasOneWriter() throws Exception {
        var queue = open();
        try (queue) {
            assertThrows(IOException.class, this::open);
        }
        assertThrows(IllegalStateException.class, () -> queue.poll(lease));
    }

    @Test
    void invalidFilesFailFastWithoutLeakingLock() throws Exception {
        var bad = Files.writeString(dir.resolve("bad.job"), "invalid");
        assertThrows(IOException.class, this::open);
        Files.delete(bad);
        try (var queue = open()) {
            assertThrows(IllegalArgumentException.class, () -> queue.poll(Duration.ZERO));
        }
    }
}
