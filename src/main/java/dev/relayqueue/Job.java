package dev.relayqueue;

import java.time.Instant;
import java.util.UUID;

record Job(UUID id, String payload, int attempts, Instant due, UUID token, boolean dead) {
    Job claim(Instant deadline) {
        return new Job(id, payload, attempts + 1, deadline, UUID.randomUUID(), false);
    }

    Job retry(Instant now, int limit) {
        long delay = Math.min(300L, 1L << Math.min(9, attempts - 1));
        return new Job(id, payload, attempts, now.plusSeconds(delay), null, attempts >= limit);
    }
}
