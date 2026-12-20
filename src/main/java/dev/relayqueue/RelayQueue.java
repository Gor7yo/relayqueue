package dev.relayqueue;

import java.io.*;
import java.nio.file.Path;
import java.time.*;
import java.util.*;

public final class RelayQueue implements Closeable {
    public record Delivery(UUID id, String payload, int attempt, UUID token, Instant deadline) {}
    public record DeadLetter(UUID id, String payload, int attempts) {}

    private final Clock clock;
    private final int limit;
    private final JobStore store;
    private final Map<UUID, Job> jobs;
    private final NavigableSet<Job> timeline = new TreeSet<>(
            Comparator.comparing(Job::due).thenComparing(Job::id));
    private boolean closed;

    public RelayQueue(Path directory, Clock clock, int limit) throws IOException {
        if (limit < 1) throw new IllegalArgumentException("Attempt limit must be positive");
        this.clock = Objects.requireNonNull(clock);
        this.limit = limit;
        store = new JobStore(directory);
        try {
            jobs = store.load();
            jobs.values().stream().filter(job -> !job.dead()).forEach(timeline::add);
        } catch (IOException | RuntimeException e) {
            store.close();
            throw e;
        }
    }

    public synchronized UUID submit(String payload, Duration delay) throws IOException {
        ensureOpen();
        if (delay.isNegative()) throw new IllegalArgumentException("Negative delay");
        var id = UUID.randomUUID();
        commit(new Job(id, Objects.requireNonNull(payload), 0, clock.instant().plus(delay), null, false));
        return id;
    }

    public synchronized Optional<Delivery> poll(Duration lease) throws IOException {
        ensureOpen();
        if (!lease.isPositive()) throw new IllegalArgumentException("Lease must be positive");
        while (!timeline.isEmpty()) {
            var job = timeline.first();
            Instant now = clock.instant();
            if (job.due().isAfter(now)) break;
            if (job.attempts() >= limit) {
                commit(job.retry(now, limit));
                continue;
            }
            var next = job.claim(now.plus(lease));
            commit(next);
            return Optional.of(new Delivery(next.id(), next.payload(), next.attempts(), next.token(), next.due()));
        }
        return Optional.empty();
    }

    public synchronized boolean ack(Delivery delivery) throws IOException {
        var job = active(delivery);
        if (job == null) return false;
        store.remove(job.id());
        jobs.remove(job.id());
        timeline.remove(job);
        return true;
    }

    public synchronized boolean fail(Delivery delivery) throws IOException {
        var job = active(delivery);
        if (job == null) return false;
        commit(job.retry(clock.instant(), limit));
        return true;
    }

    public synchronized List<DeadLetter> deadLetters() {
        ensureOpen();
        return jobs.values().stream().filter(Job::dead)
                .map(job -> new DeadLetter(job.id(), job.payload(), job.attempts())).toList();
    }

    public synchronized boolean redrive(UUID id) throws IOException {
        ensureOpen();
        var job = jobs.get(id);
        if (job == null || !job.dead()) return false;
        commit(new Job(id, job.payload(), 0, clock.instant(), null, false));
        return true;
    }

    private Job active(Delivery delivery) {
        ensureOpen();
        var job = jobs.get(delivery.id());
        if (job == null || job.token() == null || !job.token().equals(delivery.token())
                || !clock.instant().isBefore(job.due())) return null;
        return job;
    }

    private void commit(Job job) throws IOException {
        store.save(job);
        var previous = jobs.put(job.id(), job);
        if (previous != null) timeline.remove(previous);
        if (!job.dead()) timeline.add(job);
    }

    private void ensureOpen() {
        if (closed) throw new IllegalStateException("Queue closed");
    }

    @Override
    public synchronized void close() throws IOException {
        closed = true;
        store.close();
    }
}
