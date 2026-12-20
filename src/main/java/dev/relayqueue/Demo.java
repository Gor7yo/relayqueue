package dev.relayqueue;

import java.nio.file.*;
import java.time.*;

public final class Demo {
    public static void main(String[] args) throws Exception {
        Path dir = Files.createTempDirectory("relay-demo-");
        var start = Instant.parse("2026-01-01T00:00:00Z");
        var lease = Duration.ofSeconds(30);
        RelayQueue.Delivery first;
        try (var queue = new RelayQueue(dir, Clock.fixed(start, ZoneOffset.UTC), 3)) {
            queue.submit("render-invoice:124", Duration.ZERO);
            first = queue.poll(lease).orElseThrow();
            System.out.println("Worker A stopped before ACK: " + first.id());
        }
        try (var queue = new RelayQueue(dir, Clock.fixed(start.plus(lease), ZoneOffset.UTC), 3)) {
            var second = queue.poll(lease).orElseThrow();
            System.out.println("Worker B received attempt " + second.attempt() + ": " + second.id());
            System.out.println("Late ACK accepted: " + queue.ack(first));
            System.out.println("Current ACK accepted: " + queue.ack(second));
        }
        Files.delete(dir.resolve("queue.lock"));
        Files.delete(dir);
    }
}
