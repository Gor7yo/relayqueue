# RelayQueue

[![Verify](https://github.com/Gor7yo/relayqueue/actions/workflows/verify.yml/badge.svg)](https://github.com/Gor7yo/relayqueue/actions/workflows/verify.yml) ![Java 21](https://img.shields.io/badge/Java-21-245A91) ![Stack](https://img.shields.io/badge/Runtime%20dependencies-0-498333)

An embedded Java 21 work queue for a single process with multiple worker threads. Jobs survive process restarts. A worker that misses its deadline loses the right to acknowledge its delivery.

No runtime dependencies. JUnit is used only in tests.

## Run the recovery demo

Use Maven 3.9+ and JDK 21.

```sh
mvn verify
java -cp target/relayqueue-1.0.0.jar dev.relayqueue.Demo
```

Worker A takes a job and exits without acknowledging it. The demo reopens the directory with a clock advanced by 30 seconds. Worker B receives attempt two. A late acknowledgement returns false and B's acknowledgement returns true.

## Embed it

```java
try (var queue = new RelayQueue(Path.of("data"), Clock.systemUTC(), 3)) {
    queue.submit("invoice:124", Duration.ZERO);
    var delivery = queue.poll(Duration.ofSeconds(30)).orElseThrow();
    try {
        renderInvoice(delivery.id(), delivery.payload());
    } catch (InvoiceException e) {
        queue.fail(delivery);
        throw e;
    }
    if (!queue.ack(delivery)) {
        logger.warn("Lease expired for {}", delivery.id());
    }
}
```

The application supplies the invoice handler, its exception type and logger. Share one queue across workers. Polling is nonblocking when there is no due job. Workers should pause between empty polls.

## Delivery contract

```mermaid
stateDiagram-v2
    [*] --> Scheduled: submit
    Scheduled --> Leased: poll when due
    Leased --> Scheduled: fail with retries left
    Leased --> Leased: expired and reclaimed
    Leased --> Dead: attempt limit reached on failure or expiry
    Dead --> Scheduled: redrive
    Leased --> [*]: ack
```

Each claim persists a fresh token and deadline before returning. Both ack and fail check the token and the deadline. An explicit failure schedules a retry after 1, 2, 4, 8 seconds and so on up to 300 seconds. Expired deliveries become eligible on the next poll. The attempt budget includes the first delivery. The final expired lease enters deadLetters on the next poll. Redrive resets the budget and preserves the job ID.

A worker can finish an external side effect and crash before acknowledgement. Use the stable job ID as an idempotency key at the destination. The queue cannot guarantee exactly-once external effects.

## Storage decisions

| Component | Responsibility |
| --- | --- |
| RelayQueue | Serializes transitions and indexes jobs by ID and next due time |
| Job | Immutable delivery state and retry policy |
| JobStore | Holds the directory lock, persists transitions and restores records |

One local directory holds one file per outstanding job. A transition writes a staging file, forces it to disk and atomically replaces the job file before updating the in-memory index. Startup ignores the staging file and fails on malformed records. Ack deletes the job file. Use a dedicated directory on a local filesystem supporting atomic replacement and file locks.

The ordered index costs O(log n) per insertion or removal. Startup reads every job and rebuilds the index in O(n log n). All payloads fit in memory by design. Disk writes are serialized and handler execution happens outside the lock. This favors small, recoverable local workloads. Directory metadata is not explicitly synced, so sudden power loss has weaker guarantees than process restart.

## Tests

Seven deterministic tests cover exclusive directory ownership, corrupt files, delayed jobs, restart and stale acknowledgements, retry and redrive, exhausted leases and a 32-worker race. Time advances through a test clock without sleeping.

