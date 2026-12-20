package dev.relayqueue;

import java.io.*;
import java.nio.channels.*;
import java.nio.file.*;
import java.time.Instant;
import java.util.*;

import static java.nio.file.StandardOpenOption.*;

final class JobStore implements Closeable {
    private final Path directory;
    private final FileChannel lockChannel;

    JobStore(Path directory) throws IOException {
        this.directory = Files.createDirectories(directory);
        lockChannel = FileChannel.open(directory.resolve("queue.lock"), CREATE, WRITE);
        try {
            if (lockChannel.tryLock() == null) throw new IOException("Queue in use");
        } catch (OverlappingFileLockException e) {
            lockChannel.close();
            throw new IOException("Queue in use", e);
        } catch (IOException e) {
            lockChannel.close();
            throw e;
        }
    }

    Map<UUID, Job> load() throws IOException {
        var jobs = new HashMap<UUID, Job>();
        try (var paths = Files.newDirectoryStream(directory, "*.job")) {
            for (Path path : paths) {
                var fields = new Properties();
                try (var input = Files.newInputStream(path)) {
                    fields.load(input);
                    var id = UUID.fromString(fields.getProperty("id"));
                    var token = fields.getProperty("token");
                    var job = new Job(id, Objects.requireNonNull(fields.getProperty("payload")),
                            Integer.parseInt(fields.getProperty("attempts")),
                            Instant.parse(fields.getProperty("due")),
                            token == null ? null : UUID.fromString(token),
                            switch (fields.getProperty("dead")) {
                                case "true" -> true;
                                case "false" -> false;
                                default -> throw new IllegalArgumentException();
                            });
                    if (!path.equals(file(id))) throw new IOException("Mismatched ID in " + path);
                    jobs.put(id, job);
                } catch (RuntimeException e) {
                    throw new IOException("Invalid job: " + path, e);
                }
            }
        }
        return jobs;
    }

    void save(Job job) throws IOException {
        var fields = new Properties();
        fields.setProperty("id", job.id().toString());
        fields.setProperty("payload", job.payload());
        fields.setProperty("attempts", Integer.toString(job.attempts()));
        fields.setProperty("due", job.due().toString());
        fields.setProperty("dead", Boolean.toString(job.dead()));
        if (job.token() != null) fields.setProperty("token", job.token().toString());

        Path staging = directory.resolve("pending.tmp");
        try (var out = FileChannel.open(staging, CREATE, WRITE, TRUNCATE_EXISTING)) {
            fields.store(Channels.newOutputStream(out), null);
            out.force(true);
        }
        Files.move(staging, file(job.id()), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }

    void remove(UUID id) throws IOException {
        Files.delete(file(id));
    }

    private Path file(UUID id) {
        return directory.resolve(id + ".job");
    }

    public void close() throws IOException {
        lockChannel.close();
    }
}
