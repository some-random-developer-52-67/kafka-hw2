package ru.itmo.highload.producerservice.generator;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import ru.itmo.highload.common.Event;

/** Holds the pending event for one user until Kafka acknowledges its delivery. */
public final class EventGenerator {

    private static final List<Event.Type> TYPES = List.of(Event.Type.values());

    private final String runId;
    private final RunExpectations.User user;
    private long acknowledgedSeq;
    private Event pending;

    public EventGenerator(String runId, RunExpectations.User user) {
        this.runId = runId;
        this.user = user;
    }

    public synchronized Optional<Event> next() {
        if (acknowledgedSeq == user.eventCount()) {
            return Optional.empty();
        }
        if (pending == null) {
            long seq = acknowledgedSeq + 1;
            Event.Type type = TYPES.get(ThreadLocalRandom.current().nextInt(TYPES.size()));
            pending = new Event(UUID.randomUUID(), runId, user.userId(), type, seq,
                    Instant.now(), Map.of("isPoison", seq % 50 == 0));
        }
        return Optional.of(pending);
    }

    public synchronized void acknowledge(UUID eventId) {
        if (pending == null || !pending.eventId().equals(eventId)) {
            throw new IllegalStateException("No pending event with id " + eventId);
        }
        acknowledgedSeq = pending.seq();
        pending = null;
    }

}
