package ru.itmo.highload.producerservice;

import java.util.ArrayDeque;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.common.errors.RetriableException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.context.event.EventListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import ru.itmo.highload.common.Event;
import ru.itmo.highload.producerservice.generator.EventGenerator;
import ru.itmo.highload.producerservice.generator.RunExpectations;

@Component
class ProducerRun {

    private static final Logger log = LoggerFactory.getLogger(ProducerRun.class);

    private final KafkaTemplate<String, Event> kafka;
    private final int producerNumber;
    private final boolean useUserKey;
    private final long intervalNanos;
    private final CountDownLatch stopping = new CountDownLatch(1);
    private CompletableFuture<Void> inFlight = CompletableFuture.completedFuture(null);

    ProducerRun(
            KafkaTemplate<String, Event> kafka,
            @Value("${producer.number}") int producerNumber,
            @Value("${producer.key-mode}") String keyMode,
            @Value("${producer.events-per-second}") int eventsPerSecond
    ) {
        this.kafka = kafka;
        this.producerNumber = producerNumber;
        this.useUserKey = switch (keyMode) {
            case "user_id" -> true;
            case "none" -> false;
            default -> throw new IllegalArgumentException("KEY_MODE must be user_id or none");
        };
        if (eventsPerSecond <= 0) {
            throw new IllegalArgumentException("EVENTS_PER_SECOND must be positive");
        }
        this.intervalNanos = TimeUnit.SECONDS.toNanos(1) / eventsPerSecond;
    }

    void publish(RunExpectations run) throws InterruptedException {
        var users = run.usersForProducer(producerNumber);
        var generators = new ArrayDeque<EventGenerator>();
        users.forEach(user -> generators.add(new EventGenerator(run.runId(), user)));
        log.info("Starting run={} producer={} users={}", run.runId(), producerNumber, users);

        long expected = users.stream().mapToLong(RunExpectations.User::eventCount).sum();
        long acknowledged = 0;
        long nextSend = System.nanoTime();
        while (!generators.isEmpty() && !stopping.await(nextSend - System.nanoTime(), TimeUnit.NANOSECONDS)) {
            var generator = generators.removeFirst();
            var next = generator.next();
            if (next.isEmpty()) {
                continue;
            }
            Event event = next.orElseThrow();
            nextSend = System.nanoTime() + intervalNanos;
            try {
                var delivery = send(generator, event);
                if (delivery == null) {
                    break;
                }
                delivery.join();
                acknowledged++;
            } catch (RuntimeException failure) {
                log.error("Send failed run={} event_id={} user_id={} seq={}",
                        run.runId(), event.eventId(), event.userId(), event.seq(), failure);
                if (!isRetriable(failure)) {
                    throw failure;
                }
                nextSend = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
            }
            generators.addLast(generator);
        }
        log.info("Run {} run={} producer={} acknowledged={}",
                acknowledged == expected ? "complete" : "stopped", run.runId(), producerNumber, acknowledged);
    }

    private synchronized CompletableFuture<Void> send(EventGenerator generator, Event event) {
        if (stopping.getCount() == 0) {
            return null;
        }
        String key = useUserKey ? Long.toString(event.userId()) : null;
        inFlight = kafka.send("events", key, event).thenAccept(result -> generator.acknowledge(event.eventId()));
        log.debug("Submitted event_id={} user_id={} seq={}", event.eventId(), event.userId(), event.seq());
        return inFlight;
    }

    @EventListener(ContextClosedEvent.class)
    synchronized void stop() {
        stopping.countDown();
        if (!inFlight.isDone()) {
            log.info("Flushing pending Kafka delivery");
            kafka.flush();
            inFlight.join();
            log.info("Pending Kafka delivery acknowledged");
        }
    }

    private static boolean isRetriable(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof RetriableException) {
                return true;
            }
        }
        return false;
    }

}
