package ru.itmo.highload.consumerservice;

import java.time.Duration;
import java.util.Collection;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.ConsumerSeekAware;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import ru.itmo.highload.common.Event;
import tools.jackson.databind.json.JsonMapper;

@Component
@Slf4j
class EventListener implements ConsumerSeekAware {

    private static final int MAX_ATTEMPTS = 3;
    private static final Duration PUBLICATION_RETRY_DELAY = Duration.ofSeconds(1);

    private final EventSink sink;
    private final JsonMapper mapper;
    private final DeadLetterPublisher publisher;
    private final int consumerNumber;
    private final long processingDelayMs;
    private final Map<TopicPartition, PendingDeadLetter> pending = new ConcurrentHashMap<>();

    EventListener(
            EventSink sink,
            JsonMapper mapper,
            DeadLetterPublisher publisher,
            @Value("${consumer.number}") int consumerNumber,
            @Value("${consumer.processing-delay-ms}") long processingDelayMs
    ) {
        if (processingDelayMs < 0) {
            throw new IllegalArgumentException("PROCESSING_DELAY_MS must be non-negative");
        }
        this.sink = sink;
        this.mapper = mapper;
        this.publisher = publisher;
        this.consumerNumber = consumerNumber;
        this.processingDelayMs = processingDelayMs;
    }

    @KafkaListener(topics = "${consumer.topic}")
    void consume(ConsumerRecord<String, String> record, Acknowledgment ack) throws InterruptedException {
        var partition = new TopicPartition(record.topic(), record.partition());
        PendingDeadLetter failure = pending.get(partition);
        if (failure == null || failure.offset() != record.offset()) {
            Event event = mapper.readValue(record.value(), Event.class);
            for (int attempt = 1; ; attempt++) {
                try {
                    process(event, record);
                    ack.acknowledge();
                    return;
                } catch (PoisonEventException e) {
                    log.warn("Processing failed at {} offset={} attempt={}/{}: {}",
                            partition, record.offset(), attempt, MAX_ATTEMPTS, e.getMessage());
                    if (attempt == MAX_ATTEMPTS) {
                        failure = new PendingDeadLetter(record.offset(), e.getMessage());
                        pending.put(partition, failure);
                        break;
                    }
                }
            }
        }

        if (publisher.publish(record, failure.reason())) {
            ack.acknowledge();
            pending.remove(partition);
        } else {
            ack.nack(PUBLICATION_RETRY_DELAY);
        }
    }

    private void process(Event event, ConsumerRecord<String, String> record) throws InterruptedException {
        Thread.sleep(processingDelayMs);
        if (event.payload() instanceof Map<?, ?> payload && Boolean.TRUE.equals(payload.get("isPoison"))) {
            throw new PoisonEventException(event);
        }
        sink.store(event, record, consumerNumber);
    }

    @Override
    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
        partitions.forEach(pending::remove);
    }

    private record PendingDeadLetter(long offset, String reason) {}

    private static class PoisonEventException extends RuntimeException {

        PoisonEventException(Event event) {
            super("Poison event " + event.eventId());
        }

    }

}
