package ru.itmo.highload.consumerservice;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import ru.itmo.highload.common.Event;
import tools.jackson.databind.json.JsonMapper;

@Component
class EventListener {

    private final EventSink sink;
    private final JsonMapper mapper;
    private final int consumerNumber;
    private final long processingDelayMs;

    EventListener(
            EventSink sink,
            JsonMapper mapper,
            @Value("${consumer.number}") int consumerNumber,
            @Value("${consumer.processing-delay-ms}") long processingDelayMs
    ) {
        if (processingDelayMs < 0) {
            throw new IllegalArgumentException("PROCESSING_DELAY_MS must be non-negative");
        }
        this.sink = sink;
        this.mapper = mapper;
        this.consumerNumber = consumerNumber;
        this.processingDelayMs = processingDelayMs;
    }

    @KafkaListener(topics = "${consumer.topic}")
    void consume(ConsumerRecord<String, String> record) throws InterruptedException {
        Event event = mapper.readValue(record.value(), Event.class);
        Thread.sleep(processingDelayMs);
        if (Boolean.TRUE.equals(event.payload().get("isPoison"))) {
            throw new IllegalStateException("Poison event " + event.eventId());
        }
        sink.store(event, record, consumerNumber);
    }

}
