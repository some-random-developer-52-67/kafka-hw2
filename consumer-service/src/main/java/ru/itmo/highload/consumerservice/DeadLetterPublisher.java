package ru.itmo.highload.consumerservice;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutionException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Headers;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@Slf4j
class DeadLetterPublisher {

    private final KafkaTemplate<String, String> kafka;

    boolean publish(ConsumerRecord<String, String> source, String reason) throws InterruptedException {
        var message = new ProducerRecord<>("events.dlt", source.partition(), source.key(), source.value(),
                source.headers());

        Headers headers = message.headers();
        header(headers, "original-topic", source.topic());
        header(headers, "original-partition", Integer.toString(source.partition()));
        header(headers, "original-offset", Long.toString(source.offset()));
        header(headers, "failure-reason", reason);

        try {
            var metadata = kafka.send(message).get().getRecordMetadata();
            log.info("DLT ACK {}-{} offset={} for {}-{} offset={}", metadata.topic(), metadata.partition(),
                    metadata.offset(), source.topic(), source.partition(), source.offset());
            return true;
        } catch (ExecutionException | org.springframework.kafka.KafkaException | org.apache.kafka.common.KafkaException e) {
            log.warn("DLT publication failed for {}-{} offset={}: {}",
                    source.topic(), source.partition(), source.offset(), e.toString());
            return false;
        }
    }

    private static void header(Headers headers, String name, String value) {
        headers.remove(name);
        headers.add(name, value.getBytes(StandardCharsets.UTF_8));
    }

}
