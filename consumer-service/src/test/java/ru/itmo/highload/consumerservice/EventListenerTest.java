package ru.itmo.highload.consumerservice;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import lombok.SneakyThrows;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.kafka.support.Acknowledgment;
import ru.itmo.highload.common.Event;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class EventListenerTest {

    @ParameterizedTest
    @ValueSource(strings = {"{}", "{\"isPoison\":\"true\"}", "[1,2]", "42", "null", "true", "\"text\""})
    @SneakyThrows
    void acceptsOrdinaryJsonPayloads(String payload) {
        EventSink sink = mock();
        DeadLetterPublisher publisher = mock();
        Acknowledgment ack = mock();
        var listener = new EventListener(sink, JsonMapper.builder().build(), publisher, 1, 0);
        String json = """
                {"event_id":"00000000-0000-0000-0000-000000000001","run_id":"payload","user_id":1,
                 "seq":1,"type":"page_view","produced_at":"2026-01-01T00:00:00Z","payload":%s}
                """.formatted(payload);

        var record = new ConsumerRecord<>("events", 0, 0, "1", json);
        listener.consume(record, ack);

        var order = inOrder(sink, ack);
        order.verify(sink).store(any(Event.class), eq(record), eq(1));
        order.verify(ack).acknowledge();
        verifyNoInteractions(publisher);
    }

    @Test
    void sinkFailureLeavesTheOffsetUnacknowledged() {
        EventSink sink = mock();
        DeadLetterPublisher publisher = mock();
        Acknowledgment ack = mock();
        JsonMapper mapper = JsonMapper.builder().build();
        var listener = new EventListener(sink, mapper, publisher, 1, 0);
        var event = new Event(UUID.randomUUID(), "test", 1, Event.Type.PAGE_VIEW, 51,
                Instant.EPOCH, Map.of("isPoison", false));

        var record = new ConsumerRecord<>("events", 0, 13, "1", mapper.writeValueAsString(event));
        var failure = new IllegalStateException("sink unavailable");
        doThrow(failure).when(sink).store(event, record, 1);

        assertThatThrownBy(() -> listener.consume(record, ack)).isSameAs(failure);
        verifyNoInteractions(ack, publisher);
    }

    @Test
    @SneakyThrows
    void failedPublicationKeepsThePoisonOffsetUntilTheBrokerAcknowledgesIt() {
        EventSink sink = mock();
        DeadLetterPublisher publisher = mock();
        Acknowledgment ack = mock();
        JsonMapper mapper = JsonMapper.builder().build();
        var listener = new EventListener(sink, mapper, publisher, 1, 0);
        var poison = new Event(UUID.randomUUID(), "test", 1, Event.Type.PAGE_VIEW, 50,
                Instant.EPOCH, Map.of("isPoison", true));

        var record = new ConsumerRecord<>("events", 0, 12, "1", mapper.writeValueAsString(poison));
        String reason = "Poison event " + poison.eventId();
        when(publisher.publish(record, reason)).thenReturn(false, true);

        listener.consume(record, ack);
        listener.consume(record, ack);

        var order = inOrder(publisher, ack);
        order.verify(publisher).publish(record, reason);
        order.verify(ack).nack(Duration.ofSeconds(1));
        order.verify(publisher).publish(record, reason);
        order.verify(ack).acknowledge();
        order.verifyNoMoreInteractions();
        verifyNoInteractions(sink);
    }

}
