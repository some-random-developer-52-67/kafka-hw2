package ru.itmo.highload.consumerservice;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import ru.itmo.highload.common.Event;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

class EventListenerTest {

    @Test
    void poisonCannotReachTheSinkOrReturnSuccessfully() {
        EventSink sink = mock();
        JsonMapper mapper = JsonMapper.builder().build();
        var listener = new EventListener(sink, mapper, 1, 0);
        var poison = new Event(UUID.randomUUID(), "test", 1, Event.Type.PAGE_VIEW, 50,
                Instant.EPOCH, Map.of("isPoison", true));
        var record = new ConsumerRecord<>("events", 0, 12, "1", mapper.writeValueAsString(poison));

        assertThatThrownBy(() -> listener.consume(record)).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(poison.eventId().toString());
        verifyNoInteractions(sink);
    }

}
