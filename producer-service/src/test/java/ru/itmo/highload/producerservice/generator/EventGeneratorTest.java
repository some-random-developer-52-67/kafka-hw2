package ru.itmo.highload.producerservice.generator;

import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import ru.itmo.highload.common.Event;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class EventGeneratorTest {

    @Test
    void generatesTheControlRunFromTheExpectationsFile() {
        var run = RunExpectations.read(Path.of("..", "runs", "example-run.json"));
        var eventIds = new HashSet<UUID>();
        int poisonCount = 0;

        assertThat(run.runId()).isEqualTo("example-run");
        for (int producer = 1; producer <= 3; producer++) {
            var users = run.usersForProducer(producer);
            assertThat(users).extracting(RunExpectations.User::userId)
                    .containsExactly((long) producer, producer + 3L);
            for (var user : users) {
                var generator = new EventGenerator(run.runId(), user);
                for (int seq = 1; seq <= 51; seq++) {
                    Event event = generator.next().orElseThrow();
                    assertThat(event.userId()).isEqualTo(user.userId());
                    assertThat(event.seq()).isEqualTo(seq);
                    assertThat(event.runId()).isEqualTo(run.runId());
                    assertThat(eventIds.add(event.eventId())).isTrue();
                    assertThat(event.payload()).isEqualTo(Map.of("isPoison", seq == 50));
                    if (Map.of("isPoison", true).equals(event.payload())) {
                        poisonCount++;
                    }
                    generator.acknowledge(event.eventId());
                }
                assertThat(generator.next()).isEmpty();
            }
        }
        assertThat(eventIds).hasSize(306);
        assertThat(poisonCount).isEqualTo(6);
    }

    @Test
    void shortUserSequencesNeverReachTheFirstPoisonEvent() {
        for (int user = 1; user <= 1000; user++) {
            var generator = new EventGenerator("short-series", new RunExpectations.User(user, 49));
            for (int seq = 1; seq <= 49; seq++) {
                Event event = generator.next().orElseThrow();
                assertThat(event.payload()).isEqualTo(Map.of("isPoison", false));
                generator.acknowledge(event.eventId());
            }
            assertThat(generator.next()).isEmpty();
        }
    }

    @Test
    void retriesTheSameRecordAndOnlyAdvancesOnMatchingAcknowledgement() {
        var generator = new EventGenerator("retry-run", new RunExpectations.User(42, 2));
        Event first = generator.next().orElseThrow();
        assertThatThrownBy(() -> generator.acknowledge(UUID.randomUUID()))
                .isInstanceOf(IllegalStateException.class);
        assertThat(generator.next()).containsSame(first);
        generator.acknowledge(first.eventId());
        Event second = generator.next().orElseThrow();
        assertThatThrownBy(() -> generator.acknowledge(first.eventId()))
                .isInstanceOf(IllegalStateException.class);
        assertThat(generator.next()).containsSame(second);
        assertThat(second.seq()).isEqualTo(2);
        assertThat(second.eventId()).isNotEqualTo(first.eventId());
    }

    @Test
    void writesTheEventWireFormat() {
        var mapper = JsonMapper.builder().build();
        var generator = new EventGenerator("wire-run", new RunExpectations.User(42, 1));
        Event event = generator.next().orElseThrow();
        var json = mapper.readTree(mapper.writeValueAsString(event));

        assertThat(json.propertyNames()).containsExactlyInAnyOrder(
                "run_id", "event_id", "user_id", "seq", "type", "produced_at", "payload");
        assertThat(json.get("type").asString()).isIn("page_view", "add_to_cart", "purchase");
        assertThat(json.get("payload").get("isPoison").isBoolean()).isTrue();
        assertThat(mapper.treeToValue(json, Event.class)).isEqualTo(event);
    }

    @Test
    void assignsByListPositionEvenForNonConsecutiveIds() {
        var run = new RunExpectations("positions", List.of(
                new RunExpectations.User(30, 2), new RunExpectations.User(9, 0)));

        assertThat(run.usersForProducer(1)).containsExactly(run.users().getFirst());
        assertThat(run.usersForProducer(2)).containsExactly(run.users().getLast());
        assertThat(run.usersForProducer(3)).isEmpty();
        assertThat(new EventGenerator(run.runId(), run.users().getLast()).next()).isEmpty();
        assertThatThrownBy(() -> run.usersForProducer(0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new RunExpectations("duplicates", List.of(
                new RunExpectations.User(42, 1), new RunExpectations.User(42, 2))))
                .isInstanceOf(IllegalArgumentException.class);
    }

}
