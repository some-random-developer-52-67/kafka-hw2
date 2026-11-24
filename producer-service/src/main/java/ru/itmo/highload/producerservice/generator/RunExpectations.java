package ru.itmo.highload.producerservice.generator;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import tools.jackson.databind.json.JsonMapper;

public record RunExpectations(@JsonProperty("run_id") String runId, List<User> users) {

    private static final int PRODUCER_COUNT = 3;
    private static final JsonMapper MAPPER = JsonMapper.builder().build();

    public RunExpectations {
        if (runId == null || runId.isBlank()) {
            throw new IllegalArgumentException("run_id must not be blank");
        }
        users = List.copyOf(users);
        var ids = new HashSet<Long>();
        for (User user : users) {
            if (!ids.add(user.userId())) {
                throw new IllegalArgumentException("Duplicate user_id: " + user.userId());
            }
        }
    }

    public static RunExpectations read(Path path) {
        return MAPPER.readValue(path.toFile(), RunExpectations.class);
    }

    public List<User> usersForProducer(int producerNumber) {
        if (producerNumber < 1 || producerNumber > PRODUCER_COUNT) {
            throw new IllegalArgumentException("Producer number must be between 1 and " + PRODUCER_COUNT);
        }
        var assigned = new ArrayList<User>();
        for (int index = producerNumber - 1; index < users.size(); index += PRODUCER_COUNT) {
            assigned.add(users.get(index));
        }
        return List.copyOf(assigned);
    }

    public record User(
            @JsonProperty(value = "user_id", required = true) long userId,
            @JsonProperty(value = "event_count", required = true) long eventCount
    ) {

        public User {
            if (eventCount < 0) {
                throw new IllegalArgumentException("event_count must be non-negative");
            }
        }

    }

}
