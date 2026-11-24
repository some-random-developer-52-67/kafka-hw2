package ru.itmo.highload.common;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;

public record Event(
        @JsonProperty("event_id") UUID eventId,
        @JsonProperty("run_id") String runId,
        @JsonProperty("user_id") long userId,
        Type type,
        long seq,
        @JsonProperty("produced_at") @JsonFormat(shape = JsonFormat.Shape.STRING) Instant producedAt,
        Map<String, Object> payload
) {

    public enum Type {
        @JsonProperty("page_view") PAGE_VIEW,
        @JsonProperty("add_to_cart") ADD_TO_CART,
        @JsonProperty("purchase") PURCHASE
    }

}
