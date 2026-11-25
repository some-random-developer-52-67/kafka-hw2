package ru.itmo.highload.consumerservice;

import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;
import ru.itmo.highload.common.Event;

@Repository
@RequiredArgsConstructor
class EventSink {

    private final JdbcClient jdbc;

    @Transactional
    public void store(Event event, ConsumerRecord<String, String> record, int consumerNumber) {
        jdbc.sql("""
                INSERT INTO sink_user_state (run_id, user_id) VALUES (?, ?)
                ON CONFLICT (run_id, user_id) DO NOTHING
                """).params(event.runId(), event.userId()).update();

        // Hold this user's row until commit so write_order follows the order of committed writes.
        long lastOrder = jdbc.sql("""
                SELECT last_write_order FROM sink_user_state
                WHERE run_id = ? AND user_id = ? FOR UPDATE
                """).params(event.runId(), event.userId()).query(Long.class).single();

        int inserted = jdbc.sql("""
                INSERT INTO sink_events (event_id, run_id, user_id, seq, write_order,
                                         consumer_number, source_topic, source_partition, source_offset)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (event_id) DO NOTHING
                """).params(event.eventId(), event.runId(), event.userId(), event.seq(), lastOrder + 1,
                        consumerNumber, record.topic(), record.partition(), record.offset()).update();

        if (inserted == 1) {
            jdbc.sql("""
                    UPDATE sink_user_state SET last_write_order = last_write_order + 1
                    WHERE run_id = ? AND user_id = ?
                    """).params(event.runId(), event.userId()).update();
        } else {
            jdbc.sql("""
                    UPDATE sink_user_state SET duplicate_count = duplicate_count + 1
                    WHERE run_id = ? AND user_id = ?
                    """).params(event.runId(), event.userId()).update();
        }
    }

}
