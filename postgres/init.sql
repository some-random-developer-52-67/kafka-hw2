CREATE TABLE sink_user_state (
    run_id           text   NOT NULL,
    user_id          bigint NOT NULL,
    last_write_order bigint NOT NULL DEFAULT 0,
    duplicate_count  bigint NOT NULL DEFAULT 0,
    PRIMARY KEY (run_id, user_id)
);

CREATE TABLE sink_events (
    event_id         uuid    PRIMARY KEY,
    run_id           text    NOT NULL,
    user_id          bigint  NOT NULL,
    seq              bigint  NOT NULL,
    write_order      bigint  NOT NULL,
    consumer_number  integer NOT NULL,
    source_topic     text    NOT NULL,
    source_partition integer NOT NULL,
    source_offset    bigint  NOT NULL,
    UNIQUE (run_id, user_id, write_order),
    FOREIGN KEY (run_id, user_id) REFERENCES sink_user_state (run_id, user_id)
);
