CREATE TABLE search_topics (
    topic_key text PRIMARY KEY,
    expected_start_command_id uuid
);

CREATE TABLE subscriptions (
    topic_key text NOT NULL REFERENCES search_topics (topic_key),
    user_id bigint NOT NULL,
    requested_title text NOT NULL,
    max_price_kopecks bigint NOT NULL CHECK (max_price_kopecks >= 0),
    PRIMARY KEY (topic_key, user_id)
);

CREATE TABLE command_outbox (
    position bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    message_id uuid NOT NULL UNIQUE,
    topic_key text NOT NULL REFERENCES search_topics (topic_key),
    payload jsonb NOT NULL
);
