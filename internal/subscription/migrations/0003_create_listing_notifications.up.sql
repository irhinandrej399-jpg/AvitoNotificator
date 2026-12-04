CREATE TABLE processed_events (
    message_id text PRIMARY KEY
);

-- Notifications survive subscription removal and can be rechecked against a later subscription.
CREATE TABLE listing_notifications (
    topic_key text NOT NULL,
    user_id bigint NOT NULL,
    listing_id text NOT NULL,
    listing_version bigint NOT NULL,
    price_kopecks bigint NOT NULL CHECK (price_kopecks >= 0),
    url text NOT NULL,
    PRIMARY KEY (topic_key, user_id, listing_id, listing_version)
);
