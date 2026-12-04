ALTER TABLE subscriptions
    ADD COLUMN removal_token uuid NOT NULL UNIQUE DEFAULT gen_random_uuid();
