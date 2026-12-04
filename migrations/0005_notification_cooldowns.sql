-- Last successful delivery of a notification, so the `(pool, account, kind)`
-- cooldown survives a process exit. `scan-once` is a new process every
-- run; an in-memory cooldown would alert the same position on every
-- schedule. `account` is empty when the notification names no account.
-- `sent_at` is unix seconds. A failed or dropped send never writes a row,
-- so a delivery that did not happen does not start a cooldown.
CREATE TABLE notification_cooldowns (
    pool TEXT NOT NULL,
    account TEXT NOT NULL,
    kind TEXT NOT NULL,
    sent_at BIGINT NOT NULL,
    PRIMARY KEY (pool, account, kind)
);
