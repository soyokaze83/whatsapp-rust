-- Persistent contact metadata learned from app-state sync (critical_unblock_low)
-- and incoming peer messages, plus a per-device flag tracking whether an initial
-- full contact snapshot has been persisted.

CREATE TABLE contacts (
    jid TEXT NOT NULL,
    pn_jid TEXT,
    lid_jid TEXT,
    full_name TEXT,
    first_name TEXT,
    push_name TEXT,
    business_name TEXT,
    in_address_book INTEGER NOT NULL DEFAULT 0,
    device_id INTEGER NOT NULL DEFAULT 1,
    updated_at INTEGER NOT NULL DEFAULT (strftime('%s', 'now')),
    PRIMARY KEY (jid, device_id)
);

CREATE INDEX idx_contacts_device ON contacts (device_id);

CREATE TABLE contacts_sync_state (
    device_id INTEGER PRIMARY KEY NOT NULL,
    synced_at INTEGER NOT NULL DEFAULT (strftime('%s', 'now'))
);
