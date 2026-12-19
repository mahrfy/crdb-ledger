USE ledger;

-- Transfer history per account, newest first. STORING avoids a primary-index
-- lookup when reading the ledger_entries view.
CREATE INDEX IF NOT EXISTS transfers_sender_created_idx
    ON transfers (from_account_id, created_at DESC, id)
    STORING (currency_code, amount_minor);
CREATE INDEX IF NOT EXISTS transfers_recipient_created_idx
    ON transfers (to_account_id, created_at DESC, id)
    STORING (currency_code, amount_minor);
