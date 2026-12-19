-- Schema for crdb-ledger (CockroachDB v23.1).
CREATE DATABASE IF NOT EXISTS ledger;
USE ledger;

CREATE TABLE IF NOT EXISTS accounts (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    account_name STRING NOT NULL,
    currency_code STRING NOT NULL,
    balance_minor INT8 NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT accounts_name_not_empty CHECK (length(trim(account_name)) BETWEEN 1 AND 100),
    CONSTRAINT accounts_currency_format CHECK (currency_code ~ '^[A-Z]{3}$'),
    CONSTRAINT accounts_balance_nonnegative CHECK (balance_minor >= 0),
    CONSTRAINT accounts_id_currency_unique UNIQUE (id, currency_code)
);

CREATE TABLE IF NOT EXISTS transfers (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    idempotency_key STRING NOT NULL,
    from_account_id UUID NOT NULL,
    to_account_id UUID NOT NULL,
    currency_code STRING NOT NULL,
    amount_minor INT8 NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT transfers_idempotency_key_unique UNIQUE (idempotency_key),
    CONSTRAINT transfers_idempotency_key_length CHECK (
        length(idempotency_key) BETWEEN 1 AND 128 AND length(trim(idempotency_key)) > 0
    ),
    CONSTRAINT transfers_different_accounts CHECK (from_account_id <> to_account_id),
    CONSTRAINT transfers_amount_positive CHECK (amount_minor > 0),
    CONSTRAINT transfers_currency_format CHECK (currency_code ~ '^[A-Z]{3}$'),
    CONSTRAINT transfers_sender_currency_fk
        FOREIGN KEY (from_account_id, currency_code)
        REFERENCES accounts (id, currency_code)
        ON DELETE RESTRICT ON UPDATE RESTRICT,
    CONSTRAINT transfers_recipient_currency_fk
        FOREIGN KEY (to_account_id, currency_code)
        REFERENCES accounts (id, currency_code)
        ON DELETE RESTRICT ON UPDATE RESTRICT
);

-- Each persisted transfer contributes exactly one debit and one equal credit.
-- Deriving them from transfers means a transfer can't have half a posting or
-- post to an account other than the recorded sender/recipient.
CREATE OR REPLACE VIEW ledger_entries AS
    SELECT
        id AS transfer_id,
        from_account_id AS account_id,
        currency_code,
        'debit'::STRING AS side,
        amount_minor,
        created_at
    FROM transfers
    UNION ALL
    SELECT
        id AS transfer_id,
        to_account_id AS account_id,
        currency_code,
        'credit'::STRING AS side,
        amount_minor,
        created_at
    FROM transfers;
