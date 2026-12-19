USE ledger;

-- Demo rows only. Fixed IDs and keys make the script safe to run again;
-- ledger_entries is a view, so it fills itself from transfers.
BEGIN;

INSERT INTO accounts (id, account_name, currency_code, balance_minor)
VALUES
    ('10000000-0000-4000-8000-000000000001', 'Demo checking', 'USD', 97500),
    ('10000000-0000-4000-8000-000000000002', 'Demo savings', 'USD', 6500),
    ('10000000-0000-4000-8000-000000000003', 'Demo spending', 'USD', 1000)
ON CONFLICT (id) DO NOTHING;

INSERT INTO transfers
    (id, idempotency_key, from_account_id, to_account_id, currency_code, amount_minor)
VALUES
    (
        '20000000-0000-4000-8000-000000000001',
        'demo-transfer-0001',
        '10000000-0000-4000-8000-000000000001',
        '10000000-0000-4000-8000-000000000002',
        'USD',
        2500
    ),
    (
        '20000000-0000-4000-8000-000000000002',
        'demo-transfer-0002',
        '10000000-0000-4000-8000-000000000002',
        '10000000-0000-4000-8000-000000000003',
        'USD',
        1000
    )
ON CONFLICT (id) DO NOTHING;

COMMIT;
