-- For databases created with the old physical ledger_entries table. This only
-- renames the table so schema.sql can create the view with the old name. The
-- old rows stay in ledger_entries_legacy until you check and drop them.
USE ledger;
ALTER TABLE ledger_entries RENAME TO ledger_entries_legacy;
