import { Migration } from '@mikro-orm/migrations';

export class Migration20261128000003_CreateWalletLedgerEntries extends Migration {
  public override async up(): Promise<void> {
    this.addSql(`
      CREATE TABLE wallet_ledger_entries (
        id uuid PRIMARY KEY,
        wallet_id uuid NOT NULL REFERENCES wallets(id) ON DELETE RESTRICT,
        transaction_id uuid NOT NULL REFERENCES wager_transactions(id) ON DELETE RESTRICT,
        direction varchar(10) NOT NULL,
        amount numeric(19,2) NOT NULL,
        currency varchar(3) NOT NULL,
        balance_before numeric(19,2) NOT NULL,
        balance_after numeric(19,2) NOT NULL,
        created_at timestamptz NOT NULL DEFAULT now(),
        CONSTRAINT uq_wallet_ledger_wallet_tx UNIQUE (wallet_id, transaction_id),
        CONSTRAINT chk_wallet_ledger_direction CHECK (direction IN ('DEBIT', 'CREDIT')),
        CONSTRAINT chk_wallet_ledger_amount_positive CHECK (amount > 0),
        CONSTRAINT chk_wallet_ledger_currency_iso CHECK (currency ~ '^[A-Z]{3}$'),
        CONSTRAINT chk_wallet_ledger_balances_non_negative CHECK (
          balance_before >= 0 AND balance_after >= 0
        ),
        CONSTRAINT chk_wallet_ledger_arithmetic CHECK (
          (direction = 'CREDIT' AND balance_after = balance_before + amount)
          OR
          (direction = 'DEBIT' AND balance_after = balance_before - amount)
        )
      );
    `);

    this.addSql(`
      CREATE INDEX idx_wallet_ledger_cursor
      ON wallet_ledger_entries (wallet_id, created_at, id);
    `);

    this.addSql(`
      CREATE OR REPLACE FUNCTION prevent_wallet_ledger_mutation()
      RETURNS trigger
      LANGUAGE plpgsql
      AS $$
      BEGIN
        RAISE EXCEPTION 'wallet_ledger_entries is immutable: % operation is forbidden', TG_OP
          USING ERRCODE = '23514';
      END;
      $$;
    `);

    this.addSql(`
      CREATE TRIGGER trg_wallet_ledger_entries_immutable
      BEFORE UPDATE OR DELETE ON wallet_ledger_entries
      FOR EACH ROW
      EXECUTE FUNCTION prevent_wallet_ledger_mutation();
    `);
  }

  public override async down(): Promise<void> {
    this.addSql('DROP TRIGGER IF EXISTS trg_wallet_ledger_entries_immutable ON wallet_ledger_entries;');
    this.addSql('DROP FUNCTION IF EXISTS prevent_wallet_ledger_mutation();');
    this.addSql('DROP INDEX IF EXISTS idx_wallet_ledger_cursor;');
    this.addSql('DROP TABLE IF EXISTS wallet_ledger_entries;');
  }
}
