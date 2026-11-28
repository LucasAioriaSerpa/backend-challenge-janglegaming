import { Migration } from '@mikro-orm/migrations';

export class Migration20261128000001_CreateWallets extends Migration {
  public override async up(): Promise<void> {
    this.addSql(`
      CREATE TABLE wallets (
        id uuid PRIMARY KEY,
        player_id varchar(100) NOT NULL,
        currency varchar(3) NOT NULL,
        balance numeric(19,2) NOT NULL DEFAULT 0.00,
        version integer NOT NULL DEFAULT 1,
        created_at timestamptz NOT NULL DEFAULT now(),
        updated_at timestamptz NOT NULL DEFAULT now(),
        CONSTRAINT uq_wallets_player_currency UNIQUE (player_id, currency),
        CONSTRAINT chk_wallets_currency_iso CHECK (currency ~ '^[A-Z]{3}$'),
        CONSTRAINT chk_wallets_balance_non_negative CHECK (balance >= 0),
        CONSTRAINT chk_wallets_version_positive CHECK (version >= 1)
      );
    `);
  }

  public override async down(): Promise<void> {
    this.addSql('DROP TABLE IF EXISTS wallets;');
  }
}
