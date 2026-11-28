import { Migration } from '@mikro-orm/migrations';

export class Migration20261128000002_CreateWagerTransactions extends Migration {
  public override async up(): Promise<void> {
    this.addSql(`
      CREATE TABLE wager_transactions (
        id uuid PRIMARY KEY,
        provider_id varchar(100) NOT NULL,
        external_transaction_id varchar(150) NOT NULL,
        idempotency_key varchar(255) NOT NULL,
        payload_hash char(64) NOT NULL,
        wallet_id uuid NOT NULL REFERENCES wallets(id) ON DELETE RESTRICT,
        player_id varchar(100) NOT NULL,
        round_id varchar(150) NOT NULL,
        game_id varchar(150) NOT NULL,
        kind varchar(20) NOT NULL,
        status varchar(30) NOT NULL,
        amount numeric(19,2) NOT NULL,
        currency varchar(3) NOT NULL,
        reference_external_transaction_id varchar(150) NULL,
        reference_transaction_id uuid NULL REFERENCES wager_transactions(id) ON DELETE RESTRICT,
        failure_code varchar(64) NULL,
        balance_after_snapshot numeric(19,2) NULL,
        attempts integer NOT NULL DEFAULT 0,
        next_attempt_at timestamptz NULL,
        expires_at timestamptz NULL,
        created_at timestamptz NOT NULL DEFAULT now(),
        processed_at timestamptz NULL,
        CONSTRAINT uq_wager_tx_idempotency_key UNIQUE (idempotency_key),
        CONSTRAINT uq_wager_tx_provider_external_id UNIQUE (provider_id, external_transaction_id),
        CONSTRAINT chk_wager_tx_payload_hash CHECK (payload_hash ~ '^[0-9a-f]{64}$'),
        CONSTRAINT chk_wager_tx_kind CHECK (kind IN ('OPENING', 'BET', 'WIN', 'LOSS', 'REFUND', 'ROLLBACK')),
        CONSTRAINT chk_wager_tx_status CHECK (status IN ('PENDING', 'PENDING_REFERENCE', 'PROCESSED', 'REJECTED', 'FAILED')),
        CONSTRAINT chk_wager_tx_amount_non_negative CHECK (amount >= 0),
        CONSTRAINT chk_wager_tx_currency_iso CHECK (currency ~ '^[A-Z]{3}$'),
        CONSTRAINT chk_wager_tx_failure_code CHECK (
          failure_code IS NULL OR failure_code IN (
            'INSUFFICIENT_FUNDS',
            'REVERSAL_WOULD_OVERDRAW',
            'REFERENCE_NOT_FOUND',
            'REFERENCE_MISMATCH',
            'REFERENCE_KIND_INVALID',
            'ALREADY_REVERSED',
            'AMOUNT_MISMATCH',
            'CURRENCY_MISMATCH',
            'WALLET_NOT_FOUND',
            'PLAYER_MISMATCH',
            'INFRASTRUCTURE_PERMANENT_ERROR'
          )
        ),
        CONSTRAINT chk_wager_tx_reference_required CHECK (
          kind NOT IN ('REFUND', 'ROLLBACK') OR reference_external_transaction_id IS NOT NULL
        ),
        CONSTRAINT chk_wager_tx_processed_reversal_has_ref_id CHECK (
          NOT (status = 'PROCESSED' AND kind IN ('REFUND', 'ROLLBACK')) OR reference_transaction_id IS NOT NULL
        ),
        CONSTRAINT chk_wager_tx_no_self_reference CHECK (
          reference_transaction_id IS NULL OR reference_transaction_id <> id
        ),
        CONSTRAINT chk_wager_tx_balance_snapshot_non_negative CHECK (
          balance_after_snapshot IS NULL OR balance_after_snapshot >= 0
        ),
        CONSTRAINT chk_wager_tx_attempts_non_negative CHECK (attempts >= 0),
        CONSTRAINT chk_wager_tx_terminal_processed_at CHECK (
          (status IN ('PROCESSED', 'REJECTED', 'FAILED') AND processed_at IS NOT NULL)
          OR
          (status IN ('PENDING', 'PENDING_REFERENCE') AND processed_at IS NULL)
        ),
        CONSTRAINT chk_wager_tx_rejected_requires_failure_code CHECK (
          status <> 'REJECTED' OR failure_code IS NOT NULL
        )
      );
    `);

    this.addSql(`
      CREATE UNIQUE INDEX uq_wager_tx_single_reversal_per_kind
      ON wager_transactions (reference_transaction_id, kind)
      WHERE status = 'PROCESSED' AND kind IN ('REFUND', 'ROLLBACK');
    `);

    this.addSql(`
      CREATE INDEX idx_wager_tx_pending_reference
      ON wager_transactions (status, next_attempt_at)
      WHERE status = 'PENDING_REFERENCE';
    `);

    this.addSql(`
      CREATE INDEX idx_wager_tx_wallet_created
      ON wager_transactions (wallet_id, created_at, id);
    `);

    this.addSql(`
      CREATE INDEX idx_wager_tx_provider_round
      ON wager_transactions (provider_id, round_id, kind);
    `);
  }

  public override async down(): Promise<void> {
    this.addSql('DROP INDEX IF EXISTS idx_wager_tx_provider_round;');
    this.addSql('DROP INDEX IF EXISTS idx_wager_tx_wallet_created;');
    this.addSql('DROP INDEX IF EXISTS idx_wager_tx_pending_reference;');
    this.addSql('DROP INDEX IF EXISTS uq_wager_tx_single_reversal_per_kind;');
    this.addSql('DROP TABLE IF EXISTS wager_transactions;');
  }
}
