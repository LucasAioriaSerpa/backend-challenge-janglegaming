-- Script de verificacao de constraints, indices parciais e triggers de imutabilidade.
-- Executa dentro de uma transacao e faz ROLLBACK ao final para nao deixar sujeira no banco.
-- Se alguma operacao ilegal NAO falhar, o bloco DO lanca excecao e aborta com erro.

BEGIN;

DO $$
DECLARE
  v_wallet_id uuid := '11111111-1111-4111-8111-111111111111';
  v_wallet_id_2 uuid := '11111111-1111-4111-8111-111111111112';
  v_tx_bet_id uuid := '22222222-2222-4222-8222-222222222221';
  v_tx_refund_1 uuid := '22222222-2222-4222-8222-222222222222';
  v_tx_refund_2 uuid := '22222222-2222-4222-8222-222222222223';
  v_tx_bad_id uuid := '22222222-2222-4222-8222-222222222224';
  v_ledger_id uuid := '33333333-3333-4333-8333-333333333331';
  v_inbox_id uuid := '44444444-4444-4444-8444-444444444441';
  v_outbox_id uuid := '55555555-5555-4555-8555-555555555551';
  v_hash char(64) := repeat('a', 64);
BEGIN
  -- Seed base valido
  INSERT INTO wallets (id, player_id, currency, balance, version)
  VALUES (v_wallet_id, 'player-verify-1', 'BRL', 100.00, 1);

  INSERT INTO wager_transactions (
    id, provider_id, external_transaction_id, idempotency_key, payload_hash,
    wallet_id, player_id, round_id, game_id, kind, status, amount, currency,
    balance_after_snapshot, processed_at
  ) VALUES (
    v_tx_bet_id, 'prov-1', 'ext-bet-1', 'prov-1:ext-bet-1', v_hash,
    v_wallet_id, 'player-verify-1', 'round-1', 'game-1', 'BET', 'PROCESSED', 50.00, 'BRL',
    50.00, now()
  );

  INSERT INTO wallet_ledger_entries (
    id, wallet_id, transaction_id, direction, amount, currency, balance_before, balance_after
  ) VALUES (
    v_ledger_id, v_wallet_id, v_tx_bet_id, 'DEBIT', 50.00, 'BRL', 100.00, 50.00
  );

  INSERT INTO inbox_messages (id, consumer_name, message_id, payload_hash)
  VALUES (v_inbox_id, 'wager-worker', 'msg-1', v_hash);

  -- 1) wallets: UNIQUE(player_id, currency)
  BEGIN
    INSERT INTO wallets (id, player_id, currency, balance, version)
    VALUES (v_wallet_id_2, 'player-verify-1', 'BRL', 10.00, 1);
    RAISE EXCEPTION 'FAIL: uq_wallets_player_currency allowed duplicate';
  EXCEPTION WHEN unique_violation THEN
    RAISE NOTICE 'PASS: uq_wallets_player_currency enforced';
  END;

  -- 2) wallets: CHECK(balance >= 0)
  BEGIN
    UPDATE wallets SET balance = -0.01 WHERE id = v_wallet_id;
    RAISE EXCEPTION 'FAIL: chk_wallets_balance_non_negative allowed negative balance';
  EXCEPTION WHEN check_violation THEN
    RAISE NOTICE 'PASS: chk_wallets_balance_non_negative enforced';
  END;

  -- 3) wallets: CHECK(version >= 1)
  BEGIN
    UPDATE wallets SET version = 0 WHERE id = v_wallet_id;
    RAISE EXCEPTION 'FAIL: chk_wallets_version_positive allowed version < 1';
  EXCEPTION WHEN check_violation THEN
    RAISE NOTICE 'PASS: chk_wallets_version_positive enforced';
  END;

  -- 4) wallets: CHECK(currency ~ '^[A-Z]{3}$')
  BEGIN
    INSERT INTO wallets (id, player_id, currency, balance, version)
    VALUES (v_wallet_id_2, 'player-verify-2', 'brl', 10.00, 1);
    RAISE EXCEPTION 'FAIL: chk_wallets_currency_iso allowed lowercase currency';
  EXCEPTION WHEN check_violation THEN
    RAISE NOTICE 'PASS: chk_wallets_currency_iso enforced';
  END;

  -- 5) wager_transactions: UNIQUE(idempotency_key)
  BEGIN
    INSERT INTO wager_transactions (
      id, provider_id, external_transaction_id, idempotency_key, payload_hash,
      wallet_id, player_id, round_id, game_id, kind, status, amount, currency,
      processed_at
    ) VALUES (
      v_tx_bad_id, 'prov-1', 'ext-bet-other', 'prov-1:ext-bet-1', v_hash,
      v_wallet_id, 'player-verify-1', 'round-1', 'game-1', 'BET', 'PROCESSED', 10.00, 'BRL',
      now()
    );
    RAISE EXCEPTION 'FAIL: uq_wager_tx_idempotency_key allowed duplicate';
  EXCEPTION WHEN unique_violation THEN
    RAISE NOTICE 'PASS: uq_wager_tx_idempotency_key enforced';
  END;

  -- 6) wager_transactions: UNIQUE(provider_id, external_transaction_id)
  BEGIN
    INSERT INTO wager_transactions (
      id, provider_id, external_transaction_id, idempotency_key, payload_hash,
      wallet_id, player_id, round_id, game_id, kind, status, amount, currency,
      processed_at
    ) VALUES (
      v_tx_bad_id, 'prov-1', 'ext-bet-1', 'other-idem-key', v_hash,
      v_wallet_id, 'player-verify-1', 'round-1', 'game-1', 'BET', 'PROCESSED', 10.00, 'BRL',
      now()
    );
    RAISE EXCEPTION 'FAIL: uq_wager_tx_provider_external_id allowed duplicate';
  EXCEPTION WHEN unique_violation THEN
    RAISE NOTICE 'PASS: uq_wager_tx_provider_external_id enforced';
  END;

  -- 7) wager_transactions: CHECK kind / status / failure_code
  BEGIN
    INSERT INTO wager_transactions (
      id, provider_id, external_transaction_id, idempotency_key, payload_hash,
      wallet_id, player_id, round_id, game_id, kind, status, amount, currency,
      processed_at
    ) VALUES (
      v_tx_bad_id, 'prov-1', 'ext-bad-kind', 'idem-bad-kind', v_hash,
      v_wallet_id, 'player-verify-1', 'round-1', 'game-1', 'BONUS', 'PROCESSED', 10.00, 'BRL',
      now()
    );
    RAISE EXCEPTION 'FAIL: chk_wager_tx_kind allowed invalid kind';
  EXCEPTION WHEN check_violation THEN
    RAISE NOTICE 'PASS: chk_wager_tx_kind enforced';
  END;

  BEGIN
    INSERT INTO wager_transactions (
      id, provider_id, external_transaction_id, idempotency_key, payload_hash,
      wallet_id, player_id, round_id, game_id, kind, status, amount, currency
    ) VALUES (
      v_tx_bad_id, 'prov-1', 'ext-bad-status', 'idem-bad-status', v_hash,
      v_wallet_id, 'player-verify-1', 'round-1', 'game-1', 'BET', 'UNKNOWN', 10.00, 'BRL'
    );
    RAISE EXCEPTION 'FAIL: chk_wager_tx_status allowed invalid status';
  EXCEPTION WHEN check_violation THEN
    RAISE NOTICE 'PASS: chk_wager_tx_status enforced';
  END;

  -- 8) wager_transactions: REFUND/ROLLBACK exige reference_external_transaction_id
  BEGIN
    INSERT INTO wager_transactions (
      id, provider_id, external_transaction_id, idempotency_key, payload_hash,
      wallet_id, player_id, round_id, game_id, kind, status, amount, currency
    ) VALUES (
      v_tx_bad_id, 'prov-1', 'ext-ref-missing', 'idem-ref-missing', v_hash,
      v_wallet_id, 'player-verify-1', 'round-1', 'game-1', 'REFUND', 'PENDING', 50.00, 'BRL'
    );
    RAISE EXCEPTION 'FAIL: chk_wager_tx_reference_required allowed REFUND without reference';
  EXCEPTION WHEN check_violation THEN
    RAISE NOTICE 'PASS: chk_wager_tx_reference_required enforced';
  END;

  -- 9) wager_transactions: REJECTED exige failure_code
  BEGIN
    INSERT INTO wager_transactions (
      id, provider_id, external_transaction_id, idempotency_key, payload_hash,
      wallet_id, player_id, round_id, game_id, kind, status, amount, currency,
      processed_at
    ) VALUES (
      v_tx_bad_id, 'prov-1', 'ext-rej-nofail', 'idem-rej-nofail', v_hash,
      v_wallet_id, 'player-verify-1', 'round-1', 'game-1', 'BET', 'REJECTED', 50.00, 'BRL',
      now()
    );
    RAISE EXCEPTION 'FAIL: chk_wager_tx_rejected_requires_failure_code allowed REJECTED without failure_code';
  EXCEPTION WHEN check_violation THEN
    RAISE NOTICE 'PASS: chk_wager_tx_rejected_requires_failure_code enforced';
  END;

  -- 10) wager_transactions: partial unique index uq_wager_tx_single_reversal_per_kind
  INSERT INTO wager_transactions (
    id, provider_id, external_transaction_id, idempotency_key, payload_hash,
    wallet_id, player_id, round_id, game_id, kind, status, amount, currency,
    reference_external_transaction_id, reference_transaction_id, processed_at
  ) VALUES (
    v_tx_refund_1, 'prov-1', 'ext-refund-1', 'idem-refund-1', v_hash,
    v_wallet_id, 'player-verify-1', 'round-1', 'game-1', 'REFUND', 'PROCESSED', 50.00, 'BRL',
    'ext-bet-1', v_tx_bet_id, now()
  );

  BEGIN
    INSERT INTO wager_transactions (
      id, provider_id, external_transaction_id, idempotency_key, payload_hash,
      wallet_id, player_id, round_id, game_id, kind, status, amount, currency,
      reference_external_transaction_id, reference_transaction_id, processed_at
    ) VALUES (
      v_tx_refund_2, 'prov-1', 'ext-refund-2', 'idem-refund-2', v_hash,
      v_wallet_id, 'player-verify-1', 'round-1', 'game-1', 'REFUND', 'PROCESSED', 50.00, 'BRL',
      'ext-bet-1', v_tx_bet_id, now()
    );
    RAISE EXCEPTION 'FAIL: uq_wager_tx_single_reversal_per_kind allowed duplicate PROCESSED REFUND';
  EXCEPTION WHEN unique_violation THEN
    RAISE NOTICE 'PASS: uq_wager_tx_single_reversal_per_kind enforced';
  END;

  -- 11) wallet_ledger_entries: UNIQUE(wallet_id, transaction_id)
  BEGIN
    INSERT INTO wallet_ledger_entries (
      id, wallet_id, transaction_id, direction, amount, currency, balance_before, balance_after
    ) VALUES (
      '33333333-3333-4333-8333-333333333332', v_wallet_id, v_tx_bet_id, 'DEBIT', 50.00, 'BRL', 50.00, 0.00
    );
    RAISE EXCEPTION 'FAIL: uq_wallet_ledger_wallet_tx allowed second ledger entry for same tx';
  EXCEPTION WHEN unique_violation THEN
    RAISE NOTICE 'PASS: uq_wallet_ledger_wallet_tx enforced';
  END;

  -- 12) wallet_ledger_entries: CHECK aritmetico (DEBIT/CREDIT)
  BEGIN
    INSERT INTO wallet_ledger_entries (
      id, wallet_id, transaction_id, direction, amount, currency, balance_before, balance_after
    ) VALUES (
      '33333333-3333-4333-8333-333333333333', v_wallet_id, v_tx_refund_1, 'CREDIT', 50.00, 'BRL', 50.00, 99.00
    );
    RAISE EXCEPTION 'FAIL: chk_wallet_ledger_arithmetic allowed unbalanced CREDIT';
  EXCEPTION WHEN check_violation THEN
    RAISE NOTICE 'PASS: chk_wallet_ledger_arithmetic enforced';
  END;

  -- 13) wallet_ledger_entries: CHECK amount > 0
  BEGIN
    INSERT INTO wallet_ledger_entries (
      id, wallet_id, transaction_id, direction, amount, currency, balance_before, balance_after
    ) VALUES (
      '33333333-3333-4333-8333-333333333334', v_wallet_id, v_tx_refund_1, 'CREDIT', 0.00, 'BRL', 50.00, 50.00
    );
    RAISE EXCEPTION 'FAIL: chk_wallet_ledger_amount_positive allowed zero amount';
  EXCEPTION WHEN check_violation THEN
    RAISE NOTICE 'PASS: chk_wallet_ledger_amount_positive enforced';
  END;

  -- 14) wallet_ledger_entries: trigger imutabilidade (UPDATE)
  BEGIN
    UPDATE wallet_ledger_entries SET amount = 10.00 WHERE id = v_ledger_id;
    RAISE EXCEPTION 'FAIL: trg_wallet_ledger_entries_immutable allowed UPDATE';
  EXCEPTION WHEN check_violation THEN
    RAISE NOTICE 'PASS: trg_wallet_ledger_entries_immutable blocked UPDATE';
  END;

  -- 15) wallet_ledger_entries: trigger imutabilidade (DELETE)
  BEGIN
    DELETE FROM wallet_ledger_entries WHERE id = v_ledger_id;
    RAISE EXCEPTION 'FAIL: trg_wallet_ledger_entries_immutable allowed DELETE';
  EXCEPTION WHEN check_violation THEN
    RAISE NOTICE 'PASS: trg_wallet_ledger_entries_immutable blocked DELETE';
  END;

  -- 16) inbox_messages: UNIQUE(consumer_name, message_id)
  BEGIN
    INSERT INTO inbox_messages (id, consumer_name, message_id, payload_hash)
    VALUES ('44444444-4444-4444-8444-444444444442', 'wager-worker', 'msg-1', v_hash);
    RAISE EXCEPTION 'FAIL: uq_inbox_consumer_message allowed duplicate message';
  EXCEPTION WHEN unique_violation THEN
    RAISE NOTICE 'PASS: uq_inbox_consumer_message enforced';
  END;

  -- 17) outbox_messages: CHECK(attempts >= 0)
  BEGIN
    INSERT INTO outbox_messages (id, aggregate_id, event_type, payload, occurred_at, attempts)
    VALUES (v_outbox_id, v_wallet_id, 'WalletBalanceChanged', '{}'::jsonb, now(), -1);
    RAISE EXCEPTION 'FAIL: chk_outbox_attempts_non_negative allowed negative attempts';
  EXCEPTION WHEN check_violation THEN
    RAISE NOTICE 'PASS: chk_outbox_attempts_non_negative enforced';
  END;

  RAISE NOTICE 'ALL CONSTRAINT VERIFICATIONS PASSED';
END;
$$;

ROLLBACK;
