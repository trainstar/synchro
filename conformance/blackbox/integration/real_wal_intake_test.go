package integration

import (
	"bytes"
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/trainstar/synchro/conformance/blackbox"
)

const issue50TextValueBytes = 32 * 1024

const issue50InsertRowsStatement = `
	INSERT INTO cf_items (id, owner_id, value)
	SELECT ('00000000-0000-4000-8c50-' || lpad((source.index + 100)::text, 12, '0'))::uuid,
	       'diagnostic-user',
	       repeat(md5(source.index::text), 1024)
	FROM generate_series(0, $1::integer - 1) source(index)`

// TestRealIssue50ActiveWALIntakeBounds records the active-worker baseline for
// oversized source transactions. It proves that intake fails closed without
// materializing a partial transaction or advancing the valid prefix.
func TestRealIssue50ActiveWALIntakeBounds(t *testing.T) {
	for _, workload := range []struct {
		name string
		rows int
	}{
		{name: "64MiB", rows: 2048},
		{name: "128MiB", rows: 4096},
	} {
		t.Run(workload.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
			defer cancel()
			harness, token := provisionRealProofHarness(t, ctx)
			client := connectRealProtocolClient(t, ctx, harness, token, "issue50-active-intake")
			rebuildRealScope(t, ctx, harness, token, client, "user:diagnostic-user", "00000000-0000-4000-8c50-000000000001")
			rebuildRealScope(t, ctx, harness, token, client, "cf:global", "00000000-0000-4000-8c50-000000000002")
			table := requireRealTable(t, client, "cf_items")
			admin := openIssue49Admin(t, ctx, harness)

			prefixID := "00000000-0000-4000-8c50-000000000010"
			if err := harness.Source().ExecContext(
				ctx,
				"INSERT INTO cf_items (id, owner_id, value) VALUES ($1, 'diagnostic-user', 'issue50-valid-prefix')",
				prefixID,
			); err != nil {
				t.Fatalf("commit Issue 50 valid source prefix: %v", err)
			}
			waitForRealWALRecords(t, ctx, harness, "cf_items", prefixID)
			var prefix blackbox.WALPipelineObservation
			var prefixErr error
			prefixDeadline := time.Now().Add(30 * time.Second)
			for time.Now().Before(prefixDeadline) {
				prefix, prefixErr = harness.Operator().ObserveWALRecords(ctx, []string{prefixID})
				if prefixErr == nil && len(prefix.Records) == 1 && prefix.WorkerRunning &&
					!prefix.BlockingPoison && prefix.ContiguousAcknowledged && prefix.SlotMatchesAcknowledgement {
					break
				}
				time.Sleep(50 * time.Millisecond)
			}
			if prefixErr != nil || len(prefix.Records) != 1 || !prefix.WorkerRunning || prefix.BlockingPoison ||
				!prefix.ContiguousAcknowledged || !prefix.SlotMatchesAcknowledgement {
				t.Fatalf("establish Issue 50 acknowledged WAL prefix: observation=%#v err=%v", prefix, prefixErr)
			}
			pullUntilRealRecords(t, ctx, harness, token, client, []realRecordExpectation{{
				scopeID: "user:diagnostic-user", table: table, recordID: prefixID, value: "issue50-valid-prefix",
			}})
			acknowledgeRealClientCursors(t, ctx, harness, token, client)

			controller, err := blackbox.NewNativeController(blackbox.NativeControllerConfig{Harness: harness})
			if err != nil {
				t.Fatalf("create Issue 50 WAL controller: %v", err)
			}
			resumeWAL, err := controller.PauseWALMaterialization(ctx)
			if err != nil {
				t.Fatalf("pause Issue 50 WAL materialization: %v", err)
			}
			walPaused := true
			defer func() {
				if !walPaused {
					return
				}
				cleanupContext, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cleanupCancel()
				if err := resumeWAL(cleanupContext); err != nil {
					t.Errorf("resume Issue 50 WAL materialization during cleanup: %v", err)
				}
			}()

			sourceTransaction, err := harness.Source().BeginTx(ctx)
			if err != nil {
				t.Fatalf("begin Issue 50 oversized source transaction: %v", err)
			}
			sourceCommitted := false
			defer func() {
				if !sourceCommitted {
					_ = sourceTransaction.Rollback()
				}
			}()
			if _, err := sourceTransaction.ExecContext(ctx, issue50InsertRowsStatement, workload.rows); err != nil {
				t.Fatalf("stage Issue 50 oversized source transaction: %v", err)
			}
			if err := sourceTransaction.Commit(); err != nil {
				t.Fatalf("commit Issue 50 oversized source transaction: %v", err)
			}
			sourceCommitted = true

			witnessID := "00000000-0000-4000-8c50-000000009999"
			if err := harness.Source().ExecContext(
				ctx,
				"INSERT INTO cf_items (id, owner_id, value) VALUES ($1, 'diagnostic-user', 'issue50-later-witness')",
				witnessID,
			); err != nil {
				t.Fatalf("commit Issue 50 later source witness: %v", err)
			}

			workerPID, err := harness.Operator().CurrentWALWorkerPID(ctx)
			if err != nil {
				t.Fatalf("observe Issue 50 WAL worker: %v", err)
			}
			baselineRSS, stopSampling, err := startRealProcessRSSSampler(ctx, workerPID, 0)
			if err != nil {
				t.Fatalf("start Issue 50 WAL worker RSS sampling: %v", err)
			}
			samplingStopped := false
			defer func() {
				if samplingStopped {
					return
				}
				_, _ = stopSampling()
			}()

			if err := resumeWAL(ctx); err != nil {
				t.Fatalf("resume Issue 50 WAL materialization: %v", err)
			}
			walPaused = false
			poison := waitForIssue49Poison(t, ctx, harness, witnessID)
			peakRSS, sampleErr := stopSampling()
			samplingStopped = true
			if sampleErr != nil || peakRSS <= 0 {
				t.Fatalf("sample Issue 50 WAL worker RSS: peak=%d err=%v", peakRSS, sampleErr)
			}

			blockedAcknowledgement := observeIssue49BlockedAcknowledgement(t, ctx, admin, poison.CommitLSN)
			var transactions, events, capturedRows, changes int
			if err := admin.QueryRowContext(ctx, `
				SELECT (SELECT count(*) FROM synchro.sync_wal_transactions WHERE commit_lsn = $1::pg_lsn),
				       (SELECT count(*) FROM synchro.sync_wal_events WHERE commit_lsn = $1::pg_lsn),
				       (SELECT count(*) FROM synchro.sync_captured_rows WHERE source_commit_lsn = $1::pg_lsn),
				       (SELECT count(*) FROM synchro.sync_changelog WHERE commit_lsn = $1::pg_lsn)`, poison.CommitLSN).Scan(
				&transactions,
				&events,
				&capturedRows,
				&changes,
			); err != nil {
				t.Fatalf("observe Issue 50 oversized transaction materialization: %v", err)
			}
			readyStatus, readyBody := getIssue49Readiness(t, ctx, harness.AdapterURL())
			currentPID, err := harness.Operator().CurrentWALWorkerPID(ctx)
			if err != nil {
				t.Fatalf("observe Issue 50 blocked WAL worker: %v", err)
			}
			laterBlockedAcknowledgement := observeIssue49BlockedAcknowledgement(t, ctx, admin, poison.CommitLSN)
			payloadBytes := int64(workload.rows * issue50TextValueBytes)
			t.Logf("Issue 50 source_payload_bytes=%d worker_rss_baseline_bytes=%d worker_rss_peak_bytes=%d", payloadBytes, baselineRSS, peakRSS)
			// Detect retaining even one full raw transaction before the existing decoder limit.
			if workload.rows == 4096 && peakRSS-baselineRSS >= payloadBytes {
				t.Fatalf("Issue 50 intake retained source-sized memory: growth=%d payload=%d", peakRSS-baselineRSS, payloadBytes)
			}

			if poison.FailureClass != "decode_failed" || poison.CommitLSN == "" ||
				!poison.AcknowledgementBlocked || poison.LaterRecordMaterialized || !poison.LaterFencePending ||
				!poison.WorkerBlocked || !poison.ReadinessBlocked || !poison.PoisonCheckFailed {
				t.Fatalf("Issue 50 oversized transaction did not persist a blocking decode poison: %#v", poison)
			}
			if poison.FailureDetail != "WAL source transaction exceeds the decode limit of 67108864 bytes or 100000 payload records" {
				t.Fatalf("Issue 50 oversized transaction detail = %q", poison.FailureDetail)
			}
			if transactions != 0 || events != 0 || capturedRows != 0 || changes != 0 {
				t.Fatalf("Issue 50 oversized transaction partially materialized: transactions=%d events=%d captured_rows=%d changes=%d", transactions, events, capturedRows, changes)
			}
			if !blockedAcknowledgement.SlotMatchesProgress || !blockedAcknowledgement.ProgressAtOrBeforePoison ||
				!blockedAcknowledgement.SlotAtOrBeforePoison || blockedAcknowledgement.ProgressEndLSN == "" ||
				laterBlockedAcknowledgement != blockedAcknowledgement {
				t.Fatalf("Issue 50 acknowledgement moved beyond the blocked source transaction: acknowledgement=%#v later=%#v", blockedAcknowledgement, laterBlockedAcknowledgement)
			}
			if readyStatus != http.StatusServiceUnavailable || !bytes.Equal(readyBody, []byte(`{"ready":false}`)) {
				t.Fatalf("Issue 50 readiness did not block: status=%d body=%q", readyStatus, readyBody)
			}
			if currentPID != workerPID {
				t.Fatalf("Issue 50 WAL worker changed during oversized intake: before=%d after=%d", workerPID, currentPID)
			}
		})
	}
}

// A 32 MiB source crosses the memory threshold but fits the spill limit.
// Verify every image and the single transaction boundary before accepting it.
func TestRealWALSpillMaterializesCompleteTransaction(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	harness, _ := provisionRealProofHarness(t, ctx)
	admin := openIssue49Admin(t, ctx, harness)
	const rows = 1024
	if err := harness.Source().ExecContext(ctx, issue50InsertRowsStatement, rows); err != nil {
		t.Fatalf("commit spill source: %v", err)
	}
	waitForRealWALIdleCondition(t, time.Minute, "spilled transaction was not acknowledged intact", func() (bool, any) {
		var count, commits int
		err := admin.QueryRowContext(ctx, `
			SELECT count(*), count(DISTINCT captured.source_commit_lsn)
			FROM cf_items source
			JOIN synchro.sync_captured_rows captured ON captured.record_id = source.id::text
			JOIN synchro.sync_wal_transactions tx
			  ON tx.stream_generation = captured.source_stream_generation
			 AND tx.commit_lsn = captured.source_commit_lsn
			JOIN synchro.sync_wal_progress progress ON progress.stream_generation = tx.stream_generation
			JOIN synchro.sync_runtime_state runtime ON runtime.stream_generation = progress.stream_generation
			JOIN pg_catalog.pg_replication_slots slot ON slot.slot_name = runtime.active_slot_name
			JOIN synchro.sync_registry_fields field
			  ON field.registry_generation = captured.registry_generation
			 AND field.relation_id = captured.relation_id
			 AND field.physical_column = 'value'
			WHERE captured.row_data->>field.field_id::text = source.value
			  AND tx.event_count = $1 AND tx.end_lsn <= progress.acknowledged_end_lsn
			  AND slot.confirmed_flush_lsn = progress.acknowledged_end_lsn`, rows).Scan(&count, &commits)
		if err != nil {
			t.Fatalf("observe spill source: %v", err)
		}
		return count == rows && commits == 1, []int{count, commits}
	})
	requireRealWALIdleNoActivePoison(t, ctx, admin)
}

// TestRealIssue50ValidTransactionsCrossSoftBatchTarget proves that the soft
// intake target preserves valid source transactions that exceed it in aggregate.
func TestRealIssue50ValidTransactionsCrossSoftBatchTarget(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	harness, _ := provisionRealProofHarness(t, ctx)
	admin := openIssue49Admin(t, ctx, harness)
	controller, err := blackbox.NewNativeController(blackbox.NativeControllerConfig{Harness: harness})
	if err != nil {
		t.Fatalf("create Issue 50 valid-batch WAL controller: %v", err)
	}
	workerPID, err := harness.Operator().CurrentWALWorkerPID(ctx)
	if err != nil {
		t.Fatalf("observe Issue 50 valid-batch WAL worker: %v", err)
	}
	resumeWAL, err := controller.PauseWALMaterialization(ctx)
	if err != nil {
		t.Fatalf("pause Issue 50 valid-batch WAL materialization: %v", err)
	}
	walPaused := true
	defer func() {
		if !walPaused {
			return
		}
		cleanupContext, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanupCancel()
		if err := resumeWAL(cleanupContext); err != nil {
			t.Errorf("resume Issue 50 valid-batch WAL materialization during cleanup: %v", err)
		}
	}()

	witnessIDs := []string{
		"00000000-0000-4000-8c51-000000000001",
		"00000000-0000-4000-8c51-000000000002",
		"00000000-0000-4000-8c51-000000000003",
		"00000000-0000-4000-8c51-000000000004",
	}
	for index, witnessID := range witnessIDs {
		func() {
			sourceTransaction, err := admin.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("begin Issue 50 valid source transaction %d: %v", index+1, err)
			}
			committed := false
			defer func() {
				if !committed {
					_ = sourceTransaction.Rollback()
				}
			}()
			if _, err := sourceTransaction.ExecContext(
				ctx,
				"INSERT INTO cf_items (id, owner_id, value) VALUES ($1, 'diagnostic-user', $2)",
				witnessID,
				"issue50-valid-batch-witness",
			); err != nil {
				t.Fatalf("insert Issue 50 valid source witness %d: %v", index+1, err)
			}
			var messageLSN string
			if err := sourceTransaction.QueryRowContext(ctx, `
				SELECT pg_catalog.pg_logical_emit_message(
					true,
					'synchro_conformance_issue50_valid_batch',
					repeat(md5($1::integer::text), 262144)::bytea
				)::text`, index).Scan(&messageLSN); err != nil || messageLSN == "" {
				t.Fatalf("emit Issue 50 valid source message %d: %v", index+1, err)
			}
			if err := sourceTransaction.Commit(); err != nil {
				t.Fatalf("commit Issue 50 valid source transaction %d: %v", index+1, err)
			}
			committed = true
		}()
	}

	if err := resumeWAL(ctx); err != nil {
		t.Fatalf("resume Issue 50 valid-batch WAL materialization: %v", err)
	}
	walPaused = false
	waitForRealWALRecords(t, ctx, harness, "cf_items", witnessIDs...)

	var observation blackbox.WALPipelineObservation
	var observationErr error
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		observation, observationErr = harness.Operator().ObserveWALRecords(ctx, witnessIDs)
		if observationErr == nil && len(observation.Records) == len(witnessIDs) && observation.WorkerRunning &&
			!observation.BlockingPoison && observation.ContiguousAcknowledged && observation.SlotMatchesAcknowledgement &&
			realWALLSNAtOrAfter(observation.AcknowledgedEndLSN, observation.Records[len(observation.Records)-1].EndLSN) &&
			observation.ProcessedEndLSN == observation.AcknowledgedEndLSN {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	currentPID, err := harness.Operator().CurrentWALWorkerPID(ctx)
	if err != nil {
		t.Fatalf("observe Issue 50 completed valid-batch WAL worker: %v", err)
	}

	if observationErr != nil || len(observation.Records) != len(witnessIDs) || !observation.WorkerRunning ||
		observation.BlockingPoison || !observation.ContiguousAcknowledged || !observation.SlotMatchesAcknowledgement {
		t.Fatalf("Issue 50 valid source batch did not complete and acknowledge: observation=%#v err=%v", observation, observationErr)
	}
	seenCommitLSNs := make(map[string]struct{}, len(witnessIDs))
	for index, record := range observation.Records {
		if record.RecordID != witnessIDs[index] || record.CommitLSN == "" || record.EndLSN == "" {
			t.Fatalf("Issue 50 valid source transaction identity is incomplete: records=%#v", observation.Records)
		}
		if _, duplicate := seenCommitLSNs[record.CommitLSN]; duplicate {
			t.Fatalf("Issue 50 valid source transactions share a commit identity: records=%#v", observation.Records)
		}
		seenCommitLSNs[record.CommitLSN] = struct{}{}
	}
	last := observation.Records[len(observation.Records)-1]
	if !realWALLSNAtOrAfter(observation.AcknowledgedEndLSN, last.EndLSN) ||
		observation.ProcessedEndLSN != observation.AcknowledgedEndLSN {
		t.Fatalf("Issue 50 acknowledgement did not reach the last valid source transaction: observation=%#v", observation)
	}
	if currentPID != workerPID {
		t.Fatalf("Issue 50 WAL worker changed during valid-batch intake: before=%d after=%d", workerPID, currentPID)
	}
}
