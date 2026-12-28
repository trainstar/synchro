package integration

import (
	"context"
	"testing"
	"time"
)

// A pg_test runs inside a single transaction. Use a separate slot to inspect
// committed pgoutput and the real worker to exercise the cutover and replay.
func TestRealNativeFilteredCapture(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	harness, _ := provisionRealProofHarness(t, ctx)
	db := openIssue49Admin(t, ctx, harness)
	exec := func(sql string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	check := func(sql string) bool {
		t.Helper()
		var ok bool
		if err := db.QueryRowContext(ctx, sql).Scan(&ok); err != nil {
			t.Fatal(err)
		}
		return ok
	}
	exec(`CREATE TYPE public.review_state AS ENUM ('draft','ready');
        CREATE TABLE public.filtered_items(id uuid PRIMARY KEY, owner_id text, body text NOT NULL DEFAULT '',
            review public.review_state NOT NULL DEFAULT 'draft');
        ALTER TABLE public.filtered_items REPLICA IDENTITY FULL;
        ALTER TABLE public.filtered_items ENABLE ROW LEVEL SECURITY;
        CREATE POLICY filtered_access ON public.filtered_items TO synchro_owner USING (true) WITH CHECK (true);
        GRANT SELECT,INSERT,UPDATE,DELETE ON public.filtered_items TO synchro_owner;
        SELECT synchro.synchro_prepare_projection_view('public.filtered_items','filtered_items',ARRAY['owner_id']);
        CREATE FUNCTION public.filtered_owner(p_key uuid) RETURNS SETOF text
        LANGUAGE SQL STABLE SECURITY INVOKER SET search_path=pg_catalog,synchro
        BEGIN ATOMIC SELECT 'user:' || (owner_id #>> '{}') FROM synchro_projection.filtered_items
        WHERE record_id=p_key::text; END;
        REVOKE ALL ON FUNCTION public.filtered_owner(uuid) FROM PUBLIC;
        GRANT EXECUTE ON FUNCTION public.filtered_owner(uuid) TO synchro_owner,synchro_worker;
        INSERT INTO filtered_items SELECT gen_random_uuid(),'alice',repeat(md5(i::text),1024)
        FROM generate_series(1,512) i;
        INSERT INTO filtered_items VALUES
        ('00000000-0000-4000-8000-000000000001','alice','exit'),
        ('00000000-0000-4000-8000-000000000002','alice','move'),
        ('00000000-0000-4000-8000-000000000003','alice','later')`)
	const register = `SELECT synchro.synchro_register_table('public.filtered_items','public.filtered_owner','single_scope',
        p_exclude_columns=>ARRAY['review'], p_capture_filter=>jsonb_build_object('op','is_not_null','column',$1::text))`
	if _, err := db.ExecContext(ctx, register, "review"); err == nil {
		t.Fatal("registered a filter on a custom enum")
	}
	if _, err := db.ExecContext(ctx, register, "owner_id"); err != nil {
		t.Fatal(err)
	}
	var generation int64
	if err := db.QueryRowContext(ctx, `SELECT registry_generation FROM synchro.sync_registry
        WHERE table_name='filtered_items'`).Scan(&generation); err != nil {
		t.Fatal(err)
	}
	exec("SELECT pg_create_logical_replication_slot('outside_check','pgoutput')")
	exec(`INSERT INTO filtered_items(id) SELECT ('feed0000-0000-4000-8000-' || lpad(i::text,12,'0'))::uuid
        FROM generate_series(1,10000) i;
        UPDATE filtered_items SET body='hidden' WHERE owner_id IS NULL;
        DELETE FROM filtered_items WHERE owner_id IS NULL AND id < 'feed0000-0000-4000-8000-000000005001'`)
	if !check(`SELECT count(*)=0 FROM pg_logical_slot_get_binary_changes('outside_check',NULL,NULL,
        'proto_version','1','publication_names',current_setting('synchro.publication_name'),'messages','true')`) {
		t.Fatal("excluded writes emitted logical records")
	}
	exec("SELECT pg_drop_replication_slot('outside_check')")
	if !check(`WITH r AS (SELECT relation_id FROM synchro.sync_registry WHERE table_name='filtered_items')
        SELECT NOT EXISTS (SELECT FROM synchro.sync_write_fences JOIN r USING(relation_id))
        AND NOT EXISTS (SELECT FROM synchro.sync_row_versions JOIN r USING(relation_id))
        AND NOT EXISTS (SELECT FROM synchro.sync_captured_rows JOIN r USING(relation_id))
        AND NOT EXISTS (SELECT FROM synchro.sync_filter_exits JOIN r USING(relation_id))`) {
		t.Fatal("outside writes created capture state")
	}
	barrier, err := harness.Operator().NewProjectionBootstrapBarrier()
	if err != nil {
		t.Fatal(err)
	}
	defer barrier.Close()
	completed := make(chan error, 1)
	go func() {
		_, err := harness.Operator().RunProjectionBootstrap(ctx, generation)
		completed <- err
	}()
	wait := func(ready func() bool) {
		t.Helper()
		for deadline := time.Now().Add(45 * time.Second); time.Now().Before(deadline); {
			select {
			case err := <-completed:
				t.Fatalf("bootstrap ended before observation, error %v", err)
			default:
			}
			if ready() {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Fatal(harness.FailureDiagnostics())
	}
	wait(func() bool {
		_, present, err := harness.Operator().ObservePreparingReset(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return present
	})
	if err := barrier.AcquireBarrier(ctx); err != nil {
		t.Fatal(err)
	}
	exec(`UPDATE filtered_items SET owner_id=NULL WHERE body IN ('move','exit');
        UPDATE filtered_items SET owner_id='bob' WHERE body='move';
        INSERT INTO filtered_items VALUES(gen_random_uuid(),'carol','transient');
        UPDATE filtered_items SET owner_id=NULL WHERE body='transient'`)
	gate, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer gate.Rollback()
	if _, err = gate.ExecContext(ctx, "SELECT pg_advisory_xact_lock_shared($1::bigint)", issue49RemainingWALWorkerGateLockKey); err != nil {
		t.Fatal(err)
	}
	if err = barrier.ReleaseBarrier(); err != nil {
		t.Fatal(err)
	}
	wait(func() bool {
		return check(`SELECT EXISTS (SELECT 1 FROM synchro.sync_stream_resets
        WHERE lifecycle='catching_up' AND candidate_verified AND activation_barrier=candidate_materialized_end_lsn)`)
	})
	exec(`UPDATE filtered_items SET owner_id=NULL WHERE body='later';
        UPDATE filtered_items SET owner_id='bob' WHERE body='exit'`)
	if err = gate.Commit(); err != nil {
		t.Fatal(err)
	}
	if err = <-completed; err != nil {
		t.Fatal(err)
	}
	if err = harness.CrashRestartPostgres(ctx); err != nil {
		t.Fatal(err)
	}
	db = openIssue49Admin(t, ctx, harness)
	waitForIssue49CanonicalHealth(t, ctx, db, true)
	wait(func() bool {
		return check(`SELECT count(*)=7 AND bool_and(coverage<>'pending')
        FROM synchro.sync_write_fences WHERE physical_relation='filtered_items'`)
	})
	if !check(`WITH r AS (SELECT relation_id FROM synchro.sync_registry WHERE table_name='filtered_items')
        SELECT (SELECT count(*)=514 FROM synchro.sync_row_versions JOIN r USING(relation_id))
        AND (SELECT count(*)=514 FROM synchro.sync_captured_rows JOIN r USING(relation_id))
        AND (SELECT count(*)=514 AND count(*) FILTER(WHERE bucket_id='user:bob')=2
             FROM synchro.sync_bucket_edges JOIN r USING(relation_id))
        AND (SELECT count(*)=4 AND count(*) FILTER(WHERE is_current)=2
             FROM synchro.sync_filter_exits JOIN r USING(relation_id))`) {
		t.Fatal("recovered filtered versions, capture rows, edges or witnesses differ from source membership")
	}
	// The active worker must coalesce membership changes while accounting
	// for every underlying row event. The outside update has no marker.
	exec("SELECT pg_create_logical_replication_slot('enum_check','pgoutput')")
	exec(`INSERT INTO filtered_items VALUES ('00000000-0000-4000-8000-000000000004','alice','temporary');
        UPDATE filtered_items SET owner_id=NULL WHERE body IN ('temporary','move');
        UPDATE filtered_items SET body='hidden interval' WHERE body='move';
        UPDATE filtered_items SET owner_id='carol' WHERE body='hidden interval';
        UPDATE filtered_items SET review='ready',body='published' WHERE body='hidden interval'`)
	// FULL includes the excluded enum in the physical tuple. Confirm pgoutput
	// sent its Type message before checking the worker's projected fields.
	if !check(`SELECT EXISTS (SELECT FROM pg_logical_slot_get_binary_changes('enum_check',NULL,NULL,
        'proto_version','1','publication_names',current_setting('synchro.publication_name'))
        WHERE get_byte(data,0)=ascii('Y') AND substring(data FROM 2 FOR 4)=oidsend('public.review_state'::regtype))`) {
		t.Fatal("pgoutput omitted the enum type message")
	}
	exec("SELECT pg_drop_replication_slot('enum_check')")
	wait(func() bool {
		return check(`SELECT count(*)=12 AND bool_and(coverage<>'pending')
            FROM synchro.sync_write_fences WHERE physical_relation='filtered_items'`)
	})
	if !check(`SELECT NOT EXISTS (SELECT FROM synchro.sync_changelog
                WHERE record_id='00000000-0000-4000-8000-000000000004')
        AND NOT EXISTS (SELECT FROM synchro.sync_row_versions
                WHERE record_id='00000000-0000-4000-8000-000000000004')
        AND (SELECT count(*)=1 AND bool_and(bucket_id='user:carol') FROM synchro.sync_bucket_edges
                WHERE record_id='00000000-0000-4000-8000-000000000002')
        AND (SELECT count(*)=5 FROM synchro.sync_wal_events
                WHERE physical_relation='filtered_items' AND commit_lsn=(
                    SELECT max(commit_lsn) FROM synchro.sync_wal_events WHERE physical_relation='filtered_items'))`) {
		t.Fatal("active worker lost an event, emitted an orphan delete or kept the wrong owner")
	}
	if !check(`SELECT EXISTS (
        SELECT FROM synchro.sync_captured_rows c
        JOIN filtered_items s ON s.id::text=c.record_id
        WHERE c.record_id='00000000-0000-4000-8000-000000000002' AND s.review='ready'
          AND c.row_data=(SELECT jsonb_object_agg(f.field_id, to_jsonb(s)->f.physical_column::text)
              FROM synchro.sync_registry_fields f
              WHERE f.registry_generation=c.registry_generation AND f.relation_id=c.relation_id
                AND f.physical_column IN ('id','owner_id','body')))`) {
		t.Fatal("worker did not project exactly the synced fields after the enum update")
	}
	// Remove the witness in the same commit as the exit. The worker must
	// leave that fence pending until the exact evidence is restored.
	exec(`UPDATE filtered_items SET owner_id=NULL WHERE body='published';
        DELETE FROM synchro.sync_filter_exits
        WHERE record_id='00000000-0000-4000-8000-000000000002' AND is_current`)
	wait(func() bool {
		return check(`SELECT EXISTS (SELECT FROM synchro.sync_wal_poison
            WHERE lifecycle='active' AND failure_class='fence_correlation_failed')`)
	})
	if !check(`SELECT count(*)=1 AND bool_and(e.fence_id IS NULL)
        FROM synchro.sync_write_fences f LEFT JOIN synchro.sync_wal_events e USING(fence_id)
        WHERE f.coverage='pending' AND f.old_record_id='00000000-0000-4000-8000-000000000002'`) {
		t.Fatal("worker advanced past a missing exit witness")
	}
	exec(`INSERT INTO synchro.sync_filter_exits(fence_id,relation_id,record_id,is_current)
        SELECT fence_id,relation_id,old_record_id,true FROM synchro.sync_write_fences
        WHERE coverage='pending' AND operation='delete'
          AND old_record_id='00000000-0000-4000-8000-000000000002';
        SELECT synchro.synchro_retry_wal_poison()`)
	waitForIssue49CanonicalHealth(t, ctx, db, true)
	if !check(`SELECT NOT EXISTS (SELECT FROM synchro.sync_bucket_edges
            WHERE record_id='00000000-0000-4000-8000-000000000002')
        AND NOT EXISTS (SELECT FROM synchro.sync_write_fences
            WHERE coverage='pending' AND physical_relation='filtered_items')`) {
		t.Fatal("worker did not finish the repaired exit")
	}
}
