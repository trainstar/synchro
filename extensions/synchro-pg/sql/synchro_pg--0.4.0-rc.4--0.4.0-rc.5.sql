-- Update synchro_pg from 0.4.0-rc.4 to 0.4.0-rc.5.
\echo Use "ALTER EXTENSION synchro_pg UPDATE TO '0.4.0-rc.5'" to load this file. \quit

SELECT pg_catalog.pg_advisory_xact_lock(2002873458);

DO $registry_check$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_constraint
        WHERE conrelid = 'synchro.sync_registry'::regclass
          AND conname = 'sync_registry_replica_identity_check'
          AND convalidated
          AND pg_catalog.pg_get_expr(conbin, conrelid) = '(replica_identity = ''d''::"char")'
    ) THEN
        RAISE EXCEPTION 'unexpected registry replica identity constraint';
    END IF;
END
$registry_check$;

ALTER TABLE synchro.sync_registry
    ADD COLUMN capture_filter JSONB,
    DROP CONSTRAINT sync_registry_replica_identity_check,
    ADD CONSTRAINT sync_registry_replica_identity_check CHECK (
        (capture_filter IS NULL AND replica_identity = 'd')
        OR (capture_filter IS NOT NULL AND registration_kind = 'synced'
            AND jsonb_typeof(capture_filter) = 'object' AND replica_identity IN ('d', 'f'))
    );

CREATE TABLE synchro.sync_filter_exits (
    fence_id UUID PRIMARY KEY REFERENCES synchro.sync_write_fences(fence_id),
    relation_id UUID NOT NULL,
    record_id TEXT NOT NULL,
    is_current BOOLEAN NOT NULL
);
CREATE UNIQUE INDEX idx_sync_filter_exits_current
    ON synchro.sync_filter_exits (relation_id, record_id) WHERE is_current;
ALTER TABLE synchro.sync_filter_exits OWNER TO synchro_owner;
REVOKE ALL ON synchro.sync_filter_exits FROM PUBLIC;
GRANT SELECT ON synchro.sync_filter_exits TO synchro_worker;
GRANT DELETE ON synchro.sync_stream_reset_row_versions TO synchro_worker;

DROP INDEX synchro.idx_sync_changelog_record;

CREATE INDEX IF NOT EXISTS idx_sync_write_fences_mutation_id
    ON synchro.sync_write_fences (mutation_id)
    WHERE mutation_id IS NOT NULL;

ALTER TABLE synchro.sync_clients
    ADD COLUMN connect_attempt_id UUID,
    ADD COLUMN connect_attempt_fingerprint BYTEA,
    ADD CONSTRAINT sync_clients_connect_attempt_check
    CHECK (
        (
            connect_attempt_id IS NULL
            AND connect_attempt_fingerprint IS NULL
        )
        OR (
            connect_attempt_id IS NOT NULL
            AND connect_attempt_fingerprint IS NOT NULL
            AND pg_catalog.octet_length(connect_attempt_fingerprint) = 32
        )
    );

ALTER TABLE synchro.sync_bucket_edges
    ADD COLUMN row_identity BYTEA
    CHECK (row_identity IS NULL OR pg_catalog.octet_length(row_identity) > 0);

UPDATE synchro.sync_bucket_edges AS edge
SET row_identity =
    pg_catalog.convert_to('synchro:v3:row-identity:v1', 'UTF8')
    || pg_catalog.decode('00', 'hex')
    || pg_catalog.int8send(pg_catalog.octet_length(pg_catalog.convert_to(reg.table_id::text, 'UTF8'))::bigint)
    || pg_catalog.convert_to(reg.table_id::text, 'UTF8')
    || pg_catalog.int8send(pg_catalog.octet_length(pg_catalog.convert_to(reg.primary_key_field_id::text, 'UTF8'))::bigint)
    || pg_catalog.convert_to(reg.primary_key_field_id::text, 'UTF8')
    || CASE pk_field.portable_type
        WHEN 'string' THEN
            pg_catalog.decode('0101', 'hex')
            || pg_catalog.int8send(pg_catalog.octet_length(pg_catalog.convert_to(edge.record_id, 'UTF8'))::bigint)
            || pg_catalog.convert_to(edge.record_id, 'UTF8')
        WHEN 'int' THEN
            pg_catalog.decode('0201', 'hex')
            || pg_catalog.int4send(edge.record_id::integer)
        WHEN 'int64' THEN
            pg_catalog.decode('0301', 'hex')
            || pg_catalog.int8send(edge.record_id::bigint)
        ELSE NULL
    END
FROM synchro.sync_registry_generations gen
JOIN synchro.sync_registry reg
  ON reg.registry_generation = gen.generation
 AND reg.registration_kind = 'synced'
JOIN synchro.sync_registry_fields pk_field
  ON pk_field.registry_generation = reg.registry_generation
 AND pk_field.relation_id = reg.relation_id
 AND pk_field.field_id = reg.primary_key_field_id
WHERE gen.state = 'active'
  AND edge.relation_id = reg.relation_id
  AND edge.row_identity IS NULL;

CREATE INDEX IF NOT EXISTS idx_sync_bucket_edges_scope_identity
    ON synchro.sync_bucket_edges (bucket_id, row_identity)
    WHERE row_identity IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_sync_bucket_edges_missing_identity
    ON synchro.sync_bucket_edges (bucket_id)
    WHERE row_identity IS NULL;

DO $single_scope_check$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM synchro.sync_bucket_edges edge
        JOIN synchro.sync_registry_generations gen
          ON gen.state = 'active'
        JOIN synchro.sync_registry reg
          ON reg.registry_generation = gen.generation
         AND reg.relation_id = edge.relation_id
         AND reg.registration_kind = 'synced'
         AND reg.composition = 'single_scope'
        GROUP BY edge.relation_id, edge.record_id
        HAVING count(DISTINCT edge.bucket_id) > 1
    ) THEN
        RAISE EXCEPTION 'cannot upgrade synchro_pg: single_scope relation has persisted multi-scope edges';
    END IF;
END
$single_scope_check$;

CREATE INDEX IF NOT EXISTS idx_sync_rebuild_scope_boundary
    ON synchro.sync_rebuild_sessions (scope_id, stream_generation, boundary_commit_lsn, expires_at);

CREATE TABLE IF NOT EXISTS synchro.sync_slot_operations (
    operation_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    slot_name NAME NOT NULL,
    operation_kind TEXT NOT NULL CHECK (operation_kind IN (
        'create_active', 'advance_active', 'advance_candidate'
    )),
    stream_generation TEXT NOT NULL,
    expected_previous_lsn PG_LSN,
    target_lsn PG_LSN,
    state TEXT NOT NULL CHECK (state IN (
        'pending', 'completed', 'reconciled', 'failed'
    )),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at TIMESTAMPTZ
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_sync_slot_operations_pending
    ON synchro.sync_slot_operations (slot_name, operation_kind, stream_generation)
    WHERE state = 'pending';
CREATE INDEX IF NOT EXISTS idx_sync_slot_operations_terminal
    ON synchro.sync_slot_operations (completed_at)
    WHERE state IN ('completed', 'reconciled', 'failed');
ALTER TABLE synchro.sync_slot_operations OWNER TO synchro_owner;
REVOKE ALL ON TABLE synchro.sync_slot_operations FROM PUBLIC;
GRANT SELECT, INSERT, UPDATE ON synchro.sync_slot_operations TO synchro_worker;

CREATE OR REPLACE FUNCTION synchro.synchro_replay_registry_activation_requests()
RETURNS trigger
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, synchro, pg_temp
AS $$
DECLARE
    request RECORD;
    v_payload BYTEA;
BEGIN
    IF OLD.active_slot_name IS NULL AND NEW.active_slot_name IS NOT NULL THEN
        FOR request IN
            SELECT activation.registry_generation
            FROM sync_registry_activation_requests activation
            JOIN sync_registry_generations generation
              ON generation.generation = activation.registry_generation
             AND generation.state = 'pending'
             AND generation.validated
            ORDER BY activation.registry_generation
            FOR UPDATE OF activation
        LOOP
            v_payload := convert_to(
                format(
                    '{"generation":%s,"action":"activate"}',
                    request.registry_generation
                ),
                'UTF8'
            );
            IF octet_length(v_payload) > 4096 THEN
                RAISE EXCEPTION 'Synchro capture control exceeds limit'
                    USING ERRCODE = '22001';
            END IF;
            PERFORM pg_logical_emit_message(
                true,
                'synchro_registry',
                v_payload
            );
            UPDATE sync_registry_activation_requests
            SET emitted_at = now()
            WHERE registry_generation = request.registry_generation;
        END LOOP;
    END IF;
    RETURN NEW;
END;
$$;
ALTER FUNCTION synchro.synchro_replay_registry_activation_requests() OWNER TO synchro_owner;

CREATE OR REPLACE FUNCTION synchro.sync_invalidate_scope_digest()
RETURNS TRIGGER
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, synchro, pg_temp
AS $$
BEGIN
    IF TG_OP = 'UPDATE' THEN
        INSERT INTO synchro.sync_scope_digest_cache AS cache (scope_id, edge_change_xid)
        SELECT bucket_id, pg_current_xact_id()
        FROM (
            SELECT bucket_id FROM old_edges
            UNION
            SELECT bucket_id FROM new_edges
        ) AS affected
        ORDER BY bucket_id
        ON CONFLICT (scope_id) DO UPDATE
        SET edge_change_xid = EXCLUDED.edge_change_xid,
            schema_hash = NULL,
            digest = NULL
        WHERE cache.edge_change_xid <> EXCLUDED.edge_change_xid
           OR cache.digest IS NOT NULL;
    ELSE
        INSERT INTO synchro.sync_scope_digest_cache AS cache (scope_id, edge_change_xid)
        SELECT bucket_id, pg_current_xact_id()
        FROM (SELECT DISTINCT bucket_id FROM changed_edges) AS affected
        ORDER BY bucket_id
        ON CONFLICT (scope_id) DO UPDATE
        SET edge_change_xid = EXCLUDED.edge_change_xid,
            schema_hash = NULL,
            digest = NULL
        WHERE cache.edge_change_xid <> EXCLUDED.edge_change_xid
           OR cache.digest IS NOT NULL;
    END IF;
    RETURN NULL;
END;
$$;

DROP TRIGGER IF EXISTS sync_invalidate_scope_digest ON synchro.sync_bucket_edges;
CREATE TRIGGER sync_invalidate_scope_digest_insert
AFTER INSERT ON synchro.sync_bucket_edges
REFERENCING NEW TABLE AS changed_edges
FOR EACH STATEMENT EXECUTE FUNCTION synchro.sync_invalidate_scope_digest();

CREATE TRIGGER sync_invalidate_scope_digest_update
AFTER UPDATE ON synchro.sync_bucket_edges
REFERENCING OLD TABLE AS old_edges NEW TABLE AS new_edges
FOR EACH STATEMENT EXECUTE FUNCTION synchro.sync_invalidate_scope_digest();

CREATE TRIGGER sync_invalidate_scope_digest_delete
AFTER DELETE ON synchro.sync_bucket_edges
REFERENCING OLD TABLE AS changed_edges
FOR EACH STATEMENT EXECUTE FUNCTION synchro.sync_invalidate_scope_digest();

CREATE OR REPLACE FUNCTION synchro.sync_fence_identity_valid_v1(
    registration_kind TEXT, table_id UUID, operation TEXT,
    old_record_id TEXT, new_record_id TEXT, old_capture_key JSONB, new_capture_key JSONB
) RETURNS BOOLEAN
LANGUAGE plpgsql IMMUTABLE SECURITY INVOKER CALLED ON NULL INPUT
SET search_path = ''
AS $fence$
BEGIN
    RETURN (
        (registration_kind = 'synced'
         AND table_id IS NOT NULL
         AND old_capture_key IS NULL
         AND new_capture_key IS NULL
         AND (operation = 'insert') = (old_record_id IS NULL)
         AND (operation = 'delete') = (new_record_id IS NULL))
        OR
        (registration_kind = 'capture_dependency'
         AND table_id IS NULL
         AND old_record_id IS NULL
         AND new_record_id IS NULL
         AND (operation = 'insert') = (old_capture_key IS NULL)
         AND (operation = 'delete') = (new_capture_key IS NULL)
         AND (old_capture_key IS NULL OR pg_catalog.jsonb_typeof(old_capture_key) = 'object')
         AND (new_capture_key IS NULL OR pg_catalog.jsonb_typeof(new_capture_key) = 'object'))
    );
END
$fence$;

CREATE OR REPLACE FUNCTION synchro.sync_fence_coverage_valid_v1(
    coverage TEXT, stream_generation TEXT, commit_lsn PG_LSN, event_ordinal BIGINT,
    reset_id UUID, reset_slot_name NAME, reset_consistent_point PG_LSN, materialized_at TIMESTAMPTZ
) RETURNS BOOLEAN
LANGUAGE plpgsql IMMUTABLE SECURITY INVOKER CALLED ON NULL INPUT
SET search_path = ''
AS $fence$
BEGIN
    RETURN (
        (coverage = 'pending'
         AND stream_generation IS NULL
         AND commit_lsn IS NULL
         AND event_ordinal IS NULL
         AND materialized_at IS NULL
         AND reset_id IS NULL
         AND reset_slot_name IS NULL
         AND reset_consistent_point IS NULL)
        OR (coverage = 'materialized'
            AND stream_generation IS NOT NULL
            AND commit_lsn IS NOT NULL
            AND event_ordinal IS NOT NULL AND event_ordinal >= 0
            AND materialized_at IS NOT NULL
            AND reset_id IS NULL
            AND reset_slot_name IS NULL
            AND reset_consistent_point IS NULL)
        OR (coverage = 'reset_baseline'
            AND stream_generation IS NOT NULL
            AND commit_lsn IS NULL
            AND event_ordinal IS NULL
            AND materialized_at IS NOT NULL
            AND reset_id IS NOT NULL
            AND reset_slot_name IS NOT NULL
            AND reset_consistent_point IS NOT NULL)
        OR (coverage = 'projection_bootstrap'
            AND stream_generation IS NOT NULL
            AND commit_lsn IS NOT NULL
            AND event_ordinal IS NOT NULL AND event_ordinal >= 0
            AND materialized_at IS NOT NULL
            AND reset_id IS NOT NULL
            AND reset_slot_name IS NOT NULL
            AND reset_consistent_point IS NOT NULL)
        OR (coverage = 'projection_bootstrap_baseline'
            AND stream_generation IS NOT NULL
            AND commit_lsn IS NULL
            AND event_ordinal IS NULL
            AND materialized_at IS NOT NULL
            AND reset_id IS NOT NULL
            AND reset_slot_name IS NOT NULL
            AND reset_consistent_point IS NOT NULL)
    );
END
$fence$;

ALTER FUNCTION synchro.sync_fence_identity_valid_v1(TEXT, UUID, TEXT, TEXT, TEXT, JSONB, JSONB) OWNER TO synchro_owner;
REVOKE ALL ON FUNCTION synchro.sync_fence_identity_valid_v1(TEXT, UUID, TEXT, TEXT, TEXT, JSONB, JSONB) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION synchro.sync_fence_identity_valid_v1(TEXT, UUID, TEXT, TEXT, TEXT, JSONB, JSONB) TO synchro_worker;
ALTER FUNCTION synchro.sync_fence_coverage_valid_v1(TEXT, TEXT, PG_LSN, BIGINT, UUID, NAME, PG_LSN, TIMESTAMPTZ) OWNER TO synchro_owner;
REVOKE ALL ON FUNCTION synchro.sync_fence_coverage_valid_v1(TEXT, TEXT, PG_LSN, BIGINT, UUID, NAME, PG_LSN, TIMESTAMPTZ) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION synchro.sync_fence_coverage_valid_v1(TEXT, TEXT, PG_LSN, BIGINT, UUID, NAME, PG_LSN, TIMESTAMPTZ) TO synchro_worker;

ALTER TABLE synchro.sync_write_fences
    DROP CONSTRAINT IF EXISTS sync_write_fences_identity_valid,
    DROP CONSTRAINT IF EXISTS sync_write_fences_coverage_valid,
    ADD CONSTRAINT sync_write_fences_identity_valid CHECK (
        synchro.sync_fence_identity_valid_v1(
            registration_kind, table_id, operation, old_record_id,
            new_record_id, old_capture_key, new_capture_key
        )
    ),
    ADD CONSTRAINT sync_write_fences_coverage_valid CHECK (
        synchro.sync_fence_coverage_valid_v1(
            coverage, stream_generation, commit_lsn, event_ordinal,
            reset_id, reset_slot_name, reset_consistent_point, materialized_at
        )
    );

ALTER TABLE synchro.sync_write_fences
    DROP CONSTRAINT IF EXISTS sync_write_fences_check,
    DROP CONSTRAINT IF EXISTS sync_write_fences_check1;

CREATE OR REPLACE VIEW synchro.sync_current_projections
WITH (security_barrier = true) AS
WITH reset_context AS (
    SELECT CASE
               WHEN reset_setting ~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
                   THEN reset_setting::uuid
               ELSE NULL
           END AS reset_id,
           CASE
               WHEN registry_setting ~ '^[1-9][0-9]*$'
                   THEN registry_setting::bigint
               ELSE NULL
           END AS registry_generation
    FROM (
        SELECT current_setting('synchro.stream_reset_staging_id', true) AS reset_setting,
               current_setting('synchro.stream_reset_staging_registry_generation', true)
                   AS registry_setting
    ) value
)
SELECT registry.registry_generation,
       registry.relation_id,
       registry.registration_kind,
       registry.table_id,
       registry.table_name,
       registry.physical_schema,
       registry.physical_relation,
       captured.record_id,
       captured.capture_key,
       captured.row_data,
       captured.deleted,
       registry.physical_relation_oid
FROM (SELECT * FROM synchro.sync_wal_progress WHERE singleton LIMIT 1) AS progress
CROSS JOIN reset_context context
JOIN synchro.sync_registry registry
  ON registry.registry_generation = COALESCE(context.registry_generation, progress.registry_generation)
CROSS JOIN LATERAL (
    SELECT captured.record_id,
           NULL::jsonb AS capture_key,
           captured.row_data,
           captured.deleted
    FROM synchro.sync_captured_rows captured
    WHERE captured.relation_id = registry.relation_id
      AND context.reset_id IS NULL
    UNION ALL
    SELECT captured.record_id,
           NULL::jsonb AS capture_key,
           captured.row_data,
           captured.deleted
    FROM synchro.sync_stream_reset_captured_rows captured
    WHERE captured.relation_id = registry.relation_id
      AND captured.reset_id = context.reset_id
    UNION ALL
    SELECT NULL::text AS record_id,
           captured.capture_key,
           captured.row_data,
           captured.deleted
    FROM synchro.sync_capture_dependency_rows captured
    WHERE captured.relation_id = registry.relation_id
      AND context.reset_id IS NULL
    UNION ALL
    SELECT NULL::text AS record_id,
           captured.capture_key,
           captured.row_data,
           captured.deleted
    FROM synchro.sync_stream_reset_capture_dependency_rows captured
    WHERE captured.relation_id = registry.relation_id
      AND captured.reset_id = context.reset_id
) captured;

CREATE FUNCTION synchro.synchro_capture_fence_fields(record, text, text)
RETURNS text[]
LANGUAGE c STRICT STABLE
SECURITY DEFINER
SET search_path = pg_catalog, synchro, pg_temp
AS 'MODULE_PATHNAME', 'synchro_capture_fence_fields_wrapper';
ALTER FUNCTION synchro.synchro_capture_fence_fields(record, text, text) OWNER TO synchro_owner;
REVOKE EXECUTE ON FUNCTION synchro.synchro_capture_fence_fields(record, text, text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION synchro.synchro_capture_fence_record()
RETURNS trigger
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, synchro, pg_temp
AS $$
DECLARE
    v_fence_id UUID := gen_random_uuid();
    v_row_version UUID := gen_random_uuid();
    v_xid XID8 := pg_current_xact_id();
    v_ordinal BIGINT;
    v_relation_id UUID;
    v_operation TEXT := lower(TG_OP);
    v_registration_kind TEXT;
    v_table_id UUID;
    v_key_columns JSONB;
    v_key_column TEXT;
    v_fields TEXT[];
    v_image JSONB;
    v_old_record_id TEXT;
    v_new_record_id TEXT;
    v_old_capture_key JSONB;
    v_new_capture_key JSONB;
    v_mutation_id TEXT;
    v_user_id TEXT;
    v_client_id TEXT;
    v_deleted BOOLEAN;
    v_version_rows INTEGER;
    v_message JSONB;
    v_payload BYTEA;
BEGIN
    IF TG_NARGS <> 5 THEN
        RAISE EXCEPTION 'capture fence trigger arguments are invalid'
            USING ERRCODE = '22023';
    END IF;
    v_registration_kind := TG_ARGV[1];
    IF v_registration_kind NOT IN ('synced', 'capture_dependency') THEN
        RAISE EXCEPTION 'capture fence registration kind is invalid'
            USING ERRCODE = '22023';
    END IF;
    v_key_columns := TG_ARGV[3]::jsonb;
    v_key_column := v_key_columns ->> 0;
    IF jsonb_typeof(v_key_columns) IS DISTINCT FROM 'array'
       OR jsonb_array_length(v_key_columns) <> 1
       OR jsonb_typeof(v_key_columns -> 0) IS DISTINCT FROM 'string'
       OR v_key_column = '' THEN
        RAISE EXCEPTION 'capture fence key metadata is invalid'
            USING ERRCODE = '22023';
    END IF;
    IF v_registration_kind = 'synced' THEN
        IF TG_ARGV[2] = '' THEN
            RAISE EXCEPTION 'synced capture fence table identity is missing'
                USING ERRCODE = '22023';
        END IF;
        v_table_id := TG_ARGV[2]::uuid;
    ELSIF TG_ARGV[2] <> '' THEN
        RAISE EXCEPTION 'capture dependency fence must not include table identity'
            USING ERRCODE = '22023';
    END IF;
    PERFORM pg_advisory_xact_lock_shared(1936876389::bigint);
    PERFORM pg_advisory_xact_lock_shared(
        pg_catalog.hashtextextended('synchro:relation:' || TG_ARGV[0], 0)
    );
    v_deleted := TG_OP = 'DELETE';
    IF TG_OP <> 'INSERT' THEN
        v_fields := synchro.synchro_capture_fence_fields(OLD, v_key_column, '');
        IF v_fields IS NULL THEN
            v_image := to_jsonb(OLD);
            IF v_registration_kind = 'synced' THEN
                v_old_record_id := v_image ->> v_key_column;
            ELSE
                v_old_capture_key := jsonb_build_object(v_key_column, v_image -> v_key_column);
            END IF;
        ELSIF v_registration_kind = 'synced' THEN
            v_old_record_id := v_fields[1];
        ELSE
            v_old_capture_key := jsonb_build_object(v_key_column,
                CASE WHEN v_fields[3]::boolean THEN to_jsonb(v_fields[1]::bigint)
                     ELSE to_jsonb(v_fields[1]) END);
        END IF;
    END IF;
    IF TG_OP <> 'DELETE' THEN
        v_fields := synchro.synchro_capture_fence_fields(NEW, v_key_column, TG_ARGV[4]);
        IF v_fields IS NULL THEN
            v_image := to_jsonb(NEW);
            IF v_registration_kind = 'synced' THEN
                v_new_record_id := v_image ->> v_key_column;
                IF TG_ARGV[4] <> '' THEN
                    v_deleted := COALESCE((v_image -> TG_ARGV[4]) <> 'null'::jsonb, false);
                END IF;
            ELSE
                v_new_capture_key := jsonb_build_object(v_key_column, v_image -> v_key_column);
            END IF;
        ELSIF v_registration_kind = 'synced' THEN
            v_new_record_id := v_fields[1];
            v_deleted := v_fields[2]::boolean;
        ELSE
            v_new_capture_key := jsonb_build_object(v_key_column,
                CASE WHEN v_fields[3]::boolean THEN to_jsonb(v_fields[1]::bigint)
                     ELSE to_jsonb(v_fields[1]) END);
        END IF;
    END IF;

    v_ordinal := set_config('synchro.dml_ordinal', (COALESCE(
        NULLIF(current_setting('synchro.dml_ordinal', true), '')::bigint,
        0
    ) + 1)::text, true)::bigint;

    IF v_registration_kind = 'synced' THEN
        v_mutation_id := NULLIF(current_setting('synchro.mutation_id', true), '');
        v_user_id := NULLIF(current_setting('synchro.user_id', true), '');
        v_client_id := NULLIF(current_setting('synchro.client_id', true), '');
    END IF;

    v_relation_id := TG_ARGV[0]::uuid;
    INSERT INTO sync_write_fences (
        fence_id,
        transaction_xid,
        dml_ordinal,
        relation_id,
        registration_kind,
        table_id,
        physical_schema,
        physical_relation,
        physical_relation_oid,
        operation,
        old_record_id,
        new_record_id,
        old_capture_key,
        new_capture_key,
        row_version,
        mutation_id,
        user_id,
        client_id
    ) VALUES (
        v_fence_id,
        v_xid,
        v_ordinal,
        v_relation_id,
        v_registration_kind,
        v_table_id,
        TG_TABLE_SCHEMA,
        TG_TABLE_NAME,
        TG_RELID,
        v_operation,
        v_old_record_id,
        v_new_record_id,
        v_old_capture_key,
        v_new_capture_key,
        v_row_version,
        v_mutation_id,
        v_user_id,
        v_client_id
    );

    IF v_registration_kind = 'synced' THEN
        INSERT INTO sync_row_versions (
            relation_id,
            record_id,
            row_version,
            fence_id,
            reset_id,
            deleted,
            updated_at
        ) VALUES (
            v_relation_id,
            COALESCE(v_new_record_id, v_old_record_id),
            v_row_version,
            v_fence_id,
            NULL,
            v_deleted,
            now()
        )
        ON CONFLICT (relation_id, record_id) DO UPDATE SET
            row_version = EXCLUDED.row_version,
            fence_id = EXCLUDED.fence_id,
            reset_id = NULL,
            deleted = EXCLUDED.deleted,
            updated_at = now()
        WHERE NOT (sync_row_versions.deleted AND NOT EXCLUDED.deleted);

        GET DIAGNOSTICS v_version_rows = ROW_COUNT;
        IF v_version_rows <> 1 THEN
            RAISE EXCEPTION 'registered row identity is deleted'
                USING ERRCODE = '23514';
        END IF;
    END IF;

    IF v_registration_kind = 'synced' THEN
        v_message := jsonb_build_object(
            'fence_id', v_fence_id,
            'dml_ordinal', v_ordinal,
            'registration_kind', v_registration_kind,
            'relation_id', v_relation_id,
            'physical_schema', TG_TABLE_SCHEMA,
            'physical_relation', TG_TABLE_NAME,
            'physical_relation_oid', TG_RELID::bigint,
            'operation', v_operation,
            'row_version', v_row_version,
            'table_id', v_table_id,
            'old_record_id', v_old_record_id,
            'new_record_id', v_new_record_id
        );
    ELSE
        v_message := jsonb_build_object(
            'fence_id', v_fence_id,
            'dml_ordinal', v_ordinal,
            'registration_kind', v_registration_kind,
            'relation_id', v_relation_id,
            'physical_schema', TG_TABLE_SCHEMA,
            'physical_relation', TG_TABLE_NAME,
            'physical_relation_oid', TG_RELID::bigint,
            'operation', v_operation,
            'row_version', v_row_version,
            'old_capture_key', v_old_capture_key,
            'new_capture_key', v_new_capture_key
        );
    END IF;
    v_payload := convert_to(v_message::text, 'UTF8');
    IF octet_length(v_payload) > 4096 THEN
        RAISE EXCEPTION 'Synchro capture control exceeds limit'
            USING ERRCODE = '22001';
    END IF;
    PERFORM pg_logical_emit_message(
        true,
        'synchro_fence',
        v_payload
    );

    RETURN COALESCE(NEW, OLD);
END;
$$;
ALTER FUNCTION synchro.synchro_capture_fence_record() OWNER TO synchro_owner;

ALTER TABLE synchro.sync_registry_fields
    ADD COLUMN IF NOT EXISTS physical_type_oid OID,
    ADD COLUMN IF NOT EXISTS physical_typmod INTEGER;

UPDATE synchro.sync_registry_fields AS field
SET physical_type_oid = attr.atttypid,
    physical_typmod = attr.atttypmod
FROM synchro.sync_registry reg
JOIN pg_catalog.pg_attribute attr
  ON attr.attrelid = reg.physical_relation_oid
 AND attr.attnum > 0
 AND NOT attr.attisdropped
WHERE field.registry_generation = reg.registry_generation
  AND field.relation_id = reg.relation_id
  AND attr.attname = field.physical_column
  AND field.physical_type_oid IS NULL;

ALTER TABLE synchro.sync_capture_dependency_fields
    ADD COLUMN IF NOT EXISTS physical_type_oid OID,
    ADD COLUMN IF NOT EXISTS physical_typmod INTEGER;

UPDATE synchro.sync_capture_dependency_fields AS field
SET physical_type_oid = attr.atttypid,
    physical_typmod = attr.atttypmod
FROM synchro.sync_registry reg
JOIN pg_catalog.pg_attribute attr
  ON attr.attrelid = reg.physical_relation_oid
 AND attr.attnum > 0
 AND NOT attr.attisdropped
WHERE field.registry_generation = reg.registry_generation
  AND field.relation_id = reg.relation_id
  AND attr.attname = field.physical_column
  AND field.physical_type_oid IS NULL;

DO $physical_type_check$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM synchro.sync_registry_fields field
        JOIN synchro.sync_registry_generations gen
          ON gen.generation = field.registry_generation
         AND gen.state IN ('active', 'pending')
        WHERE field.physical_type_oid IS NULL
           OR (field.portable_type = 'datetime' AND field.physical_type_oid NOT IN (1114, 1184))
    ) THEN
        RAISE EXCEPTION 'cannot upgrade synchro_pg: active or pending registry field is missing valid physical type metadata';
    END IF;
END
$physical_type_check$;

CREATE TABLE IF NOT EXISTS synchro.sync_integrity_faults (
    fault_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    fault_class TEXT NOT NULL,
    detail TEXT NOT NULL,
    scope_id TEXT,
    lifecycle TEXT NOT NULL DEFAULT 'active' CHECK (lifecycle IN ('active', 'resolved')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    resolved_at TIMESTAMPTZ,
    CHECK ((lifecycle = 'resolved') = (resolved_at IS NOT NULL))
);
CREATE INDEX IF NOT EXISTS idx_sync_integrity_faults_active
    ON synchro.sync_integrity_faults (created_at)
    WHERE lifecycle = 'active';
ALTER TABLE synchro.sync_integrity_faults OWNER TO synchro_owner;
REVOKE ALL ON TABLE synchro.sync_integrity_faults FROM PUBLIC;
GRANT SELECT, INSERT, UPDATE ON synchro.sync_integrity_faults TO synchro_worker;

DO $fingerprints$
DECLARE
    prior_path text := pg_catalog.current_setting('search_path');
BEGIN
    PERFORM pg_catalog.set_config('search_path', 'pg_catalog, synchro, pg_temp', true);

    -- Verify every live (active or pending) registered membership, impact, and
    -- assignment function still matches its rc.4 definition fingerprint before
    -- migrating to the v1 metadata-inclusive fingerprint so pre-existing drift
    -- cannot be silently rebaselined while retired historical generations whose
    -- functions were legitimately dropped do not block upgrade.
    IF EXISTS (
        SELECT 1
        FROM synchro.sync_registry reg
        JOIN synchro.sync_registry_generations gen
          ON gen.generation = reg.registry_generation
         AND gen.state IN ('active', 'pending')
        LEFT JOIN pg_catalog.pg_proc p ON p.oid = reg.membership_function_oid
        WHERE reg.membership_function_oid IS NOT NULL
          AND (
              p.oid IS NULL
              OR reg.membership_function_fingerprint IS NULL
              OR reg.membership_function_fingerprint IS DISTINCT FROM pg_catalog.sha256(
                  pg_catalog.convert_to(pg_catalog.pg_get_functiondef(p.oid), 'UTF8')
              )
          )
    ) THEN
        RAISE EXCEPTION 'cannot upgrade synchro_pg: registered membership function has drifted from its rc.4 fingerprint';
    END IF;

    IF EXISTS (
        SELECT 1
        FROM synchro.sync_membership_dependencies dep
        JOIN synchro.sync_registry_generations gen
          ON gen.generation = dep.registry_generation
         AND gen.state IN ('active', 'pending')
        LEFT JOIN pg_catalog.pg_proc p ON p.oid = dep.impact_function_oid
        WHERE p.oid IS NULL
           OR dep.impact_function_fingerprint IS NULL
           OR dep.impact_function_fingerprint IS DISTINCT FROM pg_catalog.sha256(
               pg_catalog.convert_to(pg_catalog.pg_get_functiondef(p.oid), 'UTF8')
           )
    ) THEN
        RAISE EXCEPTION 'cannot upgrade synchro_pg: registered impact function has drifted from its rc.4 fingerprint';
    END IF;

    IF EXISTS (
        SELECT 1
        FROM synchro.sync_assignment_function assign_fn
        LEFT JOIN pg_catalog.pg_proc p ON p.oid = assign_fn.function_oid
        WHERE p.oid IS NULL
           OR assign_fn.definition_sha256 IS NULL
           OR assign_fn.definition_sha256 IS DISTINCT FROM pg_catalog.encode(
               pg_catalog.sha256(
                   pg_catalog.convert_to(pg_catalog.pg_get_functiondef(p.oid), 'UTF8')
               ),
               'hex'
           )
    ) THEN
        RAISE EXCEPTION 'cannot upgrade synchro_pg: registered assignment function has drifted from its rc.4 fingerprint';
    END IF;

    UPDATE synchro.sync_registry reg
    SET membership_function_fingerprint = pg_catalog.sha256(
        pg_catalog.convert_to('synchro:v3:fn-fingerprint:v1', 'UTF8')
        || pg_catalog.decode('00', 'hex')
        || pg_catalog.convert_to(p.proowner::bigint::text, 'UTF8')
        || pg_catalog.decode('00', 'hex')
        || pg_catalog.convert_to(CASE WHEN p.prosecdef THEN '1' ELSE '0' END, 'UTF8')
        || pg_catalog.decode('00', 'hex')
        || pg_catalog.convert_to(COALESCE(p.proacl::text, ''), 'UTF8')
        || pg_catalog.decode('00', 'hex')
        || pg_catalog.convert_to(COALESCE(p.proconfig::text, ''), 'UTF8')
        || pg_catalog.decode('00', 'hex')
        || pg_catalog.convert_to(pg_catalog.pg_get_functiondef(p.oid), 'UTF8')
    )
    FROM synchro.sync_registry_generations gen,
         pg_catalog.pg_proc p
    WHERE gen.generation = reg.registry_generation
      AND gen.state IN ('active', 'pending')
      AND reg.membership_function_oid = p.oid
      AND reg.membership_function_fingerprint IS NOT NULL;

    UPDATE synchro.sync_membership_dependencies dep
    SET impact_function_fingerprint = pg_catalog.sha256(
        pg_catalog.convert_to('synchro:v3:fn-fingerprint:v1', 'UTF8')
        || pg_catalog.decode('00', 'hex')
        || pg_catalog.convert_to(p.proowner::bigint::text, 'UTF8')
        || pg_catalog.decode('00', 'hex')
        || pg_catalog.convert_to(CASE WHEN p.prosecdef THEN '1' ELSE '0' END, 'UTF8')
        || pg_catalog.decode('00', 'hex')
        || pg_catalog.convert_to(COALESCE(p.proacl::text, ''), 'UTF8')
        || pg_catalog.decode('00', 'hex')
        || pg_catalog.convert_to(COALESCE(p.proconfig::text, ''), 'UTF8')
        || pg_catalog.decode('00', 'hex')
        || pg_catalog.convert_to(pg_catalog.pg_get_functiondef(p.oid), 'UTF8')
    )
    FROM synchro.sync_registry_generations gen,
         pg_catalog.pg_proc p
    WHERE gen.generation = dep.registry_generation
      AND gen.state IN ('active', 'pending')
      AND dep.impact_function_oid = p.oid;

    UPDATE synchro.sync_assignment_function assign_fn
    SET definition_sha256 = pg_catalog.encode(
        pg_catalog.sha256(
            pg_catalog.convert_to('synchro:v3:fn-fingerprint:v1', 'UTF8')
            || pg_catalog.decode('00', 'hex')
            || pg_catalog.convert_to(p.proowner::bigint::text, 'UTF8')
            || pg_catalog.decode('00', 'hex')
            || pg_catalog.convert_to(CASE WHEN p.prosecdef THEN '1' ELSE '0' END, 'UTF8')
            || pg_catalog.decode('00', 'hex')
            || pg_catalog.convert_to(COALESCE(p.proacl::text, ''), 'UTF8')
            || pg_catalog.decode('00', 'hex')
            || pg_catalog.convert_to(COALESCE(p.proconfig::text, ''), 'UTF8')
            || pg_catalog.decode('00', 'hex')
            || pg_catalog.convert_to(pg_catalog.pg_get_functiondef(p.oid), 'UTF8')
        ),
        'hex'
    )
    FROM pg_catalog.pg_proc p
    WHERE assign_fn.function_oid = p.oid;

    PERFORM pg_catalog.set_config('search_path', prior_path, true);
END
$fingerprints$;

CREATE FUNCTION synchro."synchro_wakeup_routing_keys"(
    "p_user_id" TEXT,
    "p_client_id" TEXT
) RETURNS jsonb
STRICT
LANGUAGE c
AS 'MODULE_PATHNAME', 'synchro_wakeup_routing_keys_wrapper';
ALTER FUNCTION synchro.synchro_wakeup_routing_keys(text, text) OWNER TO synchro_owner;
ALTER FUNCTION synchro.synchro_wakeup_routing_keys(text, text) SECURITY DEFINER SET search_path = pg_catalog, synchro, pg_temp;
REVOKE ALL ON FUNCTION synchro.synchro_wakeup_routing_keys(text, text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION synchro.synchro_wakeup_routing_keys(text, text) TO synchro_adapter;

ALTER TABLE synchro.sync_rebuild_sessions
    ADD COLUMN IF NOT EXISTS storage_version SMALLINT NOT NULL DEFAULT 1 CHECK (storage_version IN (1, 2)),
    ADD COLUMN IF NOT EXISTS last_issued_ordinal BIGINT CHECK (last_issued_ordinal >= 0);

CREATE TABLE IF NOT EXISTS synchro.sync_rebuild_chunks (
    session_id UUID NOT NULL
        REFERENCES synchro.sync_rebuild_sessions (session_id) ON DELETE RESTRICT,
    first_ordinal BIGINT NOT NULL CHECK (first_ordinal >= 0),
    row_count INTEGER NOT NULL CHECK (row_count > 0),
    format SMALLINT NOT NULL CHECK (format = 1),
    records BYTEA NOT NULL,
    content_sha256 BYTEA NOT NULL CHECK (octet_length(content_sha256) = 32),
    PRIMARY KEY (session_id, first_ordinal)
);

DO $compression$
BEGIN
    IF EXISTS (
        SELECT FROM pg_catalog.pg_settings
        WHERE name = 'default_toast_compression' AND 'lz4' = ANY(enumvals)
    ) THEN
        ALTER TABLE synchro.sync_rebuild_chunks ALTER COLUMN records SET COMPRESSION lz4;
    END IF;
END
$compression$;

ALTER TABLE synchro.sync_rebuild_chunks OWNER TO synchro_owner;
REVOKE ALL ON TABLE synchro.sync_rebuild_chunks FROM PUBLIC;
GRANT SELECT, DELETE ON synchro.sync_rebuild_chunks TO synchro_worker;

ALTER TABLE synchro.sync_rebuild_pages
    ALTER COLUMN response DROP NOT NULL,
    ADD COLUMN IF NOT EXISTS page_meta JSONB,
    ADD COLUMN IF NOT EXISTS record_count INTEGER,
    ADD COLUMN IF NOT EXISTS response_sha256 BYTEA;

DO $envelope$
BEGIN
    IF NOT EXISTS (
        SELECT FROM pg_catalog.pg_constraint
        WHERE conrelid = 'synchro.sync_rebuild_pages'::regclass
          AND conname = 'sync_rebuild_pages_envelope'
    ) THEN
        ALTER TABLE synchro.sync_rebuild_pages ADD CONSTRAINT sync_rebuild_pages_envelope CHECK (
        (response IS NOT NULL AND page_meta IS NULL
         AND record_count IS NULL AND response_sha256 IS NULL)
        OR
        (response IS NULL AND page_meta IS NOT NULL
         AND jsonb_typeof(page_meta) = 'object'
         AND page_meta ? 'records' AND page_meta->'records' = '[]'::jsonb
         AND record_count IS NOT NULL AND record_count BETWEEN 0 AND 1000
         AND response_sha256 IS NOT NULL AND octet_length(response_sha256) = 32)
    );
    END IF;
END
$envelope$;

CREATE OR REPLACE TRIGGER synchro_rebuild_chunks_immutable
BEFORE UPDATE OR DELETE ON synchro.sync_rebuild_chunks
FOR EACH ROW EXECUTE FUNCTION synchro.synchro_reject_rebuild_child_mutation();

CREATE OR REPLACE FUNCTION synchro.synchro_reject_rebuild_session_mutation()
RETURNS trigger
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, synchro, pg_temp
AS $$
BEGIN
    IF TG_OP = 'UPDATE' AND OLD.storage_version = 2
       AND NEW.last_issued_ordinal = COALESCE(OLD.last_issued_ordinal + OLD.page_limit, 0)
       AND EXISTS (
           SELECT FROM synchro.sync_rebuild_pages page
           WHERE page.session_id = OLD.session_id
             AND page.next_row_ordinal = NEW.last_issued_ordinal
             AND page.page_meta IS NOT NULL
       ) THEN
        OLD.last_issued_ordinal := NEW.last_issued_ordinal;
        IF NEW IS NOT DISTINCT FROM OLD THEN
            RETURN NEW;
        END IF;
    END IF;
    IF TG_OP = 'DELETE'
       AND EXISTS (
           SELECT 1
           FROM sync_stream_resets reset
           WHERE reset.reset_id::text = NULLIF(current_setting('synchro.stream_reset_id', true), '')
             AND (
                 reset.lifecycle = 'baseline_staged'
                 OR (
                     reset.operation_kind = 'projection_bootstrap'
                     AND reset.lifecycle = 'catching_up'
                 )
             )
       ) THEN
        RETURN OLD;
    END IF;
    IF TG_OP = 'DELETE'
       AND EXISTS (
           SELECT 1
           FROM sync_registry_membership_stages stage
           WHERE stage.registry_generation::text = NULLIF(
                     current_setting('synchro.membership_activation_generation', true), ''
                 )
             AND stage.state = 'pending'
       ) THEN
        RETURN OLD;
    END IF;
    IF TG_OP = 'DELETE'
       AND (
           OLD.expires_at <= now()
           OR EXISTS (
               SELECT 1
               FROM sync_client_retirements retirement
               WHERE retirement.user_id = OLD.user_id
                 AND retirement.client_id = OLD.client_id
           )
       ) THEN
        RETURN OLD;
    END IF;
    RAISE EXCEPTION 'rebuild sessions are immutable before expiry or client retirement'
        USING ERRCODE = '55000';
END;
$$;

CREATE OR REPLACE FUNCTION synchro.synchro_rebuild_wire(p_user_id text, p_request jsonb)
RETURNS bytea
STRICT
LANGUAGE c
AS 'MODULE_PATHNAME', 'synchro_rebuild_wire_wrapper';
ALTER FUNCTION synchro.synchro_rebuild_wire(text, jsonb) OWNER TO synchro_owner;
ALTER FUNCTION synchro.synchro_rebuild_wire(text, jsonb) SECURITY DEFINER SET search_path = '';
REVOKE ALL ON FUNCTION synchro.synchro_rebuild_wire(text, jsonb) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION synchro.synchro_rebuild_wire(text, jsonb) TO synchro_adapter;

UPDATE synchro.sync_extension_build
SET installed_fingerprint = synchro.synchro_build_fingerprint(),
    installed_at = pg_catalog.now()
WHERE singleton;

CREATE FUNCTION synchro.synchro_register_table(
    p_table_name TEXT, p_membership_function TEXT, p_composition TEXT, p_capture_filter JSONB,
    p_updated_at_col TEXT DEFAULT 'updated_at', p_deleted_at_col TEXT DEFAULT 'deleted_at',
    p_push_policy TEXT DEFAULT 'enabled', p_exclude_columns TEXT[] DEFAULT '{}',
    p_sync_columns TEXT[] DEFAULT '{}', p_max_scope_fanout INTEGER DEFAULT 8,
    p_affected_scopes TEXT[] DEFAULT '{}', p_pk_column TEXT DEFAULT 'id'
) RETURNS void
LANGUAGE c VOLATILE CALLED ON NULL INPUT SECURITY DEFINER
SET search_path = pg_catalog, synchro, pg_temp
AS 'MODULE_PATHNAME', 'synchro_register_table_filtered_wrapper';

CREATE FUNCTION synchro._require_capture_membership(included boolean)
RETURNS boolean LANGUAGE plpgsql VOLATILE SECURITY DEFINER
SET search_path = pg_catalog, synchro, pg_temp
AS $$
BEGIN
    IF included IS NOT TRUE THEN
        RAISE EXCEPTION 'capture membership required' USING ERRCODE = '42501';
    END IF;
    RETURN true;
END;
$$;

CREATE FUNCTION synchro._record_capture_fence_filtered()
RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, synchro, pg_temp
AS $$
DECLARE
    v_fence_id UUID := gen_random_uuid();
    v_row_version UUID := gen_random_uuid();
    v_relation_id UUID := TG_ARGV[0]::uuid;
    v_table_id UUID := TG_ARGV[2]::uuid;
    v_key TEXT := TG_ARGV[3]::jsonb ->> 0;
    v_ordinal BIGINT;
    v_exit BOOLEAN := TG_NAME = 'synchro_capture_fence_update_in_out';
    v_entry BOOLEAN := TG_NAME = 'synchro_capture_fence_update_out_in';
    v_operation TEXT;
    v_old TEXT;
    v_new TEXT;
    v_fields TEXT[];
    v_deleted BOOLEAN := false;
    v_old_deleted BOOLEAN := false;
    v_needs_baseline BOOLEAN;
    v_message JSONB;
    v_payload BYTEA;
BEGIN
    PERFORM pg_advisory_xact_lock_shared(1936876389::bigint);
    PERFORM pg_advisory_xact_lock_shared(
        pg_catalog.hashtextextended('synchro:relation:' || TG_ARGV[0], 0)
    );
    SELECT NOT bool_or(g.state = 'active') AND bool_or(g.source_requirement > 0)
    INTO v_needs_baseline
    FROM synchro.sync_registry r
    JOIN synchro.sync_registry_generations g ON g.generation = r.registry_generation
    WHERE g.validated AND g.state IN ('active', 'pending')
      AND r.relation_id = v_relation_id AND r.table_id = v_table_id
      AND r.physical_relation_oid = TG_RELID AND r.physical_schema = TG_TABLE_SCHEMA
      AND r.physical_relation = TG_TABLE_NAME AND r.capture_filter IS NOT NULL
      AND r.registration_kind = TG_ARGV[1] AND r.pk_column = v_key
      AND TG_ARGV[4] = CASE WHEN r.has_deleted_at THEN r.deleted_at_col ELSE '' END;
    IF v_needs_baseline IS NULL OR NOT (
        (TG_OP = 'INSERT' AND TG_NAME = 'synchro_capture_fence_insert_in') OR
        (TG_OP = 'UPDATE' AND (v_exit OR v_entry OR TG_NAME = 'synchro_capture_fence_update_in_in')) OR
        (TG_OP = 'DELETE' AND TG_NAME = 'synchro_capture_fence_delete_in')
    ) THEN
        RAISE EXCEPTION 'invalid filtered capture binding' USING ERRCODE = '55000';
    END IF;
    IF TG_OP <> 'INSERT' THEN
        v_fields := synchro.synchro_capture_fence_fields(OLD, v_key, TG_ARGV[4]);
        v_old := COALESCE(v_fields[1], to_jsonb(OLD) ->> v_key);
        v_old_deleted := COALESCE(v_fields[2]::boolean,
            TG_ARGV[4] <> '' AND (to_jsonb(OLD) -> TG_ARGV[4]) <> 'null'::jsonb, false);
    END IF;
    IF TG_OP <> 'DELETE' THEN
        v_fields := synchro.synchro_capture_fence_fields(NEW, v_key, TG_ARGV[4]);
        v_new := COALESCE(v_fields[1], to_jsonb(NEW) ->> v_key);
        v_deleted := COALESCE(v_fields[2]::boolean,
            TG_ARGV[4] <> '' AND (to_jsonb(NEW) -> TG_ARGV[4]) <> 'null'::jsonb, false);
    END IF;
    IF ((v_entry OR v_exit) AND (v_old_deleted OR v_deleted))
       OR (TG_OP = 'INSERT' AND v_deleted)
       OR (TG_OP = 'UPDATE' AND v_old_deleted AND NOT v_deleted) THEN
        RAISE EXCEPTION 'invalid soft deletion transition' USING ERRCODE = '23514';
    END IF;
    v_operation := CASE WHEN v_exit THEN 'delete' WHEN v_entry THEN 'insert' ELSE lower(TG_OP) END;
    IF v_exit THEN v_new := NULL; END IF;
    IF v_entry THEN v_old := NULL; END IF;
    v_ordinal := set_config('synchro.dml_ordinal',
        (COALESCE(NULLIF(current_setting('synchro.dml_ordinal', true), '')::bigint, 0) + 1)::text, true)::bigint;
    INSERT INTO synchro.sync_write_fences (
        fence_id, transaction_xid, dml_ordinal, relation_id, registration_kind, table_id,
        physical_schema, physical_relation, physical_relation_oid, operation,
        old_record_id, new_record_id, row_version, mutation_id, user_id, client_id
    ) VALUES (
        v_fence_id, pg_current_xact_id(), v_ordinal, v_relation_id, 'synced', v_table_id,
        TG_TABLE_SCHEMA, TG_TABLE_NAME, TG_RELID, v_operation, v_old, v_new, v_row_version,
        NULLIF(current_setting('synchro.mutation_id', true), ''),
        NULLIF(current_setting('synchro.user_id', true), ''),
        NULLIF(current_setting('synchro.client_id', true), '')
    );
    IF v_exit THEN
        DELETE FROM synchro.sync_row_versions
        WHERE relation_id = v_relation_id AND record_id = v_old AND NOT deleted;
        IF NOT FOUND AND (NOT v_needs_baseline OR EXISTS (
            SELECT 1 FROM synchro.sync_row_versions
            WHERE relation_id = v_relation_id AND record_id = v_old
        )) THEN
            RAISE EXCEPTION 'filter exit has no live version' USING ERRCODE = '23514';
        END IF;
        INSERT INTO synchro.sync_filter_exits (fence_id, relation_id, record_id, is_current)
        VALUES (v_fence_id, v_relation_id, v_old, true);
    ELSE
        IF v_operation = 'insert' THEN
            UPDATE synchro.sync_filter_exits SET is_current = false
            WHERE relation_id = v_relation_id AND record_id = v_new AND is_current;
        END IF;
        INSERT INTO synchro.sync_row_versions (relation_id, record_id, row_version, fence_id, deleted)
        VALUES (v_relation_id, COALESCE(v_new, v_old), v_row_version, v_fence_id,
                v_deleted OR v_operation = 'delete')
        ON CONFLICT (relation_id, record_id) DO UPDATE SET
            row_version = EXCLUDED.row_version, fence_id = EXCLUDED.fence_id,
            reset_id = NULL, deleted = EXCLUDED.deleted, updated_at = now()
        WHERE NOT (sync_row_versions.deleted AND NOT EXCLUDED.deleted);
        IF NOT FOUND THEN
            RAISE EXCEPTION 'registered row identity is deleted' USING ERRCODE = '23514';
        END IF;
    END IF;
    v_message := jsonb_build_object(
        'fence_id', v_fence_id, 'dml_ordinal', v_ordinal, 'registration_kind', 'synced',
        'relation_id', v_relation_id, 'physical_schema', TG_TABLE_SCHEMA,
        'physical_relation', TG_TABLE_NAME, 'physical_relation_oid', TG_RELID::bigint,
        'operation', v_operation, 'row_version', v_row_version, 'table_id', v_table_id,
        'old_record_id', v_old, 'new_record_id', v_new
    );
    IF v_exit THEN v_message := v_message || '{"filter_exit":true}'::jsonb; END IF;
    v_payload := convert_to(v_message::text, 'UTF8');
    IF octet_length(v_payload) > 4096 THEN
        RAISE EXCEPTION 'Synchro capture control exceeds limit' USING ERRCODE = '22001';
    END IF;
    PERFORM pg_logical_emit_message(true, 'synchro_fence', v_payload);
    RETURN NULL;
END;
$$;

CREATE FUNCTION synchro.synchro_capture_fence_filtered() RETURNS trigger
LANGUAGE c SECURITY DEFINER
SET search_path = pg_catalog, synchro, pg_temp
AS 'MODULE_PATHNAME', 'synchro_capture_fence_filtered_wrapper';
ALTER FUNCTION synchro.synchro_register_table(text, text, text, jsonb, text, text, text, text[], text[], integer, text[], text) OWNER TO synchro_owner;
REVOKE EXECUTE ON FUNCTION synchro.synchro_register_table(text, text, text, jsonb, text, text, text, text[], text[], integer, text[], text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION synchro.synchro_register_table(text, text, text, jsonb, text, text, text, text[], text[], integer, text[], text) TO synchro_operator, synchro_owner;
ALTER FUNCTION synchro.synchro_capture_fence_filtered() OWNER TO synchro_owner;
REVOKE EXECUTE ON FUNCTION synchro.synchro_capture_fence_filtered() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION synchro.synchro_capture_fence_filtered() TO synchro_operator, synchro_owner;
ALTER FUNCTION synchro._record_capture_fence_filtered() OWNER TO synchro_owner;
REVOKE EXECUTE ON FUNCTION synchro._record_capture_fence_filtered() FROM PUBLIC;
ALTER FUNCTION synchro._require_capture_membership(boolean) OWNER TO synchro_owner;
REVOKE EXECUTE ON FUNCTION synchro._require_capture_membership(boolean) FROM PUBLIC;
