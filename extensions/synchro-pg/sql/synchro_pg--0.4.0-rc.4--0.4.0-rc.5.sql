-- Update synchro_pg from 0.4.0-rc.4 to 0.4.0-rc.5.
\echo Use "ALTER EXTENSION synchro_pg UPDATE TO '0.4.0-rc.5'" to load this file. \quit

SELECT pg_catalog.pg_advisory_xact_lock(2002873458);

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
    || pg_catalog.int8send(pg_catalog.octet_length(reg.table_id::text)::bigint)
    || pg_catalog.convert_to(reg.table_id::text, 'UTF8')
    || pg_catalog.int8send(pg_catalog.octet_length(reg.primary_key_field_id::text)::bigint)
    || pg_catalog.convert_to(reg.primary_key_field_id::text, 'UTF8')
    || CASE pk_field.portable_type
        WHEN 'string' THEN
            pg_catalog.decode('0101', 'hex')
            || pg_catalog.int8send(pg_catalog.octet_length(edge.record_id)::bigint)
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

CREATE INDEX IF NOT EXISTS idx_sync_rebuild_scope_boundary
    ON synchro.sync_rebuild_sessions (scope_id, stream_generation, boundary_commit_lsn, expires_at);

UPDATE synchro.sync_extension_build
SET installed_fingerprint = synchro.synchro_build_fingerprint(),
    installed_at = pg_catalog.now()
WHERE singleton;
