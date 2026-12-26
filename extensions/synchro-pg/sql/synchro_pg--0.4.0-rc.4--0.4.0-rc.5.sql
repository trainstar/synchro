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

UPDATE synchro.sync_extension_build
SET installed_fingerprint = synchro.synchro_build_fingerprint(),
    installed_at = pg_catalog.now()
WHERE singleton;
