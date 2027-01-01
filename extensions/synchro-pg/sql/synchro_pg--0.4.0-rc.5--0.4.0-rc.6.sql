-- Update synchro_pg from 0.4.0-rc.5 to 0.4.0-rc.6.
\echo Use "ALTER EXTENSION synchro_pg UPDATE TO '0.4.0-rc.6'" to load this file. \quit

CREATE INDEX IF NOT EXISTS idx_sync_changelog_projection
    ON synchro.sync_changelog (stream_generation, commit_lsn, event_ordinal);

UPDATE synchro.sync_extension_build
SET installed_fingerprint = synchro.synchro_build_fingerprint(),
    installed_at = pg_catalog.now()
WHERE singleton;
