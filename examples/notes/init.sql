-- Local development quickstart schema for Synchro Notes.
-- Runs automatically once when initializing a fresh PostgreSQL volume.

CREATE EXTENSION IF NOT EXISTS synchro_pg CASCADE;

-- Dedicated least-privilege login role for the synchro_pg background worker.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = 'synchro_worker_login') THEN
        CREATE ROLE synchro_worker_login
            LOGIN REPLICATION NOINHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = 'synchro_adapter_login') THEN
        CREATE ROLE synchro_adapter_login
            LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS NOREPLICATION
            PASSWORD 'synchro_dev_adapter_password';
    END IF;
END
$$;

GRANT synchro_worker TO synchro_worker_login;
GRANT synchro_adapter, synchro_monitor TO synchro_adapter_login;
GRANT USAGE ON SCHEMA public TO synchro_owner, synchro_worker, synchro_adapter;

-- Application table: user-scoped offline-first notes.
CREATE TABLE IF NOT EXISTS public.notes (
    id UUID PRIMARY KEY,
    owner_id TEXT NOT NULL,
    title TEXT NOT NULL,
    body TEXT NOT NULL DEFAULT '',
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    deleted_at TIMESTAMPTZ
);

-- Explicit logical replication publication consumed by the synchro_pg WAL worker.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_publication WHERE pubname = 'synchro_pub') THEN
        CREATE PUBLICATION synchro_pub FOR TABLE public.notes;
    END IF;
END
$$;

GRANT SELECT, INSERT, UPDATE ON TABLE public.notes TO synchro_owner;
GRANT SELECT ON TABLE public.notes TO synchro_worker;

ALTER TABLE public.notes ENABLE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS synchro_owner_notes_all ON public.notes;
CREATE POLICY synchro_owner_notes_all ON public.notes
    AS PERMISSIVE FOR ALL TO synchro_owner
    USING (true) WITH CHECK (true);

DROP POLICY IF EXISTS synchro_worker_notes_select ON public.notes;
CREATE POLICY synchro_worker_notes_select ON public.notes
    AS PERMISSIVE FOR SELECT TO synchro_worker
    USING (true);

-- Prepare projection view and register notes in each owner's personal scope.
SELECT synchro.synchro_prepare_projection_view(
    'public.notes', 'notes', ARRAY['owner_id']
);

CREATE OR REPLACE FUNCTION public.notes_membership(p_key uuid)
RETURNS SETOF text
LANGUAGE SQL STABLE SECURITY INVOKER
SET search_path = pg_catalog, synchro
BEGIN ATOMIC
    SELECT 'user:' || (owner_id #>> '{}')
    FROM synchro_projection.notes
    WHERE record_id = p_key::text
      AND owner_id IS NOT NULL;
END;

REVOKE ALL ON FUNCTION public.notes_membership(uuid) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION public.notes_membership(uuid) TO synchro_owner, synchro_worker;

SELECT synchro.synchro_register_table(
    'public.notes',
    'public.notes_membership',
    'single_scope',
    'id',
    'updated_at',
    'deleted_at',
    'enabled'
);
