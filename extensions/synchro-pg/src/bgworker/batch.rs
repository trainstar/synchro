//! Bounded active-stream materialization. The ordered path remains authoritative
//! for replay, transitions, dependent rows and diagnosis of any failed attempt.
use super::*;

const MAX_MATERIALIZE_TRANSACTIONS: usize = 128;
const MAX_MATERIALIZE_EVENTS: usize = 500;
const MAX_MATERIALIZE_BYTES: usize = 16 * 1024 * 1024;

fn ordinary(tx: &WalTransaction) -> bool {
    tx.truncates.is_empty()
        && !tx.events.is_empty()
        && tx
            .messages
            .iter()
            .all(|message| message.prefix == FENCE_PREFIX)
        && tx.messages.len() == tx.events.len()
}

fn window(transactions: &[WalTransaction], sizes: &[usize]) -> usize {
    let mut bytes = 0;
    let mut events = 0;
    let mut count = 0;
    for (tx, size) in transactions
        .iter()
        .zip(sizes)
        .take(MAX_MATERIALIZE_TRANSACTIONS)
    {
        if !ordinary(tx)
            || *size > MAX_MATERIALIZE_BYTES - bytes
            || tx.events.len() > MAX_MATERIALIZE_EVENTS - events
        {
            break;
        }
        bytes += size;
        events += tx.events.len();
        count += 1;
    }
    count.max(1)
}

pub(super) enum BatchFailure {
    CatalogInvalidated,
    Ordered(PoisonFailure),
}

impl From<PoisonFailure> for BatchFailure {
    fn from(error: PoisonFailure) -> Self {
        Self::Ordered(error)
    }
}

impl BatchFailure {
    pub(super) fn class(&self) -> &'static str {
        match self {
            Self::CatalogInvalidated => "catalog_invalidated",
            Self::Ordered(error) => error.class,
        }
    }
}

// The caller owns the durable slot intent. It receives a boundary only after
// every source in this peek has committed, including any sequential retries.
pub(super) fn process(
    transactions: &[WalTransaction],
    sizes: &[usize],
    mut batch: impl FnMut(&[WalTransaction], bool) -> Result<MaterializedTransaction, BatchFailure>,
    mut single: impl FnMut(&WalTransaction) -> Result<MaterializedTransaction, PollFailure>,
    mut committed: impl FnMut(usize, &MaterializedTransaction) -> Result<(), PollFailure>,
) -> Result<Option<(u64, u64)>, PollFailure> {
    let mut start = 0;
    let mut boundary = None;
    while start < transactions.len() {
        let end = start + window(&transactions[start..], &sizes[start..]);
        let sources = &transactions[start..end];
        let mut next = start;
        while next < end {
            let tx = &transactions[next];
            if boundary.is_some_and(|(commit, _)| commit >= tx.commit_lsn) {
                return Err(PollFailure::Poison(PoisonFailure {
                    class: "validation_failed",
                    detail: "decoded transactions were not in commit order".to_string(),
                    commit_lsn: tx.commit_lsn,
                    relation_id: infer_transaction_relation_id(tx),
                    commit_timestamp: Some(tx.commit_timestamp),
                }));
            }
            let started = std::time::Instant::now();
            let eligible = sources.len() > 1
                || (ordinary(tx)
                    && tx.events.len() <= MAX_MATERIALIZE_EVENTS
                    && sizes[next] <= MAX_MATERIALIZE_BYTES);
            let attempt = if next == start && eligible {
                // Each call owns a complete transaction. Only a catalog callback
                // can request a second attempt, with new locks and live metadata.
                // A fresh peek flushes the catalog, so the last window has
                // no reason to populate a new registry cache.
                let retain = end < transactions.len();
                let result = match batch(sources, retain) {
                    Err(BatchFailure::CatalogInvalidated) => batch(sources, retain),
                    result => result,
                };
                result
                    .inspect_err(|error| {
                        wal_debug!(
                            "synchro WAL ordered retry sources={} class={}",
                            sources.len(),
                            error.class()
                        );
                    })
                    .ok()
            } else {
                None
            };
            let (result, count) = match attempt {
                Some(result) => (result, sources.len()),
                None => {
                    clear_registry();
                    (single(tx)?, 1)
                }
            };
            next += count;
            wal_debug!(
                "synchro WAL materialized sources={count} elapsed_us={}",
                started.elapsed().as_micros()
            );
            boundary = Some((transactions[next - 1].commit_lsn, result.end_lsn));
            committed(next, &result)?;
        }
        start = end;
    }
    Ok(boundary)
}

pub(super) fn attempt(
    sources: &[WalTransaction],
    retain: bool,
) -> Result<MaterializedTransaction, BatchFailure> {
    recover_worker_error(
        || {
            run_worker_transaction(|| {
                Spi::connect_mut(|client| materialize(client, sources, retain))
            })
        },
        |_| failure("materialization_failed", sources[0].commit_lsn).into(),
    )
}

// PostgreSQL DDL and grants need not take the registry advisory lock. Discard
// the whole attempt on a relcache or relevant syscache invalidation, including
// events processed by SPI during evaluation. No validated metadata survives.
static mut WATCHING: bool = false;
#[derive(Clone, Copy, Debug)]
enum CatalogChange {
    Relation(pg_sys::Oid),
    Syscache(i32),
}
static mut INVALIDATED: Option<CatalogChange> = None;

unsafe extern "C-unwind" fn relation_changed(_: pg_sys::Datum, oid: pg_sys::Oid) {
    unsafe { INVALIDATED = INVALIDATED.or(Some(CatalogChange::Relation(oid))) };
}

unsafe extern "C-unwind" fn catalog_changed(_: pg_sys::Datum, cache: i32, _: u32) {
    unsafe { INVALIDATED = INVALIDATED.or(Some(CatalogChange::Syscache(cache))) };
}

// Invalidation callbacks run even outside materialization. Consume their
// sticky flag only after taking the registry lock and all relation locks.
fn watch_catalog() -> bool {
    use pg_sys::SysCacheIdentifier as cache;
    // Backend-local callbacks have process lifetime and no borrowed state.
    unsafe {
        if !WATCHING {
            pg_sys::CacheRegisterRelcacheCallback(Some(relation_changed), 0usize.into());
            for id in [
                cache::PROCOID,
                cache::AUTHOID,
                cache::AUTHMEMROLEMEM,
                cache::NAMESPACEOID,
                cache::PUBLICATIONOID,
                cache::PUBLICATIONREL,
                cache::PUBLICATIONNAMESPACE,
                cache::TYPEOID,
                cache::RELOID,
                cache::ATTNUM,
            ] {
                pg_sys::CacheRegisterSyscacheCallback(
                    id as i32,
                    Some(catalog_changed),
                    0usize.into(),
                );
            }
            WATCHING = true;
        }
        pg_sys::AcceptInvalidationMessages();
        let change = INVALIDATED;
        INVALIDATED = None;
        change.is_none()
    }
}

fn check_catalog(commit: u64) -> Result<(), BatchFailure> {
    unsafe {
        pg_sys::AcceptInvalidationMessages();
        if let Some(change) = INVALIDATED {
            match change {
                CatalogChange::Relation(oid) => {
                    wal_debug!("synchro WAL catalog invalidated commit={commit} relation={oid:?}")
                }
                CatalogChange::Syscache(cache) => {
                    wal_debug!("synchro WAL catalog invalidated commit={commit} cache={cache}")
                }
            }
            return Err(BatchFailure::CatalogInvalidated);
        }
    }
    Ok(())
}

fn lock_registry(
    client: &mut SpiClient<'_>,
    first: &WalTransaction,
    last: &WalTransaction,
) -> Result<(String, i64), PoisonFailure> {
    let invalid = || failure("validation_failed", first.commit_lsn);
    crate::registry::acquire_registry_read_lock(client).map_err(|_| invalid())?;
    let stream = active_stream_generation(client).map_err(|_| invalid())?;
    let generation = crate::registry::active_generation_for_load(client).map_err(|_| invalid())?;
    validate_progress_order(client, &stream, first)?;
    let rows = client.select(
        "SELECT DISTINCT registry.physical_relation_oid::bigint AS oid
         FROM synchro.sync_registry registry
         JOIN synchro.sync_registry_generations generation
           ON generation.generation = registry.registry_generation
         JOIN synchro.sync_wal_progress progress ON progress.singleton
         WHERE registry.registry_generation = $1
           AND generation.stream_generation = $2
           AND progress.registry_generation = $1
           AND progress.stream_generation = $2
           AND NOT EXISTS (SELECT 1 FROM synchro.sync_wal_transactions
                           WHERE stream_generation = $2
                             AND commit_lsn BETWEEN $3::pg_lsn AND $4::pg_lsn)
           AND NOT EXISTS (SELECT 1 FROM synchro.sync_registry_generations WHERE state = 'pending')
           AND NOT EXISTS (SELECT 1 FROM synchro.sync_stream_resets
                           WHERE lifecycle IN ('preparing','baseline_staged','catching_up','activated'))
           AND NOT EXISTS (SELECT 1 FROM synchro.sync_wal_poison WHERE lifecycle = 'active')
         ORDER BY oid", None, &[generation.into(), stream.as_str().into(),
         format_lsn(first.commit_lsn).as_str().into(), format_lsn(last.commit_lsn).as_str().into()])
         .map_err(|_| invalid())?;
    if rows.is_empty() {
        return Err(invalid());
    }
    for row in rows {
        let oid = row
            .get_by_name::<i64, _>("oid")
            .map_err(|_| invalid())?
            .and_then(|value| u32::try_from(value).ok())
            .ok_or_else(invalid)?;
        // Lock in OID order before checking live relation identity and controls.
        unsafe { pg_sys::LockRelationOid(oid.into(), pg_sys::AccessShareLock as pg_sys::LOCKMODE) };
    }
    Ok((stream, generation))
}

struct ValidatedRegistry {
    stream: String,
    generation: i64,
    versions: String,
    loaded: crate::registry::LoadedRegistryGeneration,
    tables: HashMap<String, synchro_core::checksum::CanonicalTable>,
}

thread_local! {
    static REGISTRY: std::cell::Cell<Option<ValidatedRegistry>> = const { std::cell::Cell::new(None) };
}

pub(super) fn clear_registry() {
    REGISTRY.set(None);
}

// Ordinary DML on extension metadata does not fire catalog callbacks.
// Compare exact visible tuple versions as well as the two generations.
// Include limits and projection bindings even when no column was changed.
fn metadata_versions(client: &SpiClient<'_>, generation: i64) -> Result<String, spi::Error> {
    client.select(
        "SELECT string_agg(ROW(rel, tid, xid)::text, ',' ORDER BY rel, tid)
         FROM (
             SELECT tableoid AS rel, ctid AS tid, xmin AS xid FROM synchro.sync_registry WHERE registry_generation = $1
             UNION ALL SELECT tableoid, ctid, xmin FROM synchro.sync_registry_fields WHERE registry_generation = $1
             UNION ALL SELECT tableoid, ctid, xmin FROM synchro.sync_capture_dependency_fields WHERE registry_generation = $1
             UNION ALL SELECT tableoid, ctid, xmin FROM synchro.sync_membership_dependencies WHERE registry_generation = $1
             UNION ALL SELECT tableoid, ctid, xmin FROM synchro.sync_logical_ids
             UNION ALL SELECT tableoid, ctid, xmin FROM synchro.sync_projection_views
             UNION ALL SELECT tableoid, ctid, xmin FROM synchro.sync_membership_limits
         ) versions",
        None, &[generation.into()])?.first().get::<String>(1)?.ok_or(spi::SpiError::InvalidPosition)
}

fn validated_registry(
    client: &SpiClient<'_>,
    stream: &str,
    generation: i64,
    commit: u64,
    retain: bool,
) -> Result<ValidatedRegistry, BatchFailure> {
    let drift = || failure("registered_relation_drift", commit);
    let cached = REGISTRY.take();
    let versions = if retain || cached.is_some() {
        metadata_versions(client, generation).map_err(|_| drift())?
    } else {
        String::new()
    };
    if watch_catalog() {
        if let Some(cached) = cached {
            if cached.stream == stream
                && cached.generation == generation
                && cached.versions == versions
            {
                wal_debug!("synchro WAL reused registry generation={generation}");
                return Ok(cached);
            }
        }
    }
    let loaded =
        load_registry_generation_entries(client, generation, true, true).map_err(|_| drift())?;
    let tables = loaded
        .registrations
        .iter()
        .filter(|table| retain && table.is_synced())
        .map(|table| {
            Ok((
                table.relation_id.clone(),
                crate::pull::canonical_table(table)?,
            ))
        })
        .collect::<Result<_, String>>()
        .map_err(|_| drift())?;
    check_catalog(commit)?;
    Ok(ValidatedRegistry {
        stream: stream.to_owned(),
        generation,
        versions,
        loaded,
        tables,
    })
}

pub(super) fn materialize(
    client: &mut SpiClient<'_>,
    sources: &[WalTransaction],
    retain: bool,
) -> Result<MaterializedTransaction, BatchFailure> {
    let first = &sources[0];
    let last = &sources[sources.len() - 1];
    let invalid = || BatchFailure::Ordered(failure("validation_failed", first.commit_lsn));
    if sources.len() > MAX_MATERIALIZE_TRANSACTIONS
        || sources
            .iter()
            .any(|tx| !ordinary(tx) || tx.commit_lsn > tx.end_lsn)
        || sources.iter().map(|tx| tx.events.len()).sum::<usize>() > MAX_MATERIALIZE_EVENTS
        || sources.windows(2).any(|pair| {
            pair[0].commit_lsn >= pair[1].commit_lsn || pair[0].end_lsn > pair[1].commit_lsn
        })
    {
        return Err(invalid());
    }

    let started = std::time::Instant::now();
    let (stream, generation) = lock_registry(client, first, last)?;
    let validated = validated_registry(client, &stream, generation, first.commit_lsn, retain)?;
    let loaded = &validated.loaded;
    let registry = &loaded.registrations;
    let indexes = registration_indexes(registry);
    let target = ProjectionTarget::Active {
        stream_generation: &stream,
    };
    let mut events = Vec::new();
    let mut validation = Vec::new();
    let mut owners = HashMap::new();
    let mut fence_ids = HashSet::new();
    let registry_us = started.elapsed().as_micros();
    for tx in sources {
        let fences = parse_fence_messages(tx)?;
        let correlated = correlate_event_rows(
            client,
            tx,
            registry,
            &indexes,
            &fences,
            &mut validation,
            0..u64::MAX,
        )?;
        if correlated.len() != tx.events.len() {
            return Err(invalid());
        }
        for event in &correlated {
            let relation = &event.registration.relation_id;
            if !event.registration.is_synced()
                || loaded
                    .membership_dependencies
                    .iter()
                    .any(|dep| dep.dependency_relation_id == *relation)
                || !fence_ids.insert(event.fence_id.clone())
                || owners
                    .insert((relation.as_str(), event.record_id.clone()), tx.commit_lsn)
                    .is_some_and(|previous| previous != tx.commit_lsn)
            {
                return Err(invalid());
            }
        }
        events.extend(correlated);
    }
    validate_fence_rows(first, FenceTarget::Active, &validation)
        .map_err(|_| failure("fence_correlation_failed", first.commit_lsn))?;
    let fence_us = started.elapsed().as_micros() - registry_us;
    // Keep the same typed ledger datums until finalization. The last
    // statement verifies the exact fields that were inserted here.
    let ledger_columns = column_arrays!(
        sources,
        |tx| commits = format_lsn(tx.commit_lsn),
        ends = format_lsn(tx.end_lsn),
        xids = tx.xid.to_string(),
        event_counts = i64::try_from(tx.events.len()).map_err(|_| invalid())?,
        hashes = transaction_content_hash(tx, TRANSACTION_HASH_FORMAT).to_vec(),
        timestamps = tx.commit_timestamp,
    )
    .map_err(|_| invalid())?;
    let mut ledger_params = Vec::from(ledger_columns);
    ledger_params.extend([
        stream.as_str().into(),
        generation.into(),
        TRANSACTION_HASH_FORMAT.into(),
    ]);
    let inserted = client
        .update(
            "INSERT INTO synchro.sync_wal_transactions (
             stream_generation, commit_lsn, end_lsn, source_xid, registry_generation,
             event_count, effect_count, content_hash, content_hash_format, commit_timestamp)
         SELECT $7, commit_lsn, end_lsn, source_xid::xid, $8, events, 0, hash, $9,
                '2000-01-01 00:00:00+00'::timestamptz + (ts * interval '1 microsecond')
         FROM unnest($1::pg_lsn[], $2::pg_lsn[], $3::text[], $4::bigint[], $5::bytea[],
                     $6::bigint[]) AS input(commit_lsn, end_lsn, source_xid, events, hash, ts)
         ORDER BY commit_lsn RETURNING commit_lsn",
            None,
            &ledger_params,
        )
        .map_err(|_| invalid())?;
    if inserted.len() != sources.len() {
        return Err(invalid());
    }
    persist_event_rows(target, first, &events)?;
    let tables =
        prepare_synced_tables(client, &events, Some(&validated.tables)).map_err(|_| invalid())?;
    let mut page = fold_projection_page(client, target, first, registry, &events, &tables)?;
    let projection_us = started.elapsed().as_micros() - registry_us - fence_us;
    let mut impacts = Vec::new();
    let mut memberships = Memberships::new();
    let mut current_plans = CurrentPlans::default();
    let mut membership_plans = MembershipPlans::new();
    let mut direct = page.persisted.direct_impacts.into_iter().peekable();
    // Even functions with no declared dependencies can read other rows of
    // their own projection. Never publish a later current image prematurely.
    for tx in sources {
        let writes = page.current.remove(&tx.commit_lsn).ok_or_else(invalid)?;
        write_synced_current_batches(client, target, tx, &writes, &mut current_plans)?;
        let mut source = PersistedEvents::default();
        while direct
            .peek()
            .is_some_and(|impact| impact.commit_lsn == tx.commit_lsn)
        {
            source
                .direct_impacts
                .push(direct.next().ok_or_else(invalid)?);
        }
        if source.direct_impacts.len() != tx.events.len() {
            return Err(invalid());
        }
        let rows = collect_membership_impacts(client, target, tx, registry, vec![(&[], source)])?;
        check_catalog(tx.commit_lsn)?;
        evaluate_memberships(
            client,
            registry,
            &rows,
            &mut membership_plans,
            &mut memberships,
            tx.commit_lsn,
        )?;
        impacts.extend(rows);
    }
    if direct.next().is_some() || !page.current.is_empty() || owners.len() != impacts.len() {
        return Err(invalid());
    }
    let membership_us = started.elapsed().as_micros() - registry_us - fence_us - projection_us;
    let mut counts = persist_active_impacts(
        client,
        &stream,
        first,
        registry,
        &impacts,
        &mut HashMap::new(),
        Some(memberships),
    )?;
    let effects = sources
        .iter()
        .map(|tx| counts.by_source.remove(&tx.commit_lsn).ok_or_else(invalid))
        .collect::<Result<Vec<_>, _>>()?;
    let [effects] = checked_arrays!(sources.len(), effects).map_err(|_| invalid())?;
    ledger_params.push(effects);
    ledger_params.push(format_lsn(last.commit_lsn).into());
    ledger_params.push(format_lsn(last.end_lsn).into());
    if !counts.by_source.is_empty() {
        return Err(invalid());
    }
    let result = finalize(client, last, &ledger_params, sources.len(), counts.scopes)?;
    check_catalog(last.commit_lsn)?;
    if retain {
        REGISTRY.set(Some(validated));
    }
    wal_debug!("synchro WAL batch registry_us={registry_us} fences_us={fence_us} projections_us={projection_us} membership_us={membership_us} effects_us={}", started.elapsed().as_micros()-registry_us-fence_us-projection_us-membership_us);
    Ok(result)
}

fn finalize(
    client: &mut SpiClient<'_>,
    last: &WalTransaction,
    params: &[pgrx::datum::DatumWithOid<'_>],
    source_count: usize,
    scopes: HashSet<String>,
) -> Result<MaterializedTransaction, PoisonFailure> {
    let invalid = || failure("transaction_commit_failed", last.commit_lsn);
    let expected = i64::try_from(source_count).map_err(|_| invalid())?;
    let rows = client.update(
        "WITH input AS (
             SELECT * FROM unnest($1::pg_lsn[], $2::pg_lsn[], $3::text[], $4::bigint[],
                                  $5::bytea[], $6::bigint[], $10::bigint[])
                 AS i(commit_lsn, end_lsn, source_xid, events, hash, ts, effects)
         ), updated AS (
             UPDATE synchro.sync_wal_transactions tx SET effect_count = i.effects
             FROM input i
             WHERE tx.stream_generation = $7 AND tx.commit_lsn = i.commit_lsn
               AND tx.end_lsn = i.end_lsn AND tx.source_xid = i.source_xid::xid
               AND tx.registry_generation = $8 AND tx.event_count = i.events
               AND tx.content_hash = i.hash AND tx.content_hash_format = $9
               AND tx.commit_timestamp = '2000-01-01 00:00:00+00'::timestamptz + (i.ts * interval '1 microsecond')
               AND i.events = (
                   SELECT count(*) FROM synchro.sync_wal_events e
                   JOIN synchro.sync_write_fences f
                     USING (stream_generation, commit_lsn, event_ordinal, relation_id, fence_id)
                   JOIN synchro.sync_captured_projections p
                     USING (stream_generation, commit_lsn, event_ordinal, relation_id)
                   WHERE e.stream_generation = $7 AND e.commit_lsn = i.commit_lsn
                     AND f.coverage = 'materialized'
                     AND p.registry_generation = $8
                     AND p.record_id = COALESCE(f.new_record_id, f.old_record_id)
                     AND p.image_kind = CASE WHEN e.operation = 'delete' THEN 'before' ELSE 'after' END
                     AND (e.operation = 'delete' OR p.row_version = f.row_version)
               )
             RETURNING tx.commit_lsn
         ), progress AS (
             UPDATE synchro.sync_wal_progress
             SET materialized_commit_lsn = $11::pg_lsn, materialized_end_lsn = $12::pg_lsn,
                 processed_end_lsn = $12::pg_lsn, updated_at = now()
             WHERE singleton AND stream_generation = $7 AND registry_generation = $8
             RETURNING 1
         )
         SELECT (SELECT count(*) FROM updated) AS updated, runtime.cursor_secret
         FROM progress CROSS JOIN synchro.sync_runtime_state runtime
         WHERE runtime.singleton AND runtime.stream_generation = $7", None,
        params)
        .map_err(|_| invalid())?;
    if rows.len() != 1 {
        return Err(invalid());
    }
    let row = rows.first();
    if row
        .get_by_name::<i64, _>("updated")
        .map_err(|_| invalid())?
        != Some(expected)
    {
        return Err(invalid());
    }
    let secret = row
        .get_by_name::<String, _>("cursor_secret")
        .map_err(|_| invalid())?
        .ok_or_else(invalid)?;
    Ok(MaterializedTransaction {
        end_lsn: last.end_lsn,
        wakeup_payloads: crate::wakeup::batch_payloads(
            &secret,
            &scopes.into_iter().collect::<Vec<_>>(),
        ),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wal_decoder::WalLogicalMessage;

    fn source(rows: usize) -> WalTransaction {
        WalTransaction {
            xid: 1,
            final_lsn: 1,
            commit_lsn: 1,
            end_lsn: 2,
            commit_timestamp: 0,
            events: (0..rows)
                .map(|index| WalEvent {
                    operation: ChangeOperation::Insert,
                    relation: RelationKey::new("public", "items", 1),
                    event_ordinal: index as u64,
                    before: None,
                    after: Some(TupleImage::new()),
                })
                .collect(),
            truncates: Vec::new(),
            messages: (0..rows)
                .map(|index| WalLogicalMessage {
                    prefix: FENCE_PREFIX.into(),
                    content: Vec::new(),
                    message_lsn: 1,
                    event_boundary: index as u64 + 1,
                })
                .collect(),
        }
    }

    #[test]
    fn windows_stop_at_whole_source_boundaries() {
        let mut sources = vec![source(1); 129];
        assert_eq!(window(&sources, &[1; 129]), 128);
        assert_eq!(window(&sources, &[1, MAX_MATERIALIZE_BYTES - 1, 1]), 2);
        assert_eq!(window(&sources, &[MAX_MATERIALIZE_BYTES + 1, 1]), 1);
        sources[2].messages[0].prefix = REGISTRY_PREFIX.into();
        assert_eq!(window(&sources, &[1; 129]), 2);
        assert_eq!(window(&[source(499), source(1), source(1)], &[1; 3]), 2);
        assert_eq!(window(&[source(499), source(2)], &[1; 2]), 1);
        assert_eq!(window(&[source(501), source(1)], &[1; 2]), 1);
    }
}
