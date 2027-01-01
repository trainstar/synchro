use pgrx::prelude::*;
use pgrx::spi::SpiClient;

use crate::pull::{
    canonicalize_synced_row_data, synced_row_digest_with_schema_hash, typed_primary_key_bytes,
};
use crate::registry::{
    load_registry_from_client, load_registry_generation_for_activation,
    load_registry_generation_from_client, TableRegistration,
};
use crate::spi_helpers::{
    jsonb_batches, jsonb_payload_parameters, required_record_id, required_text, run_spi_pages,
};

pub(crate) const DEFAULT_BACKFILL_BATCH_SIZE: i64 = 1_000;
const MAX_BACKFILL_BATCH_SIZE: i64 = 1_000;

#[derive(Debug)]
struct CapturedRecord {
    record_id: String,
    row_data: pgrx::JsonB,
    row_version: String,
    checksum: Vec<u8>,
}

#[derive(Debug)]
struct SchemaDigestRecord {
    relation_id: String,
    record_id: String,
    row_data: pgrx::JsonB,
    row_version: String,
    checksum: Vec<u8>,
    registry_generation: i64,
}

#[derive(Debug)]
struct CapturedProjectionRecord {
    stream_generation: String,
    commit_lsn: String,
    event_ordinal: i64,
    relation_id: String,
    image_kind: String,
    record_id: String,
    row_data: pgrx::JsonB,
    row_version: String,
    checksum: Vec<u8>,
    registry_generation: i64,
}

#[derive(Debug, Clone, Copy)]
struct SchemaMigrationHashes {
    source: synchro_core::checksum::SchemaHash,
    target: synchro_core::checksum::SchemaHash,
}

#[pg_extern]
fn synchro_backfill_bucket_edges(
    p_table_name: default!(Option<&str>, "NULL"),
    p_batch_size: default!(i64, "1000"),
) -> pgrx::JsonB {
    if !(1..=MAX_BACKFILL_BATCH_SIZE).contains(&p_batch_size) {
        pgrx::error!(
            "backfill batch size must be between 1 and {}",
            MAX_BACKFILL_BATCH_SIZE
        );
    }
    Spi::connect_mut(|client| {
        lock_backfill_state(client)
            .unwrap_or_else(|error| pgrx::error!("locking membership backfill state: {error}"));

        // The state locks prevent the worker from changing the active
        // projection while this generation is being built.
        let registry = load_registry_from_client(client)
            .unwrap_or_else(|error| pgrx::error!("loading registry for backfill: {error}"));
        let tables: Vec<&TableRegistration> = registry
            .iter()
            .filter(|table| {
                p_table_name
                    .map(|name| name == table.table_name)
                    .unwrap_or(true)
            })
            .collect();

        let table_names: Vec<String> = tables
            .iter()
            .map(|table| table.table_name.clone())
            .collect();
        if table_names.is_empty() {
            return pgrx::JsonB(serde_json::json!({
                "tables": table_names,
                "records": 0,
                "edges": 0,
                "affected_scopes": [],
                "batch_size": p_batch_size,
                "batch_count": 0,
            }));
        }

        validate_existing_edges(client, &tables)
            .unwrap_or_else(|error| pgrx::error!("validating existing membership edges: {error}"));
        create_staging_table(client)
            .unwrap_or_else(|error| pgrx::error!("creating membership backfill stage: {error}"));

        let mut record_count = 0i64;
        let mut edge_count = 0i64;
        let mut batch_count = 0i64;
        for table in &tables {
            let (records, edges, batches) =
                stage_table_edges(table, p_batch_size).unwrap_or_else(|error| {
                    pgrx::error!("staging membership edges for {}: {error}", table.table_name)
                });
            record_count = record_count
                .checked_add(records)
                .unwrap_or_else(|| pgrx::error!("membership backfill record count overflowed"));
            edge_count = edge_count
                .checked_add(edges)
                .unwrap_or_else(|| pgrx::error!("membership backfill edge count overflowed"));
            batch_count = batch_count
                .checked_add(batches)
                .unwrap_or_else(|| pgrx::error!("membership backfill batch count overflowed"));
        }

        verify_staging(client, &tables)
            .unwrap_or_else(|error| pgrx::error!("verifying staged membership edges: {error}"));
        let affected_scopes = changed_scopes(client, &table_names)
            .unwrap_or_else(|error| pgrx::error!("computing affected membership scopes: {error}"));

        // The only live-edge mutation happens after the complete stage has
        // passed verification.  The table lock and the surrounding SQL
        // transaction make replacement atomic to every public reader.
        let registry_generation = tables[0].registry_generation;
        install_staged_edges(client, &table_names, registry_generation)
            .unwrap_or_else(|error| pgrx::error!("installing staged membership edges: {error}"));
        advance_affected_generations(client, &affected_scopes, None).unwrap_or_else(|error| {
            pgrx::error!("invalidating affected membership generations: {error}")
        });

        let boundary = load_materialization_boundary(client)
            .unwrap_or_else(|error| pgrx::error!("loading membership backfill boundary: {error}"));
        drop_staging_table(client)
            .unwrap_or_else(|error| pgrx::error!("dropping membership backfill stage: {error}"));

        pgrx::JsonB(serde_json::json!({
            "tables": table_names,
            "records": record_count,
            "edges": edge_count,
            "affected_scopes": affected_scopes,
            "batch_size": p_batch_size,
            "batch_count": batch_count,
            "boundary": boundary,
        }))
    })
}

pub(crate) fn membership_batch_query(registration: &TableRegistration) -> Result<String, String> {
    if registration.max_scope_fanout <= 0 {
        return Err("registered membership evaluation metadata is invalid".to_string());
    }
    let result_limit = registration
        .max_scope_fanout
        .checked_add(1)
        .ok_or_else(|| "registered scope fanout limit overflowed".to_string())?;
    Ok(format!(
        "SELECT input.record_id, membership.scope_id
         FROM pg_catalog.unnest($1::text[]) AS input(record_id)
         CROSS JOIN LATERAL (
             SELECT membership.scope_id
             FROM {}(input.record_id::{}) AS membership(scope_id)
             LIMIT {}
         ) membership",
        crate::bucketing::qualified_function_name(&registration.membership_function),
        registration.pk_type,
        result_limit,
    ))
}

/// Resolve one relation's bounded key batch through one SPI query.
pub(crate) fn resolve_membership_batch(
    client: &SpiClient<'_>,
    registration: &TableRegistration,
    record_ids: &[String],
) -> Result<std::collections::HashMap<String, Vec<String>>, String> {
    resolve_membership_with_plan(client, registration, record_ids, &mut None)
}

pub(crate) fn resolve_membership_with_plan<'conn>(
    client: &SpiClient<'conn>,
    registration: &TableRegistration,
    record_ids: &[String],
    plan: &mut Option<pgrx::spi::PreparedStatement<'conn>>,
) -> Result<std::collections::HashMap<String, Vec<String>>, String> {
    crate::bucketing::evaluate_scope(|| {
        let maximum = usize::try_from(registration.max_scope_fanout)
            .unwrap_or_else(|_| pgrx::error!("registered scope fanout limit is invalid"));
        let mut memberships = std::collections::HashMap::with_capacity(record_ids.len());
        for record_id in record_ids {
            if memberships.insert(record_id.clone(), Vec::new()).is_some() {
                pgrx::error!("membership batch contains a duplicate record identity");
            }
        }
        if memberships.is_empty() {
            return Ok(memberships);
        }

        let input = record_ids.iter().map(String::as_str).collect::<Vec<_>>();
        let rows = crate::bucketing::evaluate_as_function_owner(
            &registration.membership_function,
            || {
                let statement = match plan {
                    Some(statement) => statement,
                    None => {
                        let query = membership_batch_query(registration)
                            .unwrap_or_else(|error| pgrx::error!("{error}"));
                        plan.insert(client.prepare(&query, &[pg_sys::TEXTARRAYOID.into()])?)
                    }
                };
                client.select(&*statement, None, &[input.into()])
            },
        )?;
        for row in rows {
            let record_id = row
                .get_by_name::<String, &str>("record_id")?
                .unwrap_or_else(|| pgrx::error!("membership batch record identity is missing"));
            let scopes = memberships.get_mut(&record_id).unwrap_or_else(|| {
                pgrx::error!("membership batch returned an unknown record identity")
            });
            if scopes.len() >= maximum {
                pgrx::error!("membership function exceeded its registered scope fanout bound");
            }
            let scope_id = row
                .get_by_name::<String, &str>("scope_id")?
                .unwrap_or_else(|| pgrx::error!("membership function returned a null scope ID"));
            if scope_id.is_empty()
                || scope_id.as_bytes().contains(&0)
                || scope_id.chars().any(char::is_control)
            {
                pgrx::error!("membership function returned an invalid scope ID");
            }
            scopes.push(scope_id);
        }
        for scopes in memberships.values_mut() {
            scopes.sort_by(|left, right| left.as_bytes().cmp(right.as_bytes()));
            scopes.dedup();
            if registration.composition == synchro_core::contract::CompositionClass::SingleScope
                && scopes.len() > 1
            {
                pgrx::error!("single_scope membership function returned multiple distinct scopes");
            }
        }
        Ok(memberships)
    })
}

/// One pending membership stage of a registry transition.
struct MembershipStage {
    generation: i64,
    target_relation_ids: Vec<String>,
    declared_affected_scopes: Option<Vec<String>>,
}

/// Activate the membership stages of `transitions`, each a pair of source and
/// target generation in activation order. One source transaction can carry
/// several transitions. Their membership is evaluated once, with the registry
/// of `evaluation_generation`, against the projection that the caller has
/// already brought to its final state. `baseline` holds the buckets before the
/// transaction of each changed row that existed before the transaction. The
/// caller has already written the final edges of the changed rows, so the
/// changed scopes compare the staged membership with that baseline. A row that
/// the transaction inserted has no baseline and compares with its final edges. The affected scopes are the union of
/// the declared scopes. A transition without a declaration adds the changed
/// scopes.
pub(crate) fn activate_membership_stages(
    client: &mut SpiClient<'_>,
    transitions: &[(i64, i64)],
    evaluation_generation: i64,
    baseline: &std::collections::HashMap<(String, String), Vec<String>>,
    stream_generation: &str,
    activation_commit_lsn: &str,
    activation_end_lsn: &str,
) -> Result<(), String> {
    let mut stages = Vec::new();
    for (source_generation, target_generation) in transitions {
        if let Some(stage) =
            load_pending_membership_stage(client, *source_generation, *target_generation)?
        {
            stages.push(stage);
        }
    }
    let Some(last_stage) = stages.last().map(|stage| stage.generation) else {
        return Ok(());
    };

    acquire_backfill_lock(client)?;
    let registry = load_registry_generation_from_client(client, evaluation_generation)
        .map_err(|error| format!("loading membership evaluation registry: {error}"))?;
    // A later transition in the transaction can remove a staged relation. That
    // relation has no final projection and no final membership.
    let tables: Vec<&TableRegistration> = registry
        .iter()
        .filter(|registration| {
            registration.is_synced()
                && stages.iter().any(|stage| {
                    stage
                        .target_relation_ids
                        .contains(&registration.relation_id)
                })
        })
        .collect();
    if stages.iter().any(|stage| {
        stage.generation == evaluation_generation
            && stage
                .target_relation_ids
                .iter()
                .any(|relation_id| !tables.iter().any(|table| &table.relation_id == relation_id))
    }) {
        return Err("membership activation targets are incomplete".to_string());
    }
    let table_names: Vec<String> = tables
        .iter()
        .map(|table| table.table_name.clone())
        .collect();

    validate_existing_edges(client, &tables)?;
    create_staging_table(client)?;
    stage_membership_baseline(&tables, baseline)?;
    let mut counts = std::collections::HashMap::with_capacity(tables.len());
    for table in &tables {
        let (records, edges, _) = stage_table_edges(table, DEFAULT_BACKFILL_BATCH_SIZE)?;
        counts.insert(table.relation_id.clone(), (records, edges));
    }
    verify_staging(client, &tables)?;
    let changed_scopes = changed_scopes(client, &table_names)?;
    let mut affected_scopes = Vec::new();
    let mut undeclared = false;
    for stage in &stages {
        match &stage.declared_affected_scopes {
            Some(declared) => affected_scopes.extend(declared.iter().cloned()),
            None => undeclared = true,
        }
    }
    if undeclared {
        affected_scopes.extend(changed_scopes.iter().cloned());
    }
    affected_scopes.sort_by(|left, right| left.as_bytes().cmp(right.as_bytes()));
    affected_scopes.dedup();
    if affected_scopes.is_empty() {
        return Err("membership activation requires exact affected scopes".to_string());
    }
    if changed_scopes
        .iter()
        .any(|scope| !affected_scopes.contains(scope))
    {
        return Err("declared affected scopes omit a changed scope".to_string());
    }
    install_staged_edges(client, &table_names, evaluation_generation)?;
    advance_affected_generations(client, &affected_scopes, Some(last_stage))?;

    for stage in &stages {
        let (mut record_count, mut edge_count) = (0i64, 0i64);
        for relation_id in &stage.target_relation_ids {
            let (records, edges) = counts.get(relation_id).copied().unwrap_or((0, 0));
            record_count = record_count
                .checked_add(records)
                .ok_or_else(|| "membership activation record count overflowed".to_string())?;
            edge_count = edge_count
                .checked_add(edges)
                .ok_or_else(|| "membership activation edge count overflowed".to_string())?;
        }
        let updated = client
            .update(
                "UPDATE synchro.sync_registry_membership_stages
                 SET state = 'activated', stream_generation = $2,
                     activation_commit_lsn = $3::pg_lsn,
                     activation_end_lsn = $4::pg_lsn,
                     staged_record_count = $5, staged_edge_count = $6,
                     affected_scopes = $7::text[], verified = true,
                     activated_at = now()
                 WHERE registry_generation = $1 AND state = 'pending'",
                None,
                &[
                    stage.generation.into(),
                    stream_generation.into(),
                    activation_commit_lsn.into(),
                    activation_end_lsn.into(),
                    record_count.into(),
                    edge_count.into(),
                    affected_scopes.clone().into(),
                ],
            )
            .map_err(|error| format!("recording membership activation: {error}"))?
            .len();
        if updated != 1 {
            return Err("membership activation stage changed".to_string());
        }
    }
    drop_staging_table(client)
}

/// Record the membership before the transaction of the changed rows of the
/// staged tables. A row without buckets keeps one row with a null bucket.
fn stage_membership_baseline(
    tables: &[&TableRegistration],
    baseline: &std::collections::HashMap<(String, String), Vec<String>>,
) -> Result<(), String> {
    let mut rows = Vec::new();
    for ((relation_id, record_id), buckets) in baseline {
        let Some(table) = tables
            .iter()
            .find(|table| &table.relation_id == relation_id)
        else {
            continue;
        };
        if buckets.is_empty() {
            rows.push(serde_json::json!({
                "relation_id": relation_id, "table_name": table.table_name,
                "record_id": record_id, "bucket_id": serde_json::Value::Null,
            }));
        }
        for bucket_id in buckets {
            rows.push(serde_json::json!({
                "relation_id": relation_id, "table_name": table.table_name,
                "record_id": record_id, "bucket_id": bucket_id,
            }));
        }
    }
    for batch in rows.chunks(DEFAULT_BACKFILL_BATCH_SIZE as usize) {
        Spi::connect_mut(|client| -> Result<(), String> {
            let inserted = client
                .update(
                    "INSERT INTO pg_temp.synchro_membership_baseline (
                         relation_id, table_name, record_id, bucket_id
                     )
                     SELECT input.relation_id::uuid, input.table_name, input.record_id,
                            input.bucket_id
                     FROM jsonb_to_recordset($1::jsonb) AS input(
                         relation_id text, table_name text, record_id text, bucket_id text
                     )
                     RETURNING record_id",
                    None,
                    &[pgrx::JsonB(serde_json::Value::Array(batch.to_vec())).into()],
                )
                .map_err(|error| format!("staging membership baseline: {error}"))?
                .len();
            if inserted != batch.len() {
                return Err("membership baseline was not staged completely".to_string());
            }
            Ok(())
        })?;
    }
    Ok(())
}

fn load_pending_membership_stage(
    client: &SpiClient<'_>,
    source_generation: i64,
    target_generation: i64,
) -> Result<Option<MembershipStage>, String> {
    let rows = client
        .select(
            "SELECT source_registry_generation, state, affected_scopes,
                    ARRAY(SELECT target::text FROM unnest(target_relation_ids) target
                          ORDER BY target) AS target_relation_ids
             FROM synchro.sync_registry_membership_stages
             WHERE registry_generation = $1",
            None,
            &[target_generation.into()],
        )
        .map_err(|error| format!("loading membership activation stage: {error}"))?;
    let Some(stage) = rows.into_iter().next() else {
        return Ok(None);
    };
    let staged_source = stage
        .get_by_name::<i64, &str>("source_registry_generation")
        .map_err(|error| format!("reading membership activation source: {error}"))?
        .ok_or_else(|| "membership activation source is missing".to_string())?;
    let state = required_text(&stage, "state", "")?;
    let declared_affected_scopes = stage
        .get_by_name::<Vec<String>, &str>("affected_scopes")
        .map_err(|error| format!("reading declared affected scopes: {error}"))?;
    if staged_source != source_generation || state != "pending" {
        return Err("membership activation stage binding is invalid".to_string());
    }
    if let Some(declared) = &declared_affected_scopes {
        if declared.is_empty()
            || declared
                .windows(2)
                .any(|pair| pair[0].as_bytes() >= pair[1].as_bytes())
        {
            return Err("declared affected scopes are invalid".to_string());
        }
    }
    let target_relation_ids = stage
        .get_by_name::<Vec<String>, &str>("target_relation_ids")
        .map_err(|error| format!("reading membership activation targets: {error}"))?
        .filter(|targets| !targets.is_empty())
        .ok_or_else(|| "membership activation targets are incomplete".to_string())?;
    Ok(Some(MembershipStage {
        generation: target_generation,
        target_relation_ids,
        declared_affected_scopes,
    }))
}

#[cfg(feature = "pg_test")]
pub(crate) static DIGEST_MIGRATIONS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

pub(crate) fn migrate_schema_digests(
    client: &mut SpiClient<'_>,
    target_generation: i64,
) -> Result<(), String> {
    #[cfg(feature = "pg_test")]
    DIGEST_MIGRATIONS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);

    if target_generation <= 0 {
        return Err("target registry generation is invalid".to_string());
    }

    // Public readers must observe the child manifest and its migrated digest
    // state from one transaction. This lock order matches projection writers.
    for table in [
        "synchro.sync_captured_projections",
        "synchro.sync_captured_rows",
        "synchro.sync_bucket_edges",
    ] {
        client
            .update(
                &format!("LOCK TABLE {table} IN SHARE ROW EXCLUSIVE MODE"),
                None,
                &[],
            )
            .map_err(|error| format!("locking {table} for schema migration: {error}"))?;
    }

    let target_registry = load_registry_generation_from_client(client, target_generation)
        .map_err(|error| format!("loading target registry for schema migration: {error}"))?;
    let target_schema_hash = crate::pull::schema_hash_for_generation(client, target_generation)?;
    let target_registrations = target_registry
        .iter()
        .filter(|registration| registration.is_synced())
        .map(|registration| (registration.relation_id.as_str(), registration))
        .collect::<std::collections::HashMap<_, _>>();
    retire_removed_schema_rows(client, target_generation)?;
    let mut source_registries = std::collections::HashMap::new();
    source_registries.insert(target_generation, target_registry.clone());
    let mut source_schema_hashes = std::collections::HashMap::new();
    source_schema_hashes.insert(target_generation, target_schema_hash);
    migrate_current_schema_digest_pages(
        target_generation,
        target_schema_hash,
        &target_registrations,
        &mut source_registries,
        &mut source_schema_hashes,
    )?;
    migrate_captured_projection_pages(
        target_generation,
        target_schema_hash,
        &target_registrations,
        &mut source_registries,
        &mut source_schema_hashes,
    )?;

    let invalid = client
        .select(
            "SELECT EXISTS (
                 SELECT 1
                 FROM synchro.sync_bucket_edges edge
                 JOIN synchro.sync_registry target
                   ON target.registry_generation = $1
                  AND target.relation_id = edge.relation_id
                  AND target.registration_kind = 'synced'
                 LEFT JOIN synchro.sync_captured_rows captured
                   ON captured.relation_id = edge.relation_id
                  AND captured.record_id = edge.record_id
                 WHERE edge.table_name <> target.table_name
                    OR captured.record_id IS NULL
                    OR captured.deleted IS DISTINCT FROM false
                    OR captured.registry_generation IS DISTINCT FROM $1
                    OR captured.row_version IS DISTINCT FROM edge.row_version
                    OR captured.checksum IS DISTINCT FROM edge.checksum
             ) AS invalid",
            None,
            &[target_generation.into()],
        )
        .map_err(|error| format!("verifying schema digest migration: {error}"))?
        .first()
        .get_by_name::<bool, &str>("invalid")
        .map_err(|error| format!("reading schema digest verification: {error}"))?
        .unwrap_or(true);
    if invalid {
        return Err("schema digest migration left invalid retained edges".to_string());
    }
    Ok(())
}

fn migrate_current_schema_digest_pages(
    target_generation: i64,
    target_schema_hash: synchro_core::checksum::SchemaHash,
    target_registrations: &std::collections::HashMap<&str, &TableRegistration>,
    source_registries: &mut std::collections::HashMap<i64, Vec<TableRegistration>>,
    source_schema_hashes: &mut std::collections::HashMap<i64, synchro_core::checksum::SchemaHash>,
) -> Result<(), String> {
    let mut first_page = true;
    let mut after_relation_id = String::new();
    let mut after_record_id = String::new();

    run_spi_pages(|client| {
        let records = load_schema_digest_record_page(
            client,
            target_generation,
            first_page,
            &after_relation_id,
            &after_record_id,
        )?;
        if records.is_empty() {
            return Ok(false);
        }
        let last = records
            .last()
            .ok_or_else(|| "schema digest row page is empty".to_string())?;
        after_relation_id.clone_from(&last.relation_id);
        after_record_id.clone_from(&last.record_id);
        first_page = false;

        let mut updates = Vec::with_capacity(records.len());
        for record in records {
            let target = target_registrations
                .get(record.relation_id.as_str())
                .copied()
                .ok_or_else(|| "retained row target registration is missing".to_string())?;
            let (source, source_schema_hash) = source_registration_for_schema_migration(
                client,
                source_registries,
                source_schema_hashes,
                record.registry_generation,
                target_generation,
                &record.relation_id,
            )?;
            let (child_row, child_digest) = migrate_schema_row(
                source,
                target,
                record.row_data.0,
                &record.record_id,
                &record.row_version,
                &record.checksum,
                SchemaMigrationHashes {
                    source: source_schema_hash,
                    target: target_schema_hash,
                },
            )?;
            updates.push(serde_json::json!({
                "relation_id": record.relation_id,
                "record_id": record.record_id,
                "row_data": child_row,
                "checksum_hex": lower_hex(&child_digest),
                "row_version": record.row_version,
                "source_checksum_hex": lower_hex(&record.checksum),
                "source_registry_generation": record.registry_generation,
                "table_name": target.table_name,
            }));
        }
        update_schema_digest_rows_and_edges(client, target_generation, &updates)?;
        Ok(true)
    })
}

fn migrate_captured_projection_pages(
    target_generation: i64,
    target_schema_hash: synchro_core::checksum::SchemaHash,
    target_registrations: &std::collections::HashMap<&str, &TableRegistration>,
    source_registries: &mut std::collections::HashMap<i64, Vec<TableRegistration>>,
    source_schema_hashes: &mut std::collections::HashMap<i64, synchro_core::checksum::SchemaHash>,
) -> Result<(), String> {
    let mut first_page = true;
    let mut after_stream_generation = String::new();
    let mut after_commit_lsn = String::new();
    let mut after_event_ordinal = 0i64;
    let mut after_relation_id = String::new();
    let mut after_image_kind = String::new();
    let mut after_record_id = String::new();

    run_spi_pages(|client| {
        let projections = load_captured_projection_page(
            client,
            target_generation,
            first_page,
            &after_stream_generation,
            &after_commit_lsn,
            after_event_ordinal,
            &after_relation_id,
            &after_image_kind,
            &after_record_id,
        )?;
        if projections.is_empty() {
            return Ok(false);
        }
        let last = projections
            .last()
            .ok_or_else(|| "schema digest projection page is empty".to_string())?;
        after_stream_generation.clone_from(&last.stream_generation);
        after_commit_lsn.clone_from(&last.commit_lsn);
        after_event_ordinal = last.event_ordinal;
        after_relation_id.clone_from(&last.relation_id);
        after_image_kind.clone_from(&last.image_kind);
        after_record_id.clone_from(&last.record_id);
        first_page = false;

        let mut updates = Vec::with_capacity(projections.len());
        for projection in projections {
            let target = target_registrations
                .get(projection.relation_id.as_str())
                .copied()
                .ok_or_else(|| "retained projection target registration is missing".to_string())?;
            let (source, source_schema_hash) = source_registration_for_schema_migration(
                client,
                source_registries,
                source_schema_hashes,
                projection.registry_generation,
                target_generation,
                &projection.relation_id,
            )?;
            let (child_row, child_digest) = migrate_schema_row(
                source,
                target,
                projection.row_data.0,
                &projection.record_id,
                &projection.row_version,
                &projection.checksum,
                SchemaMigrationHashes {
                    source: source_schema_hash,
                    target: target_schema_hash,
                },
            )?;
            updates.push(serde_json::json!({
                "stream_generation": projection.stream_generation,
                "commit_lsn": projection.commit_lsn,
                "event_ordinal": projection.event_ordinal,
                "relation_id": projection.relation_id,
                "image_kind": projection.image_kind,
                "record_id": projection.record_id,
                "row_data": child_row,
                "checksum_hex": lower_hex(&child_digest),
                "row_version": projection.row_version,
                "source_checksum_hex": lower_hex(&projection.checksum),
                "source_registry_generation": projection.registry_generation,
            }));
        }
        update_captured_projections(client, target_generation, &updates)?;
        Ok(true)
    })
}

fn load_schema_digest_record_page(
    client: &SpiClient<'_>,
    target_generation: i64,
    first_page: bool,
    after_relation_id: &str,
    after_record_id: &str,
) -> Result<Vec<SchemaDigestRecord>, String> {
    let rows = client
        .select(
            "SELECT captured.relation_id::text AS relation_id,
                    captured.record_id, captured.row_data,
                    captured.row_version::text AS row_version,
                    captured.checksum, captured.registry_generation
             FROM synchro.sync_captured_rows captured
             JOIN synchro.sync_registry target
               ON target.registry_generation = $1
               AND target.relation_id = captured.relation_id
               AND target.registration_kind = 'synced'
             WHERE $2 OR (captured.relation_id, captured.record_id) > (NULLIF($3, '')::uuid, $4)
             ORDER BY captured.relation_id, captured.record_id
             LIMIT $5",
            None,
            &[
                target_generation.into(),
                first_page.into(),
                after_relation_id.into(),
                after_record_id.into(),
                DEFAULT_BACKFILL_BATCH_SIZE.into(),
            ],
        )
        .map_err(|error| format!("loading retained schema rows: {error}"))?;
    rows.into_iter()
        .map(|row| {
            Ok(SchemaDigestRecord {
                relation_id: required_text(&row, "relation_id", "")?,
                record_id: required_record_id(&row)?,
                row_data: row
                    .get_by_name::<pgrx::JsonB, &str>("row_data")
                    .map_err(|error| format!("reading retained row data: {error}"))?
                    .ok_or_else(|| "retained row data is missing".to_string())?,
                row_version: required_text(&row, "row_version", "")?,
                checksum: required_bytes(&row, "checksum")?,
                registry_generation: row
                    .get_by_name::<i64, &str>("registry_generation")
                    .map_err(|error| format!("reading retained row generation: {error}"))?
                    .filter(|generation| *generation > 0)
                    .ok_or_else(|| "retained row generation is invalid".to_string())?,
            })
        })
        .collect()
}

#[allow(clippy::too_many_arguments)]
fn load_captured_projection_page(
    client: &SpiClient<'_>,
    target_generation: i64,
    first_page: bool,
    after_stream_generation: &str,
    after_commit_lsn: &str,
    after_event_ordinal: i64,
    after_relation_id: &str,
    after_image_kind: &str,
    after_record_id: &str,
) -> Result<Vec<CapturedProjectionRecord>, String> {
    let rows = client
        .select(
            "SELECT projection.stream_generation,
                    projection.commit_lsn::text AS commit_lsn,
                    projection.event_ordinal,
                    projection.relation_id::text AS relation_id,
                    projection.image_kind,
                    projection.record_id,
                    projection.row_data,
                    projection.row_version::text AS row_version,
                    projection.checksum,
                    projection.registry_generation
             FROM synchro.sync_captured_projections projection
             JOIN synchro.sync_registry target
               ON target.registry_generation = $1
               AND target.relation_id = projection.relation_id
               AND target.registration_kind = 'synced'
             WHERE $2 OR (
                 projection.stream_generation,
                 projection.commit_lsn,
                 projection.event_ordinal,
                 projection.relation_id,
                 projection.image_kind,
                 projection.record_id
             ) > ($3, NULLIF($4, '')::pg_lsn, $5, NULLIF($6, '')::uuid, $7, $8)
             ORDER BY projection.stream_generation,
                      projection.commit_lsn,
                      projection.event_ordinal,
                      projection.relation_id,
                      projection.image_kind,
                      projection.record_id
             LIMIT $9",
            None,
            &[
                target_generation.into(),
                first_page.into(),
                after_stream_generation.into(),
                after_commit_lsn.into(),
                after_event_ordinal.into(),
                after_relation_id.into(),
                after_image_kind.into(),
                after_record_id.into(),
                DEFAULT_BACKFILL_BATCH_SIZE.into(),
            ],
        )
        .map_err(|error| format!("loading retained schema projections: {error}"))?;
    rows.into_iter()
        .map(|row| {
            Ok(CapturedProjectionRecord {
                stream_generation: required_text(&row, "stream_generation", "")?,
                commit_lsn: required_text(&row, "commit_lsn", "")?,
                event_ordinal: row
                    .get_by_name::<i64, &str>("event_ordinal")
                    .map_err(|error| format!("reading retained projection ordinal: {error}"))?
                    .filter(|ordinal| *ordinal >= 0)
                    .ok_or_else(|| "retained projection ordinal is invalid".to_string())?,
                relation_id: required_text(&row, "relation_id", "")?,
                image_kind: required_text(&row, "image_kind", "")?,
                record_id: required_record_id(&row)?,
                row_data: row
                    .get_by_name::<pgrx::JsonB, &str>("row_data")
                    .map_err(|error| format!("reading retained projection row data: {error}"))?
                    .ok_or_else(|| "retained projection row data is missing".to_string())?,
                row_version: required_text(&row, "row_version", "")?,
                checksum: required_bytes(&row, "checksum")?,
                registry_generation: row
                    .get_by_name::<i64, &str>("registry_generation")
                    .map_err(|error| format!("reading retained projection generation: {error}"))?
                    .filter(|generation| *generation > 0)
                    .ok_or_else(|| "retained projection generation is invalid".to_string())?,
            })
        })
        .collect()
}

fn source_registration_for_schema_migration<'a>(
    client: &SpiClient<'_>,
    source_registries: &'a mut std::collections::HashMap<i64, Vec<TableRegistration>>,
    source_schema_hashes: &mut std::collections::HashMap<i64, synchro_core::checksum::SchemaHash>,
    source_generation: i64,
    target_generation: i64,
    relation_id: &str,
) -> Result<(&'a TableRegistration, synchro_core::checksum::SchemaHash), String> {
    if let std::collections::hash_map::Entry::Vacant(entry) =
        source_registries.entry(source_generation)
    {
        let registry =
            load_registry_generation_for_activation(client, source_generation, target_generation)
                .map_err(|error| format!("loading source registry for schema migration: {error}"))?;
        entry.insert(registry);
    }
    if let std::collections::hash_map::Entry::Vacant(entry) =
        source_schema_hashes.entry(source_generation)
    {
        let schema_hash = crate::pull::schema_hash_for_generation(client, source_generation)?;
        entry.insert(schema_hash);
    }
    let source = source_registries
        .get(&source_generation)
        .and_then(|registry| {
            registry
                .iter()
                .find(|table| table.relation_id == relation_id && table.is_synced())
        })
        .ok_or_else(|| "retained schema source registration is missing".to_string())?;
    let schema_hash = source_schema_hashes
        .get(&source_generation)
        .copied()
        .ok_or_else(|| "retained schema source hash is missing".to_string())?;
    Ok((source, schema_hash))
}

fn update_schema_digest_rows_and_edges(
    client: &mut SpiClient<'_>,
    target_generation: i64,
    updates: &[serde_json::Value],
) -> Result<(), String> {
    for batch in jsonb_batches(updates, DEFAULT_BACKFILL_BATCH_SIZE as usize, |row| row)? {
        let (metadata, payloads) = jsonb_payload_parameters(batch, "row_data")?;
        let expected = i64::try_from(batch.len())
            .map_err(|_| "schema digest row batch is out of range".to_string())?;
        let migrated = client
            .update(
                "WITH input AS (
                 SELECT relation_id, record_id, payload_index, checksum_hex, row_version,
                        source_checksum_hex, source_registry_generation, table_name
                 FROM jsonb_to_recordset($1::jsonb) AS input(
                     relation_id text, record_id text, payload_index integer, checksum_hex text,
                     row_version text, source_checksum_hex text,
                     source_registry_generation bigint, table_name text
                 )
             ), migrated AS (
                 UPDATE synchro.sync_captured_rows captured
                 SET row_data = ($3::jsonb[])[input.payload_index],
                     checksum = decode(input.checksum_hex, 'hex'),
                     registry_generation = $2,
                     updated_at = now()
                 FROM input
                 WHERE captured.relation_id = input.relation_id::uuid
                   AND captured.record_id = input.record_id
                   AND captured.checksum = decode(input.source_checksum_hex, 'hex')
                   AND captured.row_version = input.row_version::uuid
                   AND captured.registry_generation = input.source_registry_generation
                 RETURNING captured.record_id
             ), edges AS (
                 UPDATE synchro.sync_bucket_edges edge
                 SET checksum = decode(input.checksum_hex, 'hex'), updated_at = now()
                 FROM input
                 WHERE edge.relation_id = input.relation_id::uuid
                   AND edge.table_name = input.table_name
                   AND edge.record_id = input.record_id
                   AND edge.checksum = decode(input.source_checksum_hex, 'hex')
                   AND edge.row_version = input.row_version::uuid
                 RETURNING edge.record_id
             )
             SELECT count(*)::bigint AS migrated FROM migrated",
                None,
                &[metadata.into(), target_generation.into(), payloads.into()],
            )
            .map_err(|error| format!("migrating retained schema row batch: {error}"))?
            .first()
            .get_by_name::<i64, &str>("migrated")
            .map_err(|error| format!("reading retained schema row batch count: {error}"))?
            .ok_or_else(|| "retained schema row batch count is missing".to_string())?;
        if migrated != expected {
            return Err("retained row changed during schema migration".to_string());
        }
    }
    Ok(())
}

fn update_captured_projections(
    client: &mut SpiClient<'_>,
    target_generation: i64,
    updates: &[serde_json::Value],
) -> Result<(), String> {
    for batch in jsonb_batches(updates, DEFAULT_BACKFILL_BATCH_SIZE as usize, |row| row)? {
        let (metadata, payloads) = jsonb_payload_parameters(batch, "row_data")?;
        let updated = client
            .update(
                "WITH input AS (
                 SELECT stream_generation, commit_lsn, event_ordinal, relation_id,
                        image_kind, record_id, payload_index, checksum_hex, row_version,
                        source_checksum_hex, source_registry_generation
                 FROM jsonb_to_recordset($1::jsonb) AS input(
                     stream_generation text, commit_lsn text, event_ordinal bigint,
                     relation_id text, image_kind text, record_id text, payload_index integer,
                     checksum_hex text, row_version text, source_checksum_hex text,
                     source_registry_generation bigint
                 )
             ), migrated AS (
                 UPDATE synchro.sync_captured_projections projection
                 SET row_data = ($3::jsonb[])[input.payload_index],
                     checksum = decode(input.checksum_hex, 'hex'),
                     registry_generation = $2
                 FROM input
                 WHERE projection.stream_generation = input.stream_generation
                   AND projection.commit_lsn = input.commit_lsn::pg_lsn
                   AND projection.event_ordinal = input.event_ordinal
                   AND projection.relation_id = input.relation_id::uuid
                   AND projection.image_kind = input.image_kind
                   AND projection.record_id = input.record_id
                   AND projection.row_version = input.row_version::uuid
                   AND projection.checksum = decode(input.source_checksum_hex, 'hex')
                   AND projection.registry_generation = input.source_registry_generation
                 RETURNING 1
             )
             SELECT count(*)::bigint AS migrated FROM migrated",
                None,
                &[metadata.into(), target_generation.into(), payloads.into()],
            )
            .map_err(|error| format!("migrating retained schema projection batch: {error}"))?
            .first()
            .get_by_name::<i64, &str>("migrated")
            .map_err(|error| format!("reading retained projection batch count: {error}"))?
            .ok_or_else(|| "retained projection batch count is missing".to_string())?;
        if updated != batch.len() as i64 {
            return Err("retained projection changed during schema migration".to_string());
        }
    }
    Ok(())
}

fn retire_removed_schema_rows(
    client: &mut SpiClient<'_>,
    target_generation: i64,
) -> Result<(), String> {
    client
        .update(
            "DELETE FROM synchro.sync_bucket_edges edge
             WHERE NOT EXISTS (
                 SELECT 1
                 FROM synchro.sync_registry target
                 WHERE target.registry_generation = $1
                   AND target.relation_id = edge.relation_id
                   AND target.registration_kind = 'synced'
             )",
            None,
            &[target_generation.into()],
        )
        .map_err(|error| format!("retiring removed schema edges: {error}"))?;
    client
        .update(
            "DELETE FROM synchro.sync_captured_rows captured
             WHERE NOT EXISTS (
                 SELECT 1
                 FROM synchro.sync_registry target
                 WHERE target.registry_generation = $1
                   AND target.relation_id = captured.relation_id
                   AND target.registration_kind = 'synced'
             )",
            None,
            &[target_generation.into()],
        )
        .map_err(|error| format!("retiring removed schema rows: {error}"))?;
    Ok(())
}

fn migrate_schema_row(
    source: &TableRegistration,
    target: &TableRegistration,
    mut row_data: serde_json::Value,
    record_id: &str,
    row_version: &str,
    checksum: &[u8],
    schema_hashes: SchemaMigrationHashes,
) -> Result<(serde_json::Value, Vec<u8>), String> {
    if source.table_id != target.table_id
        || source.primary_key_field_id != target.primary_key_field_id
        || typed_primary_key_bytes(source, record_id)?
            != typed_primary_key_bytes(target, record_id)?
    {
        return Err("schema migration changed row identity".to_string());
    }

    let source_digest = synced_row_digest_with_schema_hash(
        source,
        &row_data,
        record_id,
        row_version,
        schema_hashes.source,
    )?;
    if source_digest.as_bytes() != checksum {
        return Err("retained row source checksum does not match".to_string());
    }

    canonicalize_synced_row_data(source, &mut row_data)?;
    let child_fields = row_data
        .as_object_mut()
        .ok_or_else(|| "retained row is not an object".to_string())?;
    child_fields.retain(|field_id, _| {
        target
            .fields
            .iter()
            .any(|field| field.field_id == field_id.as_str())
    });
    for field in &target.fields {
        if child_fields.contains_key(&field.field_id) {
            continue;
        }
        if source
            .fields
            .iter()
            .any(|source_field| source_field.field_id == field.field_id)
            || !field.nullable
        {
            return Err("child schema row omits a retained field".to_string());
        }
        child_fields.insert(field.field_id.clone(), serde_json::Value::Null);
    }
    let child_digest = synced_row_digest_with_schema_hash(
        target,
        &row_data,
        record_id,
        row_version,
        schema_hashes.target,
    )?;
    Ok((row_data, child_digest.as_bytes().to_vec()))
}

fn lock_backfill_state(client: &mut SpiClient<'_>) -> Result<(), String> {
    client
        .update(
            "SELECT pg_catalog.pg_advisory_xact_lock($1::bigint)",
            None,
            &[crate::WAL_WORKER_GATE_LOCK_KEY.into()],
        )
        .map_err(|error| format!("locking WAL worker for membership backfill: {error}"))?;
    client
        .update(
            "SELECT 1 FROM synchro.sync_wal_progress WHERE singleton FOR UPDATE",
            None,
            &[],
        )
        .map_err(|error| format!("locking materialization progress row: {error}"))?;
    client
        .update(
            "LOCK TABLE synchro.sync_wal_progress IN SHARE ROW EXCLUSIVE MODE",
            None,
            &[],
        )
        .map_err(|error| format!("locking materialization progress table: {error}"))?;
    acquire_backfill_lock(client)?;
    // Progress serializes the worker and blocks new pulls before these locks.
    for table in [
        "synchro.sync_captured_projections",
        "synchro.sync_captured_rows",
        "synchro.sync_bucket_edges",
        "synchro.sync_scope_state",
        "synchro.sync_client_checkpoints",
    ] {
        client
            .update(
                &format!("LOCK TABLE {table} IN SHARE ROW EXCLUSIVE MODE"),
                None,
                &[],
            )
            .map_err(|error| format!("locking {table}: {error}"))?;
    }
    Ok(())
}

fn acquire_backfill_lock(client: &mut SpiClient<'_>) -> Result<(), String> {
    client
        .update(
            "SELECT pg_catalog.pg_advisory_xact_lock($1::bigint)",
            None,
            &[crate::MEMBERSHIP_BACKFILL_LOCK_KEY.into()],
        )
        .map_err(|error| format!("locking membership backfill operation: {error}"))?;
    Ok(())
}

/// Creates a new edge stage and membership baseline for one staging operation.
/// The operation drops both before it succeeds. A relation that already has a
/// stage name can belong to the caller, so creation then fails instead of
/// using it.
fn create_staging_table(client: &mut SpiClient<'_>) -> Result<(), String> {
    client
        .update(
            "CREATE TEMP TABLE synchro_backfill_edges (
                 relation_id UUID NOT NULL,
                 table_name TEXT NOT NULL,
                 record_id TEXT NOT NULL,
                 bucket_id TEXT NOT NULL,
                 checksum BYTEA NOT NULL CHECK (octet_length(checksum) = 32),
                 row_version UUID NOT NULL,
                 PRIMARY KEY (table_name, record_id, bucket_id)
             ) ON COMMIT DROP",
            None,
            &[],
        )
        .map_err(|error| format!("creating temporary edge table: {error}"))?;
    client
        .update(
            "CREATE TEMP TABLE synchro_membership_baseline (
                 relation_id UUID NOT NULL,
                 table_name TEXT NOT NULL,
                 record_id TEXT NOT NULL,
                 bucket_id TEXT
             ) ON COMMIT DROP",
            None,
            &[],
        )
        .map_err(|error| format!("creating temporary membership baseline: {error}"))?;
    Ok(())
}

fn drop_staging_table(client: &mut SpiClient<'_>) -> Result<(), String> {
    client
        .update(
            "DROP TABLE pg_temp.synchro_backfill_edges, pg_temp.synchro_membership_baseline",
            None,
            &[],
        )
        .map_err(|error| format!("dropping temporary edge table: {error}"))?;
    Ok(())
}

fn validate_existing_edges(
    client: &SpiClient<'_>,
    tables: &[&TableRegistration],
) -> Result<(), String> {
    let names: Vec<String> = tables
        .iter()
        .map(|table| table.table_name.clone())
        .collect();
    let rows = client
        .select(
            "SELECT edge.table_name,
                    edge.relation_id::text AS relation_id,
                    edge.checksum,
                    captured.record_id AS captured_record_id,
                    captured.deleted,
                    captured.checksum AS captured_checksum
             FROM synchro.sync_bucket_edges edge
             LEFT JOIN synchro.sync_captured_rows captured
               ON captured.relation_id = edge.relation_id
              AND captured.record_id = edge.record_id
             WHERE edge.table_name = ANY($1)",
            None,
            &[names.into()],
        )
        .map_err(|error| format!("querying existing edges: {error}"))?;

    for row in rows {
        let table_name = required_text(&row, "table_name", "")?;
        let table = tables
            .iter()
            .find(|table| table.table_name == table_name)
            .ok_or_else(|| format!("edge references unknown table {table_name:?}"))?;
        let relation_id = required_text(&row, "relation_id", "")?;
        if relation_id != table.relation_id {
            return Err(format!(
                "edge for {table_name:?} has relation identity {relation_id:?}"
            ));
        }
        let edge_checksum = required_bytes(&row, "checksum")?;
        if edge_checksum.len() != 32 {
            return Err(format!("edge for {table_name:?} has an invalid checksum"));
        }
    }
    Ok(())
}

fn stage_table_edges(
    table: &TableRegistration,
    batch_size: i64,
) -> Result<(i64, i64, i64), String> {
    if batch_size <= 0 {
        return Err("backfill batch size must be positive".to_string());
    }

    let mut last_record_id: Option<String> = None;
    let mut record_count = 0i64;
    let mut edge_count = 0i64;
    let mut batch_count = 0i64;
    let mut cached_schema_hash = None;

    run_spi_pages(|client| {
        let rows = client
            .select(
                "SELECT record_id, row_data, row_version::text AS row_version,
                        checksum
                 FROM synchro.sync_captured_rows
                 WHERE relation_id = $1::uuid
                   AND NOT deleted
                   AND ($2::text IS NULL OR record_id > $2)
                 ORDER BY record_id
                 LIMIT $3",
                None,
                &[
                    table.relation_id.as_str().into(),
                    last_record_id.as_deref().into(),
                    batch_size.into(),
                ],
            )
            .map_err(|error| format!("querying captured rows: {error}"))?;
        if rows.is_empty() {
            return Ok(false);
        }
        batch_count = batch_count
            .checked_add(1)
            .ok_or_else(|| "membership backfill batch count overflowed".to_string())?;

        let mut records = Vec::with_capacity(rows.len());
        for row in rows {
            records.push(CapturedRecord {
                record_id: required_record_id(&row)?,
                row_data: row
                    .get_by_name::<pgrx::JsonB, &str>("row_data")
                    .map_err(|error| format!("reading captured row data: {error}"))?
                    .ok_or_else(|| "captured row data is missing".to_string())?,
                row_version: row
                    .get_by_name::<String, &str>("row_version")
                    .map_err(|error| format!("reading captured row version: {error}"))?
                    .filter(|version| !version.is_empty())
                    .ok_or_else(|| "captured row version is missing".to_string())?,
                checksum: required_bytes(&row, "checksum")?,
            });
        }

        let schema_hash = match cached_schema_hash {
            Some(schema_hash) => schema_hash,
            None => {
                let loaded =
                    crate::pull::schema_hash_for_generation(client, table.registry_generation)?;
                cached_schema_hash = Some(loaded);
                loaded
            }
        };
        let mut computed_digests = std::collections::HashMap::with_capacity(records.len());
        for record in &records {
            if record.checksum.len() != 32 {
                return Err(format!(
                    "captured row {}.{} has an invalid checksum",
                    table.table_name, record.record_id
                ));
            }
            let computed = synced_row_digest_with_schema_hash(
                table,
                &record.row_data.0,
                &record.record_id,
                &record.row_version,
                schema_hash,
            )
            .map_err(|error| {
                format!(
                    "computing checksum for {}.{}: {error}",
                    table.table_name, record.record_id
                )
            })?;
            if computed.as_bytes() != record.checksum.as_slice() {
                return Err(format!(
                    "captured row {}.{} checksum does not match row data",
                    table.table_name, record.record_id
                ));
            }
            computed_digests.insert(record.record_id.clone(), computed);
        }

        let record_ids = records
            .iter()
            .map(|record| record.record_id.clone())
            .collect::<Vec<_>>();
        let memberships = resolve_membership_batch(client, table, &record_ids)
            .map_err(|error| format!("resolving membership for {}: {error}", table.table_name))?;
        let mut edge_rows = Vec::new();
        for record in &records {
            let digest = computed_digests
                .get(&record.record_id)
                .ok_or_else(|| "computed membership digest is missing".to_string())?;
            let scopes = memberships
                .get(&record.record_id)
                .ok_or_else(|| "resolved membership is missing a captured row".to_string())?;
            for bucket_id in scopes {
                edge_rows.push(serde_json::json!({
                    "record_id": record.record_id,
                    "bucket_id": bucket_id,
                    "checksum_hex": lower_hex(digest.as_bytes()),
                    "row_version": record.row_version,
                }));
            }
            record_count = record_count
                .checked_add(1)
                .ok_or_else(|| "membership backfill record count overflowed".to_string())?;
        }
        if !edge_rows.is_empty() {
            let expected_edges = edge_rows.len();
            let inserted = client
                .update(
                    "INSERT INTO pg_temp.synchro_backfill_edges (
                         relation_id, table_name, record_id, bucket_id,
                         checksum, row_version
                     )
                     SELECT $2::uuid, $3, input.record_id, input.bucket_id,
                            decode(input.checksum_hex, 'hex'), input.row_version::uuid
                     FROM jsonb_to_recordset($1::jsonb) AS input(
                         record_id text, bucket_id text, checksum_hex text, row_version text
                     )
                     RETURNING record_id",
                    None,
                    &[
                        pgrx::JsonB(serde_json::Value::Array(edge_rows)).into(),
                        table.relation_id.as_str().into(),
                        table.table_name.as_str().into(),
                    ],
                )
                .map_err(|error| {
                    format!("staging membership edges for {}: {error}", table.table_name)
                })?
                .len();
            if inserted != expected_edges {
                return Err("membership backfill did not stage every edge".to_string());
            }
            edge_count =
                edge_count
                    .checked_add(i64::try_from(inserted).map_err(|_| {
                        "membership backfill edge count is out of range".to_string()
                    })?)
                    .ok_or_else(|| "membership backfill edge count overflowed".to_string())?;
        }
        last_record_id = Some(
            records
                .last()
                .ok_or_else(|| "membership backfill batch is empty".to_string())?
                .record_id
                .clone(),
        );
        Ok(true)
    })?;

    Ok((record_count, edge_count, batch_count))
}

pub(crate) fn lower_hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn verify_staging(client: &SpiClient<'_>, tables: &[&TableRegistration]) -> Result<(), String> {
    let names: Vec<String> = tables
        .iter()
        .map(|table| table.table_name.clone())
        .collect();
    let invalid = client
        .select(
            "SELECT EXISTS (
                 SELECT 1
                 FROM pg_temp.synchro_backfill_edges edge
                 LEFT JOIN synchro.sync_captured_rows captured
                   ON captured.relation_id = edge.relation_id
                  AND captured.record_id = edge.record_id
                 WHERE edge.table_name = ANY($1)
                   AND (captured.record_id IS NULL
                        OR captured.deleted
                        OR captured.checksum <> edge.checksum
                        OR captured.row_version <> edge.row_version)
             ) AS invalid",
            None,
            &[names.into()],
        )
        .map_err(|error| format!("querying staged edge verification: {error}"))?
        .first()
        .get_by_name::<bool, &str>("invalid")
        .map_err(|error| format!("reading staged edge verification: {error}"))?
        .unwrap_or(true);
    if invalid {
        return Err(
            "staged membership edge set is incomplete or has a digest mismatch".to_string(),
        );
    }
    Ok(())
}

/// Compare the staged edges with the prior membership. The prior membership of
/// a row in pg_temp.synchro_membership_baseline is its baseline. Every other
/// row keeps its current edges.
fn changed_scopes(client: &SpiClient<'_>, table_names: &[String]) -> Result<Vec<String>, String> {
    let rows = client
        .select(
            "WITH prior AS (
                 SELECT edge.relation_id, edge.table_name, edge.record_id, edge.bucket_id
                 FROM synchro.sync_bucket_edges edge
                 WHERE edge.table_name = ANY($1)
                   AND NOT EXISTS (
                       SELECT 1
                       FROM pg_temp.synchro_membership_baseline baseline
                       WHERE baseline.relation_id = edge.relation_id
                         AND baseline.record_id = edge.record_id
                   )
                 UNION ALL
                 SELECT relation_id, table_name, record_id, bucket_id
                 FROM pg_temp.synchro_membership_baseline
                 WHERE table_name = ANY($1) AND bucket_id IS NOT NULL
             )
             SELECT bucket_id AS scope_id
             FROM (
                 (SELECT relation_id, table_name, record_id, bucket_id FROM prior
                  EXCEPT
                  SELECT relation_id, table_name, record_id, bucket_id
                  FROM pg_temp.synchro_backfill_edges)
                 UNION
                 (SELECT relation_id, table_name, record_id, bucket_id
                  FROM pg_temp.synchro_backfill_edges
                  EXCEPT
                  SELECT relation_id, table_name, record_id, bucket_id FROM prior)
             ) AS changed",
            None,
            &[table_names.to_vec().into()],
        )
        .map_err(|error| format!("querying changed scopes: {error}"))?;
    let mut scopes = Vec::with_capacity(rows.len());
    for row in rows {
        scopes.push(required_text(&row, "scope_id", "")?);
    }
    scopes.sort_by(|left, right| left.as_bytes().cmp(right.as_bytes()));
    scopes.dedup();
    Ok(scopes)
}

fn install_staged_edges(
    client: &mut SpiClient<'_>,
    table_names: &[String],
    registry_generation: i64,
) -> Result<(), String> {
    client
        .update(
            "DELETE FROM synchro.sync_bucket_edges
             WHERE table_name = ANY($1)",
            None,
            &[table_names.to_vec().into()],
        )
        .map_err(|error| format!("removing replaced membership edges: {error}"))?;
    let expected_count = client
        .select(
            "SELECT count(*)::bigint AS total FROM pg_temp.synchro_backfill_edges",
            None,
            &[],
        )
        .map_err(|error| format!("counting staged membership edges: {error}"))?
        .first()
        .get_by_name::<i64, &str>("total")
        .map_err(|error| format!("reading staged membership edge count: {error}"))?
        .unwrap_or(0);
    let inserted = client
        .update(
            "INSERT INTO synchro.sync_bucket_edges (
                 relation_id, table_name, record_id, bucket_id,
                 checksum, row_version, updated_at, row_identity
             )
             SELECT edge.relation_id, edge.table_name, edge.record_id, edge.bucket_id,
                    edge.checksum, edge.row_version, now(),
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
             FROM pg_temp.synchro_backfill_edges edge
             JOIN synchro.sync_registry reg
               ON reg.registry_generation = $1
              AND reg.relation_id = edge.relation_id
              AND reg.registration_kind = 'synced'
             JOIN synchro.sync_registry_fields pk_field
               ON pk_field.registry_generation = reg.registry_generation
              AND pk_field.relation_id = reg.relation_id
              AND pk_field.field_id = reg.primary_key_field_id
             WHERE pk_field.portable_type IN ('string', 'int', 'int64')",
            None,
            &[registry_generation.into()],
        )
        .map_err(|error| format!("installing replacement membership edges: {error}"))?
        .len();
    if inserted as i64 != expected_count {
        return Err(
            "installing replacement membership edges failed: missing registry metadata for row_identity"
                .to_string(),
        );
    }
    Ok(())
}

fn advance_affected_generations(
    client: &mut SpiClient<'_>,
    affected_scopes: &[String],
    activation_generation: Option<i64>,
) -> Result<(), String> {
    if affected_scopes.is_empty() {
        return Ok(());
    }
    client
        .update(
            "INSERT INTO synchro.sync_scope_state (scope_id, stream_generation)
             SELECT scope_id, runtime.stream_generation
             FROM unnest($1::text[]) AS scope(scope_id)
             CROSS JOIN synchro.sync_runtime_state runtime
             WHERE runtime.singleton = true
             ON CONFLICT (scope_id) DO NOTHING",
            None,
            &[affected_scopes.to_vec().into()],
        )
        .map_err(|error| format!("creating affected scope state: {error}"))?;
    let updated = client
        .update(
            "UPDATE synchro.sync_scope_state
             SET membership_generation = membership_generation + 1,
                 updated_at = now()
             WHERE scope_id = ANY($1)
             RETURNING scope_id",
            None,
            &[affected_scopes.to_vec().into()],
        )
        .map_err(|error| format!("installing replacement membership edges: {error}"))?;
    if updated.len() != affected_scopes.len() {
        return Err("not every affected scope has generation state".to_string());
    }

    // A checkpoint stores a stream position without a membership binding.
    // Retaining it after a membership replacement could skip the rebuilt set.
    client
        .update(
            "DELETE FROM synchro.sync_client_checkpoints
             WHERE bucket_id = ANY($1)",
            None,
            &[affected_scopes.to_vec().into()],
        )
        .map_err(|error| format!("invalidating affected checkpoints: {error}"))?;
    if let Some(generation) = activation_generation {
        client
            .update(
                "SELECT set_config(
                     'synchro.membership_activation_generation', $1, true
                 )",
                None,
                &[generation.to_string().as_str().into()],
            )
            .map_err(|error| format!("authorizing rebuild invalidation: {error}"))?;
        client
            .update(
                "DELETE FROM synchro.sync_rebuild_pages page
                 USING synchro.sync_rebuild_sessions session
                 WHERE page.session_id = session.session_id
                   AND session.scope_id = ANY($1)",
                None,
                &[affected_scopes.to_vec().into()],
            )
            .map_err(|error| format!("invalidating affected rebuild pages: {error}"))?;
        client
            .update(
                "DELETE FROM synchro.sync_rebuild_chunks chunk
                 USING synchro.sync_rebuild_sessions session
                 WHERE chunk.session_id = session.session_id
                   AND session.scope_id = ANY($1)",
                None,
                &[affected_scopes.to_vec().into()],
            )
            .map_err(|error| format!("invalidating affected rebuild chunks: {error}"))?;
        client
            .update(
                "DELETE FROM synchro.sync_rebuild_staged_rows staged
                 USING synchro.sync_rebuild_sessions session
                 WHERE staged.session_id = session.session_id
                   AND session.scope_id = ANY($1)",
                None,
                &[affected_scopes.to_vec().into()],
            )
            .map_err(|error| format!("invalidating affected rebuild rows: {error}"))?;
        client
            .update(
                "DELETE FROM synchro.sync_rebuild_sessions
                 WHERE scope_id = ANY($1)",
                None,
                &[affected_scopes.to_vec().into()],
            )
            .map_err(|error| format!("invalidating affected rebuild sessions: {error}"))?;
    }
    Ok(())
}

pub(crate) fn invalidate_affected_membership_generation(
    client: &mut SpiClient<'_>,
    affected_scopes: &[String],
    activation_generation: i64,
) -> Result<(), String> {
    if activation_generation <= 0 {
        return Err("projection bootstrap registry generation is invalid".to_string());
    }
    advance_affected_generations(client, affected_scopes, Some(activation_generation))
}

fn load_materialization_boundary(client: &SpiClient<'_>) -> Result<serde_json::Value, String> {
    let row = client
        .select(
            "SELECT stream_generation,
                    materialized_end_lsn::text AS materialized_end_lsn
             FROM synchro.sync_wal_progress
             WHERE singleton = true",
            None,
            &[],
        )
        .map_err(|error| format!("loading materialization boundary: {error}"))?
        .first();
    let stream_generation = required_table_text(&row, "stream_generation")?;
    let commit_lsn = row
        .get_by_name::<String, &str>("materialized_end_lsn")
        .map_err(|error| format!("reading materialization boundary: {error}"))?;
    Ok(serde_json::json!({
        "stream_generation": stream_generation,
        "kind": if commit_lsn.is_some() { "transaction_end" } else { "generation_start" },
        "commit_lsn": commit_lsn,
    }))
}

fn required_table_text(row: &pgrx::spi::SpiTupleTable<'_>, column: &str) -> Result<String, String> {
    row.get_by_name::<String, &str>(column)
        .map_err(|error| format!("reading {column}: {error}"))?
        .filter(|value| !value.is_empty())
        .ok_or_else(|| format!("{column} is missing"))
}

fn required_bytes(row: &pgrx::spi::SpiHeapTupleData<'_>, column: &str) -> Result<Vec<u8>, String> {
    row.get_by_name::<Vec<u8>, &str>(column)
        .map_err(|error| format!("reading {column}: {error}"))?
        .ok_or_else(|| format!("{column} is missing"))
}
