use pgrx::prelude::*;
use pgrx::spi::SpiClient;
use synchro_core::change::ChangeOperation;
use synchro_core::checksum::{
    normalize_and_digest_row, row_identity, row_identity_from_value, CanonicalField,
    CanonicalTable, ChecksumObject, FieldSpec, PortableType, SchemaHash, ScopeDigestEntry,
    Sha256Digest,
};
use synchro_core::contract::{
    ChangeRecord, Operation, ProtocolErrorCode, PullRequest, PullResponse,
};
use synchro_core::limits::MAX_PULL_LIMIT;

use crate::client::{
    acquire_client_identity_lock, build_scope_delta, protocol_error_response, validate_schema_ref,
};
use crate::cursor_token::{
    issue_scope_cursor, parse_scope_cursor, ParsedScopeCursor, ScopeCursorContext,
};
use crate::registry::qualified_relation_name;
use crate::registry::TableRegistration;
use crate::spi_helpers::decode_digest;
use crate::stream_position::{StreamBoundary, StreamPosition};

/// Pull scoped changes for a client using per-scope cursors.
#[pg_extern(name = "synchro_pull")]
fn synchro_pull_contract(p_user_id: &str, p_request: pgrx::JsonB) -> pgrx::JsonB {
    if p_user_id.is_empty() {
        return protocol_error_response(
            ProtocolErrorCode::AuthRequired,
            "authentication is required",
            false,
        );
    }

    // Parser errors can quote submitted values, so the response keeps only the class.
    let request: PullRequest = match serde_json::from_value(p_request.0) {
        Ok(request) => request,
        Err(_) => {
            return protocol_error_response(
                ProtocolErrorCode::InvalidRequest,
                "invalid pull request",
                false,
            );
        }
    };

    if let Err(error) = request.validate() {
        return protocol_error_response(
            ProtocolErrorCode::InvalidRequest,
            format!("invalid pull request: {error}"),
            false,
        );
    }
    if request.limit > i64::from(MAX_PULL_LIMIT) {
        return protocol_error_response(
            ProtocolErrorCode::InvalidRequest,
            format!("pull limit exceeds maximum {MAX_PULL_LIMIT}"),
            false,
        );
    }
    let limit = request.limit as usize;

    Spi::connect_mut(|client| {
        let _ = client.update(
            "SELECT set_config('app.user_id', $1, true)",
            None,
            &[p_user_id.into()],
        );

        crate::registry::acquire_registry_read_lock(client)
            .unwrap_or_else(|error| pgrx::error!("locking active registry: {}", error));
        acquire_client_identity_lock(client, p_user_id, &request.client_id);

        let client_state =
            match crate::client::load_client_connect_state(client, p_user_id, &request.client_id) {
                Ok(state) => state,
                Err(err_json) => return err_json,
            };
        if request.client_generation != client_state.client_generation {
            return crate::client::client_generation_expired_response(
                client_state.client_generation,
            );
        }
        if let Err(error) = validate_schema_ref(client, &request.schema) {
            return error;
        }
        if request.scope_set_version > client_state.scope_set_version {
            return protocol_error_response(
                ProtocolErrorCode::InvalidRequest,
                "scope_set_version is ahead of the server",
                false,
            );
        }
        if !crate::client::scopes_were_assigned(
            client,
            p_user_id,
            &request.client_id,
            request.client_generation,
            request.scopes.keys(),
        ) {
            return protocol_error_response(
                ProtocolErrorCode::InvalidRequest,
                "pull contains an unknown scope",
                false,
            );
        }
        let mut locked_scopes: Vec<String> =
            crate::client::load_authoritative_scopes(client, p_user_id)
                .into_iter()
                .filter(|scope_id| request.scopes.contains_key(scope_id.as_str()))
                .collect();
        locked_scopes.sort_by(|left, right| left.as_bytes().cmp(right.as_bytes()));
        locked_scopes.dedup();
        if let Err(error) = lock_scope_states(client, &locked_scopes) {
            return protocol_error_response(ProtocolErrorCode::SyncIntegrityFailure, error, false);
        }

        // Pin one MVCC snapshot after acquiring registry, client, and sorted
        // scope locks, then re-evaluate authoritative scopes under that exact
        // snapshot. If a concurrent assignment added a newly authorized scope
        // not already in the locked set, fail with retryable TemporaryUnavailable
        // rather than acquiring additional locks out of canonical order.
        let snapshot = crate::read_snapshot::PinnedReadSnapshot::capture(client);
        let server_scopes =
            crate::client::load_authoritative_scopes_snapshot(client, &snapshot, p_user_id);
        let active_scopes: Vec<String> = server_scopes
            .iter()
            .filter(|scope_id: &&String| request.scopes.contains_key(scope_id.as_str()))
            .cloned()
            .collect();
        if !active_scopes.iter().all(|scope_id| {
            locked_scopes
                .binary_search_by(|s| s.as_bytes().cmp(scope_id.as_bytes()))
                .is_ok()
        }) {
            snapshot.release();
            return protocol_error_response(
                ProtocolErrorCode::TemporaryUnavailable,
                "authoritative scope assignment changed concurrently",
                true,
            );
        }
        let scope_set_version = crate::client::next_scope_set_version(
            &client_state.bucket_subs,
            client_state.scope_set_version,
            &server_scopes,
        );
        let scope_updates = build_scope_delta(&request.scopes, &server_scopes);
        let active_scopes_before_update = request.scopes.keys().cloned().collect();
        let boundary = match crate::stream_position::load_materialized_boundary_snapshot(&snapshot)
        {
            Ok(boundary) => boundary,
            Err(error) => {
                snapshot.release();
                return protocol_error_response(
                    ProtocolErrorCode::SyncIntegrityFailure,
                    error,
                    false,
                );
            }
        };
        if client_has_pending_fence_snapshot(&snapshot, p_user_id, &request.client_id) {
            snapshot.release();
            return protocol_error_response(
                ProtocolErrorCode::CapturePending,
                "accepted writes are pending capture",
                true,
            );
        }

        let (scope_positions, parsed_stale_scopes) =
            match parse_scope_positions(client, p_user_id, &request, &active_scopes, &boundary) {
                Ok(cursors) => cursors,
                Err(err_json) => {
                    snapshot.release();
                    return err_json;
                }
            };
        let mut stale_scopes = scope_updates
            .add
            .iter()
            .map(|scope| scope.id.clone())
            .chain(parsed_stale_scopes)
            .collect::<Vec<_>>();
        stale_scopes.sort_by(|left, right| left.as_bytes().cmp(right.as_bytes()));
        stale_scopes.dedup();
        let stale_lookup: std::collections::HashSet<&str> = stale_scopes
            .iter()
            .map(|scope_id| scope_id.as_str())
            .collect();
        let current_scopes: Vec<String> = active_scopes
            .iter()
            .filter(|scope_id| !stale_lookup.contains(scope_id.as_str()))
            .cloned()
            .collect();

        let registry = load_registry_inner(client);

        if current_scopes.is_empty() {
            let (checksums, cache_fills) = match final_scope_checksums_snapshot(
                &snapshot,
                &registry,
                &request.schema.hash,
                &server_scopes,
                false,
            ) {
                Ok(result) => result,
                Err(error) => {
                    snapshot.release();
                    return protocol_error_response(
                        ProtocolErrorCode::SyncIntegrityFailure,
                        error,
                        false,
                    );
                }
            };
            snapshot.release();
            let response = PullResponse {
                changes: Vec::new(),
                scope_set_version,
                scope_cursors: std::collections::BTreeMap::new(),
                scope_updates,
                rebuild: stale_scopes,
                has_more: false,
                checksums,
            };

            if let Err(err) = response.validate_for_active_scopes(&active_scopes_before_update) {
                pgrx::error!("invalid pull response: {}", err);
            }

            flush_scope_digest_cache_fills(client, &cache_fills);

            if server_scopes != client_state.bucket_subs {
                crate::client::persist_pull_scope_transition(
                    client,
                    p_user_id,
                    &request.client_id,
                    client_state.client_generation,
                    &client_state.bucket_subs,
                    &server_scopes,
                    scope_set_version,
                );
            }

            return pgrx::JsonB(serde_json::to_value(response).unwrap());
        }

        let candidate_page = match query_all_scope_candidates(
            &snapshot,
            &registry,
            &current_scopes,
            &scope_positions,
            &boundary,
            i64::try_from(limit + 1).unwrap_or(i64::MAX),
        ) {
            Ok(page) => page,
            Err(error) => {
                snapshot.release();
                return protocol_error_response(
                    ProtocolErrorCode::SyncIntegrityFailure,
                    error,
                    false,
                );
            }
        };

        let mut merged = candidate_page.candidates;
        merged.sort_by(compare_candidates);
        let has_more = merged.len() > limit;
        merged.truncate(limit);
        let entries = merged
            .iter()
            .map(|candidate| candidate.entry.clone())
            .collect::<Vec<_>>();
        let changes = match build_contract_changes(client, &registry, &entries) {
            Ok(changes) => changes,
            Err(message) => {
                snapshot.release();
                return protocol_error_response(
                    ProtocolErrorCode::SyncIntegrityFailure,
                    message,
                    false,
                );
            }
        };

        let mut selected_by_scope = std::collections::HashMap::<&str, Vec<&PullCandidate>>::new();
        for candidate in &merged {
            selected_by_scope
                .entry(candidate.entry.bucket_id.as_str())
                .or_default()
                .push(candidate);
        }
        let mut scope_cursors = std::collections::BTreeMap::new();
        for scope_id in &current_scopes {
            let selected = selected_by_scope
                .get(scope_id.as_str())
                .map(Vec::as_slice)
                .unwrap_or_default();
            let scope_total = candidate_page
                .scope_totals
                .get(scope_id.as_str())
                .copied()
                .unwrap_or(0);
            let remaining = scope_total > selected.len() as i64;
            let safe_position = if remaining {
                selected.last().map(|candidate| &candidate.entry.position)
            } else {
                Some(&boundary.position)
            };
            if let Some(safe_position) = safe_position {
                let context = ScopeCursorContext::new(
                    p_user_id,
                    &request.client_id,
                    request.client_generation,
                    scope_id,
                    &request.schema.hash,
                )
                .unwrap_or_else(|error| pgrx::error!("building scope cursor context: {error}"));
                let next_cursor = issue_scope_cursor(client, &context, safe_position)
                    .unwrap_or_else(|err| pgrx::error!("issuing scope cursor: {}", err));
                scope_cursors.insert(scope_id.clone(), next_cursor);
            }
        }

        let (checksums, cache_fills) = match final_scope_checksums_snapshot(
            &snapshot,
            &registry,
            &request.schema.hash,
            &server_scopes,
            has_more,
        ) {
            Ok(result) => result,
            Err(error) => {
                snapshot.release();
                return protocol_error_response(
                    ProtocolErrorCode::SyncIntegrityFailure,
                    error,
                    false,
                );
            }
        };
        snapshot.release();

        let response = PullResponse {
            changes,
            scope_set_version,
            scope_cursors,
            scope_updates,
            rebuild: stale_scopes,
            has_more,
            checksums,
        };

        if let Err(err) = response.validate_for_active_scopes(&active_scopes_before_update) {
            pgrx::error!("invalid pull response: {}", err);
        }

        flush_scope_digest_cache_fills(client, &cache_fills);

        if let Err(error) = acknowledge_scope_positions(
            client,
            p_user_id,
            &request.client_id,
            &scope_positions,
            &boundary.stream_generation,
        ) {
            pgrx::error!("acknowledging scope positions: {}", error);
        }

        if server_scopes != client_state.bucket_subs {
            crate::client::persist_pull_scope_transition(
                client,
                p_user_id,
                &request.client_id,
                client_state.client_generation,
                &client_state.bucket_subs,
                &server_scopes,
                scope_set_version,
            );
        }

        pgrx::JsonB(serde_json::to_value(response).unwrap())
    })
}

pub(crate) fn client_has_pending_fence_snapshot(
    snapshot: &crate::read_snapshot::PinnedReadSnapshot<'_>,
    user_id: &str,
    client_id: &str,
) -> bool {
    snapshot
        .select(
            "SELECT EXISTS (
                 SELECT 1
                 FROM sync_write_fences
                 WHERE user_id = $1
                   AND client_id = $2
                   AND mutation_id IS NOT NULL
                   AND coverage = 'pending'
             ) AS pending",
            &[user_id.into(), client_id.into()],
        )
        .unwrap_or_else(|error| pgrx::error!("checking pending write fences: {}", error))
        .first()
        .and_then(|row| {
            row.get_by_name::<bool, &str>("pending")
                .unwrap_or_else(|error| {
                    pgrx::error!("reading pending write-fence state: {}", error)
                })
        })
        .unwrap_or(true)
}

#[allow(dead_code)]
pub(crate) fn client_has_pending_fence(
    client: &SpiClient<'_>,
    user_id: &str,
    client_id: &str,
) -> bool {
    client
        .select(
            "SELECT EXISTS (
                 SELECT 1
                 FROM sync_write_fences
                 WHERE user_id = $1
                   AND client_id = $2
                   AND mutation_id IS NOT NULL
                   AND coverage = 'pending'
             ) AS pending",
            None,
            &[user_id.into(), client_id.into()],
        )
        .unwrap_or_else(|error| pgrx::error!("checking pending write fences: {}", error))
        .first()
        .get_by_name::<bool, &str>("pending")
        .unwrap_or_else(|error| pgrx::error!("reading pending write-fence state: {}", error))
        .unwrap_or(true)
}

// ---------------------------------------------------------------------------
// Internal helpers (pub(crate) for use by rebuild.rs)
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct RawChangelogEntry {
    bucket_id: String,
    table_name: String,
    record_id: String,
    operation: ChangeOperation,
    position: StreamPosition,
    relation_id: String,
    row_version: Option<String>,
    projection_image: Option<String>,
    projection_record_id: Option<String>,
    projection_row: Option<serde_json::Value>,
    projection_row_version: Option<String>,
    projection_registry_generation: Option<i64>,
    projection_checksum: Option<Sha256Digest>,
    projection_deleted: Option<bool>,
}

#[derive(Clone)]
struct PullCandidate {
    entry: RawChangelogEntry,
    logical_table_id: String,
    typed_primary_key: Vec<u8>,
}

pub(crate) fn get_latest_schema(client: &SpiClient<'_>) -> (i64, String) {
    let tup_table = match client.select(
        "SELECT schema_version, schema_hash FROM sync_schema_manifest \
         ORDER BY schema_version DESC LIMIT 1",
        None,
        &[],
    ) {
        Ok(t) => t,
        Err(_) => return (0, String::new()),
    };

    if let Some(row) = tup_table.into_iter().next() {
        let v: i64 = row
            .get_by_name::<i64, &str>("schema_version")
            .unwrap_or(None)
            .unwrap_or(0);
        let h: String = row
            .get_by_name::<String, &str>("schema_hash")
            .unwrap_or(None)
            .unwrap_or_default();
        (v, h)
    } else {
        (0, String::new())
    }
}

fn parse_scope_positions(
    client: &SpiClient<'_>,
    user_id: &str,
    request: &PullRequest,
    active_scopes: &[String],
    boundary: &StreamBoundary,
) -> Result<
    (
        std::collections::HashMap<String, StreamPosition>,
        Vec<String>,
    ),
    pgrx::JsonB,
> {
    let mut positions = std::collections::HashMap::new();
    let mut stale_scopes = Vec::new();

    for scope_id in active_scopes {
        let cursor = request
            .scopes
            .get(scope_id)
            .and_then(|scope_ref| scope_ref.cursor.as_ref());
        let Some(cursor) = cursor else {
            stale_scopes.push(scope_id.clone());
            continue;
        };

        let context = ScopeCursorContext::new(
            user_id,
            &request.client_id,
            request.client_generation,
            scope_id,
            &request.schema.hash,
        )
        .map_err(|_| {
            protocol_error_response(
                ProtocolErrorCode::InvalidRequest,
                "scope cursor context is invalid",
                false,
            )
        })?;
        match parse_scope_cursor(client, &context, cursor) {
            Ok(ParsedScopeCursor::Current(position)) if position <= boundary.position => {
                positions.insert(scope_id.clone(), position);
            }
            Ok(ParsedScopeCursor::Current(_)) => stale_scopes.push(scope_id.clone()),
            Ok(ParsedScopeCursor::Stale) => stale_scopes.push(scope_id.clone()),
            Err(_) => {
                return Err(protocol_error_response(
                    ProtocolErrorCode::InvalidRequest,
                    "invalid scope cursor",
                    false,
                ));
            }
        }
    }

    Ok((positions, stale_scopes))
}

fn acknowledge_scope_positions(
    client: &mut SpiClient<'_>,
    user_id: &str,
    client_id: &str,
    positions: &std::collections::HashMap<String, StreamPosition>,
    stream_generation: &str,
) -> Result<(), String> {
    let mut scopes = positions.keys().collect::<Vec<_>>();
    scopes.sort_by(|left, right| left.as_bytes().cmp(right.as_bytes()));
    let mut advanced = false;
    for scope_id in scopes {
        let presented = &positions[scope_id];
        let stored_rows = client
            .select(
                "SELECT stream_generation, position_kind, commit_lsn::text AS commit_lsn,
                        event_ordinal, effect_ordinal
                 FROM sync_client_checkpoints
                 WHERE user_id = $1 AND client_id = $2 AND bucket_id = $3
                 FOR UPDATE",
                None,
                &[user_id.into(), client_id.into(), scope_id.as_str().into()],
            )
            .map_err(|error| format!("locking scope checkpoint: {error}"))?;
        let stored = if let Some(row) = stored_rows.into_iter().next() {
            let stored_generation = row
                .get_by_name::<String, &str>("stream_generation")
                .map_err(|error| format!("reading checkpoint stream generation: {error}"))?
                .ok_or_else(|| "checkpoint stream generation is missing".to_string())?;
            if stored_generation != stream_generation {
                return Err("checkpoint has the wrong stream generation".to_string());
            }
            let kind = row
                .get_by_name::<String, &str>("position_kind")
                .map_err(|error| format!("reading checkpoint position kind: {error}"))?
                .ok_or_else(|| "checkpoint position kind is missing".to_string())?;
            let commit_lsn = row
                .get_by_name::<String, &str>("commit_lsn")
                .map_err(|error| format!("reading checkpoint commit LSN: {error}"))?;
            let event_ordinal = row
                .get_by_name::<i64, &str>("event_ordinal")
                .map_err(|error| format!("reading checkpoint event ordinal: {error}"))?;
            let effect_ordinal = row
                .get_by_name::<i32, &str>("effect_ordinal")
                .map_err(|error| format!("reading checkpoint effect ordinal: {error}"))?;
            StreamPosition::from_sql_parts(
                &kind,
                commit_lsn.as_deref(),
                event_ordinal,
                effect_ordinal,
            )?
        } else {
            StreamPosition::GenerationStart
        };
        if presented <= &stored {
            continue;
        }

        let commit_lsn = presented.commit_lsn();
        client
            .update(
                "INSERT INTO sync_client_checkpoints (
                     user_id, client_id, bucket_id, stream_generation,
                     position_kind, commit_lsn, event_ordinal, effect_ordinal
                 ) VALUES ($1, $2, $3, $4, $5, $6::pg_lsn, $7, $8)
                 ON CONFLICT (user_id, client_id, bucket_id) DO UPDATE
                 SET stream_generation = EXCLUDED.stream_generation,
                     position_kind = EXCLUDED.position_kind,
                     commit_lsn = EXCLUDED.commit_lsn,
                     event_ordinal = EXCLUDED.event_ordinal,
                     effect_ordinal = EXCLUDED.effect_ordinal,
                     updated_at = now()",
                None,
                &[
                    user_id.into(),
                    client_id.into(),
                    scope_id.as_str().into(),
                    stream_generation.into(),
                    presented.kind().into(),
                    commit_lsn.as_deref().into(),
                    presented.event_ordinal().into(),
                    presented.effect_ordinal().into(),
                ],
            )
            .map_err(|error| format!("persisting scope checkpoint: {error}"))?;
        advanced = true;
    }
    if advanced {
        client
            .update(
                "UPDATE sync_clients
                 SET last_acknowledged_at = now(), updated_at = now()
                 WHERE user_id = $1 AND client_id = $2",
                None,
                &[user_id.into(), client_id.into()],
            )
            .map_err(|error| format!("updating client acknowledgement time: {error}"))?;
    }
    Ok(())
}

type ScopeChecksumsWithFills = (
    Option<std::collections::BTreeMap<String, ChecksumObject>>,
    Vec<serde_json::Value>,
);

fn final_scope_checksums_snapshot(
    snapshot: &crate::read_snapshot::PinnedReadSnapshot<'_>,
    registry: &[TableRegistration],
    schema_hash: &str,
    scope_ids: &[String],
    has_more: bool,
) -> Result<ScopeChecksumsWithFills, String> {
    if has_more {
        return Ok((None, Vec::new()));
    }

    let (checksums, fills) =
        compute_bucket_checksums_snapshot(snapshot, registry, schema_hash, scope_ids)?;
    let mut response = std::collections::BTreeMap::new();
    for scope_id in scope_ids {
        let checksum = checksums
            .get(scope_id)
            .copied()
            .ok_or_else(|| format!("scope digest is missing for scope {scope_id}"))?;
        response.insert(scope_id.clone(), checksum);
    }

    Ok((Some(response), fills))
}

fn map_synced_fields<'a>(
    table_reg: &TableRegistration,
    data: &'a mut serde_json::Value,
) -> Result<&'a mut serde_json::Map<String, serde_json::Value>, String> {
    if let Some(obj) = data.as_object_mut() {
        for field in &table_reg.fields {
            if let Some(value) = obj.remove(&field.physical_column) {
                if obj.contains_key(&field.field_id) {
                    return Err(format!(
                        "row contains both physical and logical field {:?}",
                        field.physical_column
                    ));
                }
                obj.insert(field.field_id.clone(), value);
            }
        }

        Ok(obj)
    } else {
        Err("wire row is not a JSON object".to_string())
    }
}

pub(crate) fn canonicalize_synced_row_data(
    table_reg: &TableRegistration,
    data: &mut serde_json::Value,
) -> Result<(), String> {
    let obj = map_synced_fields(table_reg, data)?;
    for field in &table_reg.fields {
        let Some(value) = obj.get_mut(&field.field_id) else {
            continue;
        };
        if field.portable_type == "json" {
            if let Some(json_text) = value.as_str() {
                let parsed: serde_json::Value =
                    serde_json::from_str(json_text).map_err(|error| {
                        format!("field {:?} has invalid JSON: {error}", field.field_id)
                    })?;
                let canonical = serde_json_canonicalizer::to_vec(&parsed).map_err(|error| {
                    format!(
                        "field {:?} JSON is not canonicalizable: {error}",
                        field.field_id
                    )
                })?;
                *value =
                    serde_json::Value::String(String::from_utf8(canonical).map_err(|error| {
                        format!("field {:?} JSON is not UTF-8: {error}", field.field_id)
                    })?);
            }
        }
    }
    Ok(())
}

pub(crate) fn canonical_table(table_reg: &TableRegistration) -> Result<CanonicalTable, String> {
    let fields = table_reg
        .fields
        .iter()
        .map(|field| {
            let portable_type = PortableType::parse(&field.portable_type)
                .map_err(|error| format!("field {:?} type is invalid: {error}", field.field_id))?;
            let spec = FieldSpec::new(
                portable_type,
                field.nullable,
                field.decimal_precision.map(|value| value as u32),
                field.decimal_scale.map(|value| value as u32),
            )
            .map_err(|error| {
                format!(
                    "field {:?} specification is invalid: {error}",
                    field.field_id
                )
            })?;
            CanonicalField::new(field.field_id.clone(), spec)
                .map_err(|error| format!("field {:?} identity is invalid: {error}", field.field_id))
        })
        .collect::<Result<Vec<_>, _>>()?;
    CanonicalTable::new(
        table_reg.table_id.clone(),
        table_reg.primary_key_field_id.clone(),
        fields,
    )
    .map_err(|error| format!("table {:?} is invalid: {error}", table_reg.table_name))
}

pub(crate) fn schema_hash_for_generation(
    client: &SpiClient<'_>,
    registry_generation: i64,
) -> Result<SchemaHash, String> {
    let hash = client
        .select(
            "SELECT schema_hash
             FROM (
                 SELECT schema_hash, registry_generation, schema_version
                 FROM synchro.sync_schema_manifest
                 WHERE registry_generation <= $1
                 UNION ALL
                 SELECT target_schema_hash AS schema_hash,
                        target_registry_generation AS registry_generation,
                        target_schema_version AS schema_version
                 FROM synchro.sync_stream_resets
                 WHERE operation_kind = 'projection_bootstrap'
                   AND target_registry_generation = $1
                   AND target_schema_hash IS NOT NULL
                   AND lifecycle IN ('preparing', 'baseline_staged', 'catching_up', 'activated')
             ) schema_reference
             ORDER BY registry_generation DESC, schema_version DESC
             LIMIT 1",
            None,
            &[registry_generation.into()],
        )
        .map_err(|_| "loading immutable schema hash failed".to_string())?
        .first()
        .get_by_name::<String, &str>("schema_hash")
        .map_err(|_| "reading immutable schema hash failed".to_string())?
        .ok_or_else(|| "immutable schema hash is missing".to_string())?;
    SchemaHash::from_lower_hex(&hash)
        .map_err(|error| format!("immutable schema hash is invalid: {error}"))
}

pub(crate) fn row_primary_key_json(
    table_reg: &TableRegistration,
    record_id: &str,
) -> Result<serde_json::Value, String> {
    match table_reg.pk_portable_type.as_str() {
        "string" => Ok(serde_json::Value::String(record_id.to_string())),
        "int" => serde_json::from_str(record_id)
            .map_err(|error| format!("record identity is not a canonical int: {error}")),
        "int64" => Ok(serde_json::Value::String(record_id.to_string())),
        portable_type => Err(format!("unsupported primary-key type {portable_type:?}")),
    }
}

pub(crate) fn typed_primary_key_bytes(
    table_reg: &TableRegistration,
    record_id: &str,
) -> Result<Vec<u8>, String> {
    let primary_key_json = row_primary_key_json(table_reg, record_id)?;
    row_identity_from_value(&canonical_table(table_reg)?, &primary_key_json)
        .map(|identity| identity.into_bytes())
        .map_err(|error| format!("encoding row identity: {error}"))
}

#[cfg(any(test, feature = "pg_test"))]
pub(crate) fn synced_row_digest(
    client: &SpiClient<'_>,
    table_reg: &TableRegistration,
    data: &serde_json::Value,
    record_id: &str,
    server_version: &str,
) -> Result<Sha256Digest, String> {
    let schema_hash = schema_hash_for_generation(client, table_reg.registry_generation)?;
    synced_row_digest_with_schema_hash(table_reg, data, record_id, server_version, schema_hash)
}

pub(crate) fn synced_row_digest_with_schema_hash(
    table_reg: &TableRegistration,
    data: &serde_json::Value,
    record_id: &str,
    server_version: &str,
    schema_hash: SchemaHash,
) -> Result<Sha256Digest, String> {
    Ok(PreparedTable::new(table_reg, schema_hash)?
        .canonicalize(data.clone(), record_id, server_version)?
        .digest)
}

/// The registration owns the validated physical to logical field mapping.
pub(crate) struct PreparedTable<'a> {
    pub(crate) registration: &'a TableRegistration,
    table: std::borrow::Cow<'a, CanonicalTable>,
    schema_hash: SchemaHash,
}

pub(crate) struct CanonicalizedRow {
    pub data: serde_json::Value,
    pub primary_key: serde_json::Value,
    pub identity: Vec<u8>,
    pub digest: Sha256Digest,
}

impl<'a> PreparedTable<'a> {
    pub(crate) fn new(
        registration: &'a TableRegistration,
        schema_hash: SchemaHash,
    ) -> Result<Self, String> {
        Ok(Self {
            registration,
            table: std::borrow::Cow::Owned(canonical_table(registration)?),
            schema_hash,
        })
    }

    pub(crate) fn from_cached(
        registration: &'a TableRegistration,
        schema_hash: SchemaHash,
        table: &'a CanonicalTable,
    ) -> Self {
        Self {
            registration,
            table: std::borrow::Cow::Borrowed(table),
            schema_hash,
        }
    }

    pub(crate) fn identity(&self, record_id: &str) -> Result<Vec<u8>, String> {
        let key = row_primary_key_json(self.registration, record_id)?;
        row_identity_from_value(&self.table, &key)
            .map(|identity| identity.into_bytes())
            .map_err(|error| format!("encoding row identity: {error}"))
    }

    pub(crate) fn canonicalize(
        &self,
        mut data: serde_json::Value,
        record_id: &str,
        version: &str,
    ) -> Result<CanonicalizedRow, String> {
        map_synced_fields(self.registration, &mut data)?;
        let primary_key = row_primary_key_json(self.registration, record_id)?;
        let (identity, digest) = normalize_and_digest_row(
            self.schema_hash,
            &self.table,
            &primary_key,
            &mut data,
            version,
        )
        .map_err(|error| format!("computing row digest: {error}"))?;
        Ok(CanonicalizedRow {
            data,
            primary_key,
            identity: identity.into_bytes(),
            digest,
        })
    }
}

/// Load registry within an existing SPI context.
fn load_registry_inner(client: &SpiClient<'_>) -> Vec<TableRegistration> {
    crate::registry::load_registry_from_client(client)
        .unwrap_or_else(|e| pgrx::error!("loading registry: {}", e))
}

struct CandidatePage {
    candidates: Vec<PullCandidate>,
    scope_totals: std::collections::HashMap<String, i64>,
}

fn query_all_scope_candidates(
    snapshot: &crate::read_snapshot::PinnedReadSnapshot<'_>,
    registry: &[TableRegistration],
    current_scopes: &[String],
    scope_positions: &std::collections::HashMap<String, StreamPosition>,
    boundary: &StreamBoundary,
    global_limit: i64,
) -> Result<CandidatePage, String> {
    if current_scopes.is_empty() {
        return Ok(CandidatePage {
            candidates: Vec::new(),
            scope_totals: std::collections::HashMap::new(),
        });
    }
    let scope_inputs: Vec<serde_json::Value> = current_scopes
        .iter()
        .map(|scope_id| {
            let after = scope_positions
                .get(scope_id)
                .expect("current scope has a parsed position");
            serde_json::json!({
                "scope_id": scope_id,
                "after_kind": after.kind(),
                "after_lsn": after.commit_lsn().unwrap_or_else(|| "0/0".to_string()),
                "after_event": after.event_ordinal().unwrap_or(0),
                "after_effect": after.effect_ordinal().unwrap_or(0),
            })
        })
        .collect();
    let scope_inputs_json = pgrx::JsonB(serde_json::Value::Array(scope_inputs));
    let boundary_lsn = boundary.position.commit_lsn();

    let malformed = snapshot
        .select(
            "WITH req_scopes AS (
                 SELECT scope_id, after_lsn::pg_lsn AS after_lsn
                 FROM jsonb_to_recordset($1::jsonb) AS s(
                     scope_id text,
                     after_kind text,
                     after_lsn text,
                     after_event bigint,
                     after_effect integer
                 )
             )
             SELECT EXISTS (
                 SELECT 1
                 FROM req_scopes rs
                 JOIN sync_changelog ON sync_changelog.bucket_id = rs.scope_id
                  WHERE (sync_changelog.stream_generation IS NULL
                         OR sync_changelog.stream_generation = $2 AND (
                             sync_changelog.commit_lsn IS NULL
                             OR (sync_changelog.commit_lsn >= rs.after_lsn
                                 AND ($3::pg_lsn IS NULL OR sync_changelog.commit_lsn <= $3::pg_lsn)
                                 AND (sync_changelog.event_ordinal IS NULL
                                      OR sync_changelog.event_ordinal < 0
                                      OR sync_changelog.effect_ordinal IS NULL
                                      OR sync_changelog.effect_ordinal < 0
                                      OR sync_changelog.relation_id IS NULL
                                      OR sync_changelog.row_version IS NULL
                                      OR NOT EXISTS (
                                          SELECT 1
                                          FROM sync_wal_events event
                                          JOIN sync_wal_transactions transaction
                                            ON transaction.stream_generation = event.stream_generation
                                           AND transaction.commit_lsn = event.commit_lsn
                                           WHERE event.stream_generation = sync_changelog.stream_generation
                                             AND event.commit_lsn = sync_changelog.commit_lsn
                                             AND event.event_ordinal = sync_changelog.event_ordinal
                                             AND (
                                                 event.relation_id = sync_changelog.relation_id
                                                  OR (
                                                         EXISTS (
                                                             SELECT 1
                                                             FROM sync_captured_projections projection
                                                             WHERE projection.stream_generation = sync_changelog.stream_generation
                                                               AND projection.commit_lsn = sync_changelog.commit_lsn
                                                               AND projection.event_ordinal = sync_changelog.event_ordinal
                                                               AND projection.relation_id = sync_changelog.relation_id
                                                               AND projection.record_id = sync_changelog.record_id
                                                               AND projection.row_version = sync_changelog.row_version
                                                               AND projection.image_kind = sync_changelog.projection_image
                                                         )
                                                         OR sync_changelog.projection_image IS NULL
                                                            AND (
                                                                EXISTS (
                                                                    SELECT 1
                                                                    FROM sync_captured_rows captured
                                                                    WHERE captured.source_stream_generation = sync_changelog.stream_generation
                                                                      AND captured.source_commit_lsn = sync_changelog.commit_lsn
                                                                      AND captured.source_event_ordinal = sync_changelog.event_ordinal
                                                                      AND captured.relation_id = sync_changelog.relation_id
                                                                      AND captured.record_id = sync_changelog.record_id
                                                                      AND captured.row_version = sync_changelog.row_version
                                                                      AND NOT captured.deleted
                                                                )
                                                                OR EXISTS (
                                                                    SELECT 1
                                                                    FROM sync_captured_projections projection
                                                                    WHERE projection.stream_generation = sync_changelog.stream_generation
                                                                      AND projection.commit_lsn = sync_changelog.commit_lsn
                                                                      AND projection.event_ordinal = sync_changelog.event_ordinal
                                                                      AND projection.relation_id = sync_changelog.relation_id
                                                                      AND projection.record_id = sync_changelog.record_id
                                                                      AND projection.row_version = sync_changelog.row_version
                                                                      AND projection.image_kind = 'after'
                                                                      AND NOT projection.deleted
                                                                )
                                                            )
                                                     )
                                              )
                                       )))
                          ))
               ) AS malformed",
            &[
                pgrx::JsonB(scope_inputs_json.0.clone()).into(),
                boundary.stream_generation.as_str().into(),
                boundary_lsn.as_deref().into(),
            ],
        )
        .map_err(|error| format!("validating scope changelog: {error}"))?
        .first()
        .and_then(|row| {
            row.get_by_name::<bool, &str>("malformed")
                .map_err(|error| format!("reading scope changelog validity: {error}"))
                .transpose()
        })
        .transpose()?
        .unwrap_or(true);
    if malformed {
        return Err("scope changelog contains a malformed stream position".to_string());
    }
    let StreamPosition::TransactionEnd { .. } = boundary.position else {
        return Ok(CandidatePage {
            candidates: Vec::new(),
            scope_totals: std::collections::HashMap::new(),
        });
    };
    let boundary_lsn =
        boundary_lsn.ok_or_else(|| "materialization boundary has no commit LSN".to_string())?;

    // Single MATERIALIZED DISTINCT ON pass yields both per-scope totals and the
    // globally bounded page without scanning or sorting sync_changelog twice.
    let tup_table = snapshot
        .select(
            "WITH req_scopes AS (
                 SELECT scope_id, after_kind, after_lsn::pg_lsn AS after_lsn,
                        after_event, after_effect
                 FROM jsonb_to_recordset($1::jsonb) AS s(
                     scope_id text,
                     after_kind text,
                     after_lsn text,
                     after_event bigint,
                     after_effect integer
                 )
             ), retained AS MATERIALIZED (
                 SELECT DISTINCT ON (c.bucket_id, c.relation_id, c.record_id)
                        c.bucket_id, c.table_name, c.record_id, c.operation,
                        c.stream_generation, c.commit_lsn,
                        c.event_ordinal, c.effect_ordinal,
                        c.relation_id, c.row_version, c.projection_image
                 FROM req_scopes rs
                 JOIN sync_changelog c ON c.bucket_id = rs.scope_id
                 WHERE c.stream_generation = $2
                   AND c.commit_lsn IS NOT NULL
                   AND c.event_ordinal IS NOT NULL
                   AND c.effect_ordinal IS NOT NULL
                   AND c.relation_id IS NOT NULL
                   AND c.commit_lsn <= $3::pg_lsn
                   AND (
                       rs.after_kind = 'generation_start'
                       OR (rs.after_kind = 'transaction_end' AND c.commit_lsn > rs.after_lsn)
                       OR (rs.after_kind = 'effect' AND
                           (c.commit_lsn, c.event_ordinal, c.effect_ordinal) >
                           (rs.after_lsn, rs.after_event, rs.after_effect))
                   )
                 ORDER BY c.bucket_id, c.relation_id, c.record_id,
                          c.commit_lsn DESC, c.event_ordinal DESC, c.effect_ordinal DESC
             ), counts AS (
                 SELECT COALESCE(
                     jsonb_object_agg(bucket_id, total),
                     '{}'::jsonb
                 ) AS scope_totals
                 FROM (
                     SELECT bucket_id, count(*)::bigint AS total
                     FROM retained
                     GROUP BY bucket_id
                 ) per_scope
             ), page AS (
                 SELECT *
                 FROM retained
                 ORDER BY commit_lsn, event_ordinal, effect_ordinal
                 LIMIT $4
             )
             SELECT page.bucket_id, page.table_name, page.record_id, page.operation,
                    page.commit_lsn::text AS commit_lsn,
                    page.event_ordinal, page.effect_ordinal,
                    page.relation_id::text AS relation_id,
                    page.row_version::text AS row_version, page.projection_image,
                    p.record_id AS projection_record_id, p.row_data AS projection_row,
                    p.registry_generation AS projection_registry_generation,
                    p.row_version::text AS projection_row_version,
                    p.checksum AS projection_checksum, p.deleted AS projection_deleted,
                    CASE
                        WHEN row_number() OVER (
                            ORDER BY page.commit_lsn, page.event_ordinal, page.effect_ordinal
                        ) = 1 THEN counts.scope_totals
                        ELSE NULL
                    END AS scope_totals
             FROM page
             CROSS JOIN counts
             LEFT JOIN sync_captured_projections p
               ON p.stream_generation = page.stream_generation
              AND p.commit_lsn = page.commit_lsn
              AND p.event_ordinal = page.event_ordinal
              AND p.relation_id = page.relation_id
              AND p.image_kind = page.projection_image
              AND p.record_id = page.record_id
             ORDER BY page.commit_lsn, page.event_ordinal, page.effect_ordinal",
            &[
                scope_inputs_json.into(),
                boundary.stream_generation.as_str().into(),
                boundary_lsn.as_str().into(),
                global_limit.into(),
            ],
        )
        .map_err(|error| format!("querying scope changelog: {error}"))?;

    let mut scope_totals = std::collections::HashMap::new();
    if let Some(first_row) = tup_table.first() {
        let totals_json = first_row
            .get_by_name::<pgrx::JsonB, &str>("scope_totals")
            .map_err(|_| "changelog scope totals are malformed".to_string())?
            .map(|value| value.0)
            .ok_or_else(|| "changelog scope totals are null".to_string())?;
        let obj = totals_json
            .as_object()
            .ok_or_else(|| "changelog scope totals are not an object".to_string())?;
        for (bucket_id, count_val) in obj {
            let total = count_val
                .as_i64()
                .ok_or_else(|| "changelog scope total is not an integer".to_string())?;
            scope_totals.insert(bucket_id.clone(), total);
        }
    } else {
        return Ok(CandidatePage {
            candidates: Vec::new(),
            scope_totals,
        });
    }

    let mut entries = Vec::with_capacity(tup_table.len());
    for row in &tup_table {
        let bucket_id: String = match row.get_by_name::<String, &str>("bucket_id") {
            Ok(Some(v)) if !v.is_empty() => v,
            _ => return Err("changelog bucket is malformed".to_string()),
        };
        let table_name: String = match row.get_by_name::<String, &str>("table_name") {
            Ok(Some(v)) if !v.is_empty() => v,
            _ => return Err("changelog table is malformed".to_string()),
        };
        let record_id: String = match row.get_by_name::<String, &str>("record_id") {
            Ok(Some(v)) => v,
            _ => return Err("changelog record identity is malformed".to_string()),
        };
        let op_i16: i16 = row
            .get_by_name::<i16, &str>("operation")
            .map_err(|_| "changelog operation is malformed".to_string())?
            .ok_or_else(|| "changelog operation is null".to_string())?;
        let operation = match ChangeOperation::from_i16(op_i16) {
            Some(op) => op,
            None => return Err(format!("changelog operation {op_i16} is invalid")),
        };
        let commit_lsn = row
            .get_by_name::<String, &str>("commit_lsn")
            .map_err(|_| "changelog commit LSN is malformed".to_string())?
            .ok_or_else(|| "changelog commit LSN is null".to_string())?;
        let event_ordinal = row
            .get_by_name::<i64, &str>("event_ordinal")
            .map_err(|_| "changelog event ordinal is malformed".to_string())?
            .ok_or_else(|| "changelog event ordinal is null".to_string())?;
        let effect_ordinal = row
            .get_by_name::<i32, &str>("effect_ordinal")
            .map_err(|_| "changelog effect ordinal is malformed".to_string())?
            .ok_or_else(|| "changelog effect ordinal is null".to_string())?;
        let position = StreamPosition::effect(&commit_lsn, event_ordinal, effect_ordinal)?;
        let relation_id = row
            .get_by_name::<String, &str>("relation_id")
            .map_err(|_| "changelog relation identity is malformed".to_string())?
            .filter(|value| !value.is_empty())
            .ok_or_else(|| "changelog relation identity is null".to_string())?;
        let row_version = row
            .get_by_name::<String, &str>("row_version")
            .map_err(|_| "changelog row version is malformed".to_string())?;
        if row_version.as_deref().is_none_or(str::is_empty) {
            return Err("changelog row version is missing".to_string());
        }
        let projection_image = row
            .get_by_name::<String, &str>("projection_image")
            .map_err(|_| "changelog projection image is malformed".to_string())?;
        if let Some(image) = projection_image.as_deref() {
            if !matches!(image, "before" | "after") {
                return Err("changelog projection image is invalid".to_string());
            }
        }
        let projection_record_id = row
            .get_by_name::<String, &str>("projection_record_id")
            .map_err(|_| "captured projection record identity is malformed".to_string())?;
        let projection_row = row
            .get_by_name::<pgrx::JsonB, &str>("projection_row")
            .map_err(|_| "captured projection row is malformed".to_string())?
            .map(|value| value.0);
        let projection_registry_generation = row
            .get_by_name::<i64, &str>("projection_registry_generation")
            .map_err(|_| "captured projection registry generation is malformed".to_string())?;
        let projection_checksum = row
            .get_by_name::<Vec<u8>, &str>("projection_checksum")
            .map_err(|_| "captured projection digest is malformed".to_string())?
            .map(|bytes| {
                decode_digest(
                    bytes,
                    "captured projection digest must contain exactly 32 octets",
                )
            })
            .transpose()?;
        let projection_row_version = row
            .get_by_name::<String, &str>("projection_row_version")
            .map_err(|_| "captured projection row version is malformed".to_string())?;
        let projection_deleted = row
            .get_by_name::<bool, &str>("projection_deleted")
            .map_err(|_| "captured projection deletion state is malformed".to_string())?;

        let entry = RawChangelogEntry {
            bucket_id,
            table_name,
            record_id,
            operation,
            position,
            relation_id,
            row_version,
            projection_image,
            projection_record_id,
            projection_row,
            projection_registry_generation,
            projection_row_version,
            projection_checksum,
            projection_deleted,
        };
        let table = registry
            .iter()
            .find(|table| table.relation_id == entry.relation_id)
            .ok_or_else(|| "pull effect relation is not registered".to_string())?;
        if table.table_name != entry.table_name {
            return Err("pull effect table identity is inconsistent".to_string());
        }
        let typed_primary_key = typed_primary_key_bytes(table, &entry.record_id)?;
        entries.push(PullCandidate {
            entry,
            logical_table_id: table.table_id.clone(),
            typed_primary_key,
        });
    }
    entries.sort_by(compare_candidates);
    Ok(CandidatePage {
        candidates: entries,
        scope_totals,
    })
}

pub(crate) fn lock_scope_states(
    client: &SpiClient<'_>,
    scope_ids: &[String],
) -> Result<(), String> {
    if scope_ids.is_empty() {
        return Ok(());
    }
    let rows = client
        .select(
            "SELECT scope_id
             FROM sync_scope_state
             WHERE scope_id = ANY($1)
             ORDER BY scope_id
             FOR SHARE",
            None,
            &[scope_ids.to_vec().into()],
        )
        .map_err(|error| format!("locking scope state: {error}"))?;
    if rows.len() != scope_ids.len() {
        return Err("assigned scope generation state is missing".to_string());
    }
    Ok(())
}

fn compare_candidates(left: &PullCandidate, right: &PullCandidate) -> std::cmp::Ordering {
    left.entry
        .position
        .cmp(&right.entry.position)
        .then_with(|| {
            left.entry
                .bucket_id
                .as_bytes()
                .cmp(right.entry.bucket_id.as_bytes())
        })
        .then_with(|| {
            left.logical_table_id
                .as_bytes()
                .cmp(right.logical_table_id.as_bytes())
        })
        .then_with(|| left.typed_primary_key.cmp(&right.typed_primary_key))
        .then_with(|| {
            operation_rank(left.entry.operation).cmp(&operation_rank(right.entry.operation))
        })
}

const fn operation_rank(operation: ChangeOperation) -> u8 {
    match operation {
        ChangeOperation::Delete => 0,
        ChangeOperation::Insert | ChangeOperation::Update => 1,
    }
}

// The pull already validated the active registry under its read lock.
// Only historical projections need another generation's catalog checks.
fn projection_table<'a>(
    client: &SpiClient<'_>,
    active: &'a TableRegistration,
    generation: i64,
    historical: &'a mut std::collections::HashMap<i64, Vec<TableRegistration>>,
) -> Result<&'a TableRegistration, String> {
    if active.registry_generation == generation {
        return Ok(active);
    }
    let tables = match historical.entry(generation) {
        std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
        std::collections::hash_map::Entry::Vacant(entry) => entry.insert(
            crate::registry::load_registry_generation_from_client(client, generation)
                .map_err(|_| "pull projection registry is unavailable".to_string())?,
        ),
    };
    tables
        .iter()
        .find(|candidate| candidate.table_name == active.table_name)
        .ok_or_else(|| "pull projection table is unavailable".to_string())
}

fn build_contract_changes(
    client: &SpiClient<'_>,
    registry: &[TableRegistration],
    entries: &[RawChangelogEntry],
) -> Result<Vec<ChangeRecord>, String> {
    let mut changes = Vec::with_capacity(entries.len());
    let mut registries_by_generation =
        std::collections::HashMap::<i64, Vec<TableRegistration>>::new();
    let mut schema_hashes_by_generation = std::collections::HashMap::<i64, SchemaHash>::new();
    for entry in entries {
        let table = registry
            .iter()
            .find(|table| table.table_name == entry.table_name)
            .ok_or_else(|| "pull effect table is not registered".to_string())?;
        let server_version = entry
            .row_version
            .clone()
            .ok_or_else(|| "pull effect has no opaque server version".to_string())?;
        if entry.projection_image.is_some()
            && entry.projection_row_version.as_deref() != Some(server_version.as_str())
        {
            return Err("pull effect and captured projection versions differ".to_string());
        }
        let pk = contract_pk_value(registry, &entry.table_name, &entry.record_id);
        match entry.operation {
            ChangeOperation::Insert | ChangeOperation::Update => {
                if entry.projection_image.as_deref() != Some("after")
                    || entry.projection_record_id.as_deref() != Some(entry.record_id.as_str())
                    || entry.projection_deleted != Some(false)
                {
                    return Err("pull upsert has no valid captured projection".to_string());
                }
                let row = entry
                    .projection_row
                    .clone()
                    .ok_or_else(|| "pull upsert projection is missing".to_string())?;
                let checksum = entry
                    .projection_checksum
                    .ok_or_else(|| "pull upsert row digest is missing".to_string())?;
                let projection_generation =
                    entry.projection_registry_generation.ok_or_else(|| {
                        "pull upsert projection registry generation is missing".to_string()
                    })?;
                let projection_table = projection_table(
                    client,
                    table,
                    projection_generation,
                    &mut registries_by_generation,
                )?;
                let schema_hash = match schema_hashes_by_generation.get(&projection_generation) {
                    Some(schema_hash) => *schema_hash,
                    None => {
                        let schema_hash =
                            schema_hash_for_generation(client, projection_generation)?;
                        schema_hashes_by_generation.insert(projection_generation, schema_hash);
                        schema_hash
                    }
                };
                let computed = synced_row_digest_with_schema_hash(
                    projection_table,
                    &row,
                    &entry.record_id,
                    &server_version,
                    schema_hash,
                )?;
                if computed != checksum {
                    return Err("pull upsert projection row digest does not match".to_string());
                }
                changes.push(ChangeRecord {
                    scope: entry.bucket_id.clone(),
                    table: table.table_id.clone(),
                    op: Operation::Upsert,
                    pk,
                    row: Some(row),
                    row_checksum: Some(ChecksumObject::new(checksum)),
                    server_version,
                });
            }
            ChangeOperation::Delete => {
                if entry.projection_image.is_some() {
                    if entry.projection_image.as_deref() != Some("after")
                        || entry.projection_record_id.as_deref() != Some(entry.record_id.as_str())
                        || entry.projection_deleted != Some(true)
                    {
                        return Err("pull delete has an invalid captured tombstone".to_string());
                    }
                    let row = entry
                        .projection_row
                        .as_ref()
                        .ok_or_else(|| "pull delete tombstone is missing".to_string())?;
                    let checksum = entry
                        .projection_checksum
                        .ok_or_else(|| "pull delete row digest is missing".to_string())?;
                    let projection_generation =
                        entry.projection_registry_generation.ok_or_else(|| {
                            "pull delete projection registry generation is missing".to_string()
                        })?;
                    let projection_table = projection_table(
                        client,
                        table,
                        projection_generation,
                        &mut registries_by_generation,
                    )?;
                    let schema_hash = match schema_hashes_by_generation.get(&projection_generation)
                    {
                        Some(schema_hash) => *schema_hash,
                        None => {
                            let schema_hash =
                                schema_hash_for_generation(client, projection_generation)?;
                            schema_hashes_by_generation.insert(projection_generation, schema_hash);
                            schema_hash
                        }
                    };
                    let computed = synced_row_digest_with_schema_hash(
                        projection_table,
                        row,
                        &entry.record_id,
                        &server_version,
                        schema_hash,
                    )?;
                    if computed != checksum {
                        return Err("pull delete projection row digest does not match".to_string());
                    }
                }
                changes.push(ChangeRecord {
                    scope: entry.bucket_id.clone(),
                    table: table.table_id.clone(),
                    op: Operation::Delete,
                    pk,
                    row: None,
                    row_checksum: None,
                    server_version,
                });
            }
        }
    }
    Ok(changes)
}

/// Hydrate records from a single table.
///
/// Returns JSON objects with the logical wire row, row digest, and server version.
pub(crate) fn hydrate_records(
    client: &SpiClient<'_>,
    table_name: &str,
    ids: &[&str],
    registry: &[TableRegistration],
) -> Result<Vec<serde_json::Value>, String> {
    let table_reg = registry
        .iter()
        .find(|table| table.table_name == table_name)
        .ok_or_else(|| format!("table {table_name:?} is not registered during hydration"))?;

    if ids.is_empty() {
        return Ok(vec![]);
    }

    // Build timestamp expressions (explicitly dispatch physical TIMESTAMPOID 1114
    // vs TIMESTAMPTZOID 1184, consulting pg_attribute when a metadata column is
    // not part of the synced field projection).
    let timestamp_col_oid = |col: &str| -> Result<u32, String> {
        if let Some(oid) = table_reg
            .fields
            .iter()
            .find(|f| f.physical_column == col)
            .and_then(|f| f.physical_type_oid)
        {
            return Ok(oid);
        }
        let oid = client
            .select(
                "SELECT atttypid::bigint AS oid
                 FROM pg_catalog.pg_attribute
                 WHERE attrelid = $1::oid
                   AND attname = $2
                   AND attnum > 0
                   AND NOT attisdropped",
                None,
                &[
                    i64::from(table_reg.physical_relation_oid).into(),
                    col.into(),
                ],
            )
            .map_err(|_| format!("loading physical type OID for column {col:?}"))?
            .next()
            .and_then(|row| row.get_by_name::<i64, &str>("oid").ok().flatten())
            .and_then(|v| u32::try_from(v).ok())
            .ok_or_else(|| format!("physical type OID for column {col:?} is missing"))?;
        Ok(oid)
    };
    let timestamp_expr = |col: &str| -> Result<String, String> {
        let quoted = pg_quote_ident(col);
        match timestamp_col_oid(col)? {
            1114 => Ok(format!(
                "to_char(t.{quoted}, 'YYYY-MM-DD\"T\"HH24:MI:SS.MS\"Z\"')"
            )),
            1184 => Ok(format!(
                "to_char(timezone('UTC', t.{quoted}), 'YYYY-MM-DD\"T\"HH24:MI:SS.MS\"Z\"')"
            )),
            other => Err(format!(
                "timestamp column {col:?} has unsupported physical type OID {other}"
            )),
        }
    };
    let updated_at_expr = if table_reg.has_updated_at {
        timestamp_expr(&table_reg.updated_at_col)?
    } else {
        "NULL::text".into()
    };

    let deleted_at_expr = if table_reg.has_deleted_at {
        timestamp_expr(&table_reg.deleted_at_col)?
    } else {
        "NULL::text".into()
    };

    // Build hydration query.
    let query = format!(
        "SELECT {pk}::text AS id, \
         ({projection})::text AS data, \
         {updated_at} AS updated_at, \
         {deleted_at} AS deleted_at, \
          v.row_version::text AS row_version \
         FROM {table} t \
         LEFT JOIN sync_row_versions v \
           ON v.relation_id = $2::uuid AND v.record_id = t.{pk}::text \
         WHERE t.{pk}::text = ANY($1)",
        pk = pg_quote_ident(&table_reg.pk_column),
        projection = synced_row_projection_sql(table_reg, "t"),
        updated_at = updated_at_expr,
        deleted_at = deleted_at_expr,
        table = qualified_relation_name(&table_reg.physical_schema, &table_reg.physical_relation,),
    );

    let id_arr: Vec<String> = ids.iter().map(|s| s.to_string()).collect();
    let tup_table = client
        .select(
            &query,
            None,
            &[id_arr.into(), table_reg.relation_id.as_str().into()],
        )
        .map_err(|error| format!("hydration failed for table {table_name}: {error}"))?;

    let schema_hash = schema_hash_for_generation(client, table_reg.registry_generation)?;
    let mut records = Vec::new();
    for row in tup_table {
        let id: String = row
            .get_by_name::<String, &str>("id")
            .map_err(|error| format!("reading hydrated row identity: {error}"))?
            .ok_or_else(|| "hydrated row identity is missing".to_string())?;
        let data_str: String = row
            .get_by_name::<String, &str>("data")
            .map_err(|error| format!("reading hydrated row data: {error}"))?
            .ok_or_else(|| format!("hydrated {table_name} row has no data"))?;
        let updated_at: Option<String> = row
            .get_by_name::<String, &str>("updated_at")
            .map_err(|error| format!("reading hydrated update time: {error}"))?;
        let deleted_at: Option<String> = row
            .get_by_name::<String, &str>("deleted_at")
            .map_err(|error| format!("reading hydrated deletion time: {error}"))?;
        let row_version = row
            .get_by_name::<String, &str>("row_version")
            .map_err(|error| format!("reading hydrated row version: {error}"))?
            .filter(|value| !value.is_empty())
            .ok_or_else(|| format!("hydrated {table_name} row has no server version"))?;

        let mut data: serde_json::Value = serde_json::from_str(&data_str)
            .map_err(|_| format!("hydrated {table_name} row is invalid JSON"))?;
        canonicalize_synced_row_data(table_reg, &mut data)
            .map_err(|_| format!("hydrated {table_name} row is not canonical"))?;
        let digest =
            synced_row_digest_with_schema_hash(table_reg, &data, &id, &row_version, schema_hash)
                .map_err(|_| format!("hydrated {table_name} row digest failed"))?;
        let row_checksum = ChecksumObject::new(digest);

        let mut record = serde_json::json!({
            "id": id,
            "table_name": table_name,
            "data": data,
            "row_checksum": row_checksum,
            "server_version": row_version,
        });

        if let Some(ua) = updated_at {
            record["updated_at"] = serde_json::json!(ua);
        }
        if let Some(da) = deleted_at {
            record["deleted_at"] = serde_json::json!(da);
        }
        records.push(record);
    }
    Ok(records)
}

pub(crate) fn synced_row_projection_sql(table_reg: &TableRegistration, row_alias: &str) -> String {
    let qualified = |column: &str| format!("{row_alias}.{}", pg_quote_ident(column));
    let pairs = table_reg
        .fields
        .iter()
        .map(|field| {
            let column = qualified(&field.physical_column);
            let expression = match field.portable_type.as_str() {
                "string" => format!("to_jsonb(({column})::text)"),
                "int" => format!("to_jsonb(({column})::int4)"),
                "int64" => format!("to_jsonb(({column})::text)"),
                "decimal" => format!("to_jsonb(trim_scale(({column})::numeric)::text)"),
                "float" => format!("to_jsonb(({column})::float8)"),
                "boolean" => format!("to_jsonb(({column})::boolean)"),
                "datetime" => match field.physical_type_oid {
                    Some(1114) => format!(
                        "to_jsonb(to_char({column}, 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"'))"
                    ),
                    Some(1184) => format!(
                        "to_jsonb(to_char(timezone('UTC', {column}), 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"'))"
                    ),
                    other => pgrx::error!(
                        "datetime field {:?} has missing or unsupported physical type OID {:?}",
                        field.field_id,
                        other
                    ),
                },
                "date" => format!("to_jsonb(to_char({column}, 'YYYY-MM-DD'))"),
                "time" => format!("to_jsonb(to_char({column}, 'HH24:MI:SS.US'))"),
                "json" => format!("to_jsonb(to_jsonb({column})::text)"),
                "bytes" => format!(
                    "to_jsonb(translate(rtrim(replace(encode(({column})::bytea, 'base64'), E'\\n', ''), '='), '+/', '-_'))"
                ),
                other => pgrx::error!("unsupported portable type {other:?}"),
            };
            format!(
                "'{}', {}",
                field.field_id.replace('\'', "''"),
                expression
            )
        })
        .collect::<Vec<_>>();

    // PostgreSQL limits one call to FUNC_MAX_ARGS (100) arguments, so each call takes at most 50 pairs.
    let objects = pairs
        .chunks(50)
        .map(|chunk| format!("jsonb_build_object({})", chunk.join(", ")))
        .collect::<Vec<_>>();
    format!("({})", objects.join(" || "))
}

type SnapshotDigestResult = (
    std::collections::HashMap<String, ChecksumObject>,
    Vec<serde_json::Value>,
);

fn compute_bucket_checksums_snapshot(
    snapshot: &crate::read_snapshot::PinnedReadSnapshot<'_>,
    registry: &[TableRegistration],
    schema_hash: &str,
    bucket_ids: &[String],
) -> Result<SnapshotDigestResult, String> {
    if bucket_ids.is_empty() {
        return Ok((std::collections::HashMap::new(), Vec::new()));
    }
    if schema_hash.is_empty() {
        return Err("current immutable schema is missing".to_string());
    }
    let schema_hash = SchemaHash::from_lower_hex(schema_hash)
        .map_err(|error| format!("current immutable schema hash is invalid: {error}"))?;
    let pending: std::collections::BTreeSet<String> = bucket_ids.iter().cloned().collect();
    let mut checksums = std::collections::HashMap::with_capacity(pending.len());

    let pending_ids = pending.iter().cloned().collect::<Vec<_>>();
    let cache_rows = snapshot
        .select(
            "SELECT scope_id, edge_change_xid::text AS edge_change_xid, schema_hash, digest
             FROM synchro.sync_scope_digest_cache
             WHERE scope_id = ANY($1)",
            &[pending_ids.into()],
        )
        .map_err(|_| "loading scope digest cache failed".to_string())?;
    let mut cache_by_scope = std::collections::HashMap::with_capacity(cache_rows.len());
    for row in &cache_rows {
        let scope_id = row
            .get_by_name::<String, &str>("scope_id")
            .map_err(|_| "scope digest cache scope is malformed".to_string())?
            .ok_or_else(|| "scope digest cache scope is null".to_string())?;
        let edge_change_xid = row
            .get_by_name::<String, &str>("edge_change_xid")
            .map_err(|_| "scope digest cache change identity is malformed".to_string())?
            .ok_or_else(|| "scope digest cache change identity is null".to_string())?;
        let cached_schema_hash = row
            .get_by_name::<Vec<u8>, &str>("schema_hash")
            .map_err(|_| "scope digest cache schema hash is malformed".to_string())?;
        let cached_digest = row
            .get_by_name::<Vec<u8>, &str>("digest")
            .map_err(|_| "scope digest cache value is malformed".to_string())?;
        cache_by_scope.insert(
            scope_id,
            (edge_change_xid, cached_schema_hash, cached_digest),
        );
    }

    let mut misses = std::collections::BTreeMap::new();
    for scope_id in &pending {
        match cache_by_scope.get(scope_id) {
            Some((_, Some(cached_schema_hash), Some(cached_digest)))
                if cached_schema_hash.as_slice() == schema_hash.as_bytes() =>
            {
                let digest = decode_digest(
                    cached_digest.clone(),
                    "cached scope digest must contain exactly 32 octets",
                )?;
                checksums.insert(scope_id.clone(), ChecksumObject::new(digest));
            }
            Some((edge_change_xid, _, _)) => {
                misses.insert(scope_id.clone(), Some(edge_change_xid.clone()));
            }
            None => {
                misses.insert(scope_id.clone(), None);
            }
        }
    }
    if misses.is_empty() {
        return Ok((checksums, Vec::new()));
    }

    let miss_ids = misses.keys().cloned().collect::<Vec<_>>();
    // Count edges and check for legacy NULL row_identity per missing scope so
    // fully indexed scopes stream directly into ScopeDigestWriter in SQL order
    // without buffering or re-sorting all edges in Rust.
    let count_rows = snapshot
        .select(
            "SELECT bucket_id,
                    count(*)::bigint AS total_count,
                    count(*) FILTER (WHERE row_identity IS NULL)::bigint AS missing_identity_count
             FROM synchro.sync_bucket_edges
             WHERE bucket_id = ANY($1)
             GROUP BY bucket_id",
            &[miss_ids.clone().into()],
        )
        .map_err(|_| "counting scope edges failed".to_string())?;
    let mut scope_counts: std::collections::HashMap<String, (u64, u64)> =
        std::collections::HashMap::with_capacity(miss_ids.len());
    for row in &count_rows {
        let scope_id = row
            .get_by_name::<String, &str>("bucket_id")
            .map_err(|_| "scope edge count bucket is malformed".to_string())?
            .ok_or_else(|| "scope edge count bucket is null".to_string())?;
        let total = row
            .get_by_name::<i64, &str>("total_count")
            .map_err(|_| "scope edge count is malformed".to_string())?
            .and_then(|v| u64::try_from(v).ok())
            .ok_or_else(|| "scope edge count is invalid".to_string())?;
        let missing = row
            .get_by_name::<i64, &str>("missing_identity_count")
            .map_err(|_| "scope edge missing identity count is malformed".to_string())?
            .and_then(|v| u64::try_from(v).ok())
            .ok_or_else(|| "scope edge missing identity count is invalid".to_string())?;
        scope_counts.insert(scope_id, (total, missing));
    }

    let mut indexed_misses = Vec::new();
    let mut legacy_misses = Vec::new();
    let mut fills = Vec::new();
    for scope_id in &miss_ids {
        match scope_counts.get(scope_id).copied() {
            None | Some((0, _)) => {
                let writer =
                    synchro_core::checksum::ScopeDigestWriter::new(schema_hash, scope_id, 0)
                        .map_err(|error| {
                            format!("initializing empty scope {scope_id:?} digest: {error}")
                        })?;
                let digest = writer.finish().map_err(|error| {
                    format!("computing empty scope {scope_id:?} digest: {error}")
                })?;
                if let Some(Some(edge_change_xid)) = misses.get(scope_id) {
                    fills.push(serde_json::json!({
                        "scope_id": scope_id.as_str(),
                        "edge_change_xid": edge_change_xid.as_str(),
                        "schema_hash": schema_hash.to_lower_hex(),
                        "digest": digest.to_lower_hex(),
                    }));
                }
                checksums.insert(scope_id.clone(), ChecksumObject::new(digest));
            }
            Some((_, 0)) => indexed_misses.push(scope_id.clone()),
            Some((_, _)) => legacy_misses.push(scope_id.clone()),
        }
    }

    // Fast path: stream indexed edges in bounded 1024-row cursor chunks in
    // (bucket_id, row_identity) order directly into ScopeDigestWriter.
    if !indexed_misses.is_empty() {
        const DIGEST_CURSOR_FETCH_SIZE: i64 = 1024;
        let mut active_scope: Option<(String, synchro_core::checksum::ScopeDigestWriter)> = None;
        snapshot
            .for_each_chunk::<String, _>(
                "SELECT bucket_id, checksum, row_identity
                 FROM synchro.sync_bucket_edges
                 WHERE bucket_id = ANY($1)
                   AND row_identity IS NOT NULL
                 ORDER BY bucket_id COLLATE \"C\", row_identity",
                &[indexed_misses.into()],
                DIGEST_CURSOR_FETCH_SIZE,
                |edge_rows| {
                    for row in edge_rows {
                        let scope_id = row
                            .get_by_name::<String, &str>("bucket_id")
                            .map_err(|_| "scope edge bucket is malformed".to_string())?
                            .ok_or_else(|| "scope edge bucket is null".to_string())?;
                        let digest = decode_digest(
                            row.get_by_name::<Vec<u8>, &str>("checksum")
                                .map_err(|_| "scope edge row digest is malformed".to_string())?
                                .ok_or_else(|| "scope edge row digest is null".to_string())?,
                            "scope edge row digest must contain exactly 32 octets",
                        )?;
                        let identity = row
                            .get_by_name::<Vec<u8>, &str>("row_identity")
                            .map_err(|_| "scope edge row identity is malformed".to_string())?
                            .filter(|b| !b.is_empty())
                            .ok_or_else(|| {
                                "indexed scope edge row identity is missing".to_string()
                            })?;
                        if active_scope
                            .as_ref()
                            .is_some_and(|(cur, _)| cur != &scope_id)
                        {
                            let (finished_scope, writer) = active_scope.take().unwrap();
                            let scope_digest = writer.finish().map_err(|error| {
                                format!("computing scope {finished_scope:?} digest: {error}")
                            })?;
                            if let Some(Some(edge_change_xid)) = misses.get(&finished_scope) {
                                fills.push(serde_json::json!({
                                    "scope_id": finished_scope.as_str(),
                                    "edge_change_xid": edge_change_xid.as_str(),
                                    "schema_hash": schema_hash.to_lower_hex(),
                                    "digest": scope_digest.to_lower_hex(),
                                }));
                            }
                            checksums.insert(finished_scope, ChecksumObject::new(scope_digest));
                        }
                        if active_scope.is_none() {
                            let expected_count = scope_counts
                                .get(&scope_id)
                                .map(|(total, _)| *total)
                                .ok_or_else(|| {
                                    format!("scope edge belongs to an unknown scope {scope_id:?}")
                                })?;
                            let writer = synchro_core::checksum::ScopeDigestWriter::new(
                                schema_hash,
                                &scope_id,
                                expected_count,
                            )
                            .map_err(|error| {
                                format!("initializing scope {scope_id:?} digest: {error}")
                            })?;
                            active_scope = Some((scope_id, writer));
                        }
                        if let Some((ref cur_scope, ref mut writer)) = active_scope {
                            writer.push(&identity, digest).map_err(|error| {
                                format!("streaming scope {cur_scope:?} digest: {error}")
                            })?;
                        }
                    }
                    Ok(())
                },
            )
            .map_err(|_| "loading indexed scope edges failed".to_string())??;
        if let Some((finished_scope, writer)) = active_scope.take() {
            let scope_digest = writer
                .finish()
                .map_err(|error| format!("computing scope {finished_scope:?} digest: {error}"))?;
            if let Some(Some(edge_change_xid)) = misses.get(&finished_scope) {
                fills.push(serde_json::json!({
                    "scope_id": finished_scope.as_str(),
                    "edge_change_xid": edge_change_xid.as_str(),
                    "schema_hash": schema_hash.to_lower_hex(),
                    "digest": scope_digest.to_lower_hex(),
                }));
            }
            checksums.insert(finished_scope, ChecksumObject::new(scope_digest));
        }
    }

    // Legacy fallback for scopes with unbackfilled NULL row_identity rows.
    if !legacy_misses.is_empty() {
        let edge_rows = snapshot
            .select(
                "SELECT bucket_id, relation_id::text AS relation_id, table_name, record_id,
                        checksum, row_identity
                 FROM synchro.sync_bucket_edges
                 WHERE bucket_id = ANY($1)",
                &[legacy_misses.clone().into()],
            )
            .map_err(|_| "loading legacy scope edges failed".to_string())?;
        let mut entries_by_scope: std::collections::BTreeMap<String, Vec<(Vec<u8>, Sha256Digest)>> =
            legacy_misses
                .into_iter()
                .map(|scope_id| (scope_id, Vec::new()))
                .collect();
        for row in &edge_rows {
            let scope_id = row
                .get_by_name::<String, &str>("bucket_id")
                .map_err(|_| "scope edge bucket is malformed".to_string())?
                .ok_or_else(|| "scope edge bucket is null".to_string())?;
            let digest = decode_digest(
                row.get_by_name::<Vec<u8>, &str>("checksum")
                    .map_err(|_| "scope edge row digest is malformed".to_string())?
                    .ok_or_else(|| "scope edge row digest is null".to_string())?,
                "scope edge row digest must contain exactly 32 octets",
            )?;
            let identity_bytes = match row
                .get_by_name::<Vec<u8>, &str>("row_identity")
                .map_err(|_| "scope edge row identity is malformed".to_string())?
            {
                Some(bytes) if !bytes.is_empty() => bytes,
                _ => {
                    let table_name = row
                        .get_by_name::<String, &str>("table_name")
                        .map_err(|_| "scope edge table is malformed".to_string())?
                        .ok_or_else(|| "scope edge table is null".to_string())?;
                    let relation_id = row
                        .get_by_name::<String, &str>("relation_id")
                        .map_err(|_| "scope edge relation identity is malformed".to_string())?
                        .ok_or_else(|| "scope edge relation identity is null".to_string())?;
                    let record_id = row
                        .get_by_name::<String, &str>("record_id")
                        .map_err(|_| "scope edge record identity is malformed".to_string())?
                        .ok_or_else(|| "scope edge record identity is null".to_string())?;
                    let table = registry
                        .iter()
                        .find(|table| {
                            table.relation_id == relation_id && table.table_name == table_name
                        })
                        .ok_or_else(|| {
                            format!(
                                "scope edge relation {relation_id:?} and table {table_name:?} are not registered together"
                            )
                        })?;
                    let primary_key_json = row_primary_key_json(table, &record_id)?;
                    let canonical_table = canonical_table(table)?;
                    row_identity(
                        &canonical_table,
                        &serde_json::to_string(&primary_key_json)
                            .map_err(|error| format!("encoding scope row identity: {error}"))?,
                    )
                    .map_err(|error| format!("computing scope row identity: {error}"))?
                    .into_bytes()
                }
            };
            entries_by_scope
                .get_mut(&scope_id)
                .ok_or_else(|| format!("scope edge belongs to an unknown scope {scope_id:?}"))?
                .push((identity_bytes, digest));
        }
        for (scope_id, mut entries) in entries_by_scope {
            entries.sort_by(|left, right| left.0.cmp(&right.0));
            let mut writer = synchro_core::checksum::ScopeDigestWriter::new(
                schema_hash,
                &scope_id,
                u64::try_from(entries.len())
                    .map_err(|_| "scope cardinality exceeds u64".to_string())?,
            )
            .map_err(|error| format!("initializing scope {scope_id:?} digest: {error}"))?;
            for (identity, digest) in entries {
                writer
                    .push(&identity, digest)
                    .map_err(|error| format!("streaming scope {scope_id:?} digest: {error}"))?;
            }
            let digest = writer
                .finish()
                .map_err(|error| format!("computing scope {scope_id:?} digest: {error}"))?;
            if let Some(Some(edge_change_xid)) = misses.get(&scope_id) {
                fills.push(serde_json::json!({
                    "scope_id": scope_id.as_str(),
                    "edge_change_xid": edge_change_xid.as_str(),
                    "schema_hash": schema_hash.to_lower_hex(),
                    "digest": digest.to_lower_hex(),
                }));
            }
            checksums.insert(scope_id, ChecksumObject::new(digest));
        }
    }

    Ok((checksums, fills))
}

fn flush_scope_digest_cache_fills(client: &mut SpiClient<'_>, fills: &[serde_json::Value]) {
    if fills.is_empty() {
        return;
    }
    // Best-effort conditional publication: SKIP LOCKED skips cache rows
    // already locked by concurrent WAL invalidations, and edge_change_xid
    // comparison ensures newer invalidations are never overwritten. Row locks
    // acquired on updated cache rows are held until the pull transaction commits.
    let _ = client.update(
        "WITH input AS (
             SELECT scope_id, edge_change_xid::xid8 AS edge_change_xid,
                    decode(schema_hash, 'hex') AS schema_hash,
                    decode(digest, 'hex') AS digest
             FROM jsonb_to_recordset($1::jsonb) AS fill(
                 scope_id text, edge_change_xid text, schema_hash text, digest text
             )
         ), locked AS (
             SELECT cache.scope_id, input.schema_hash, input.digest
             FROM synchro.sync_scope_digest_cache AS cache
             JOIN input
               ON cache.scope_id = input.scope_id
              AND cache.edge_change_xid = input.edge_change_xid
             WHERE cache.digest IS NULL
                OR cache.schema_hash IS DISTINCT FROM input.schema_hash
             FOR UPDATE OF cache SKIP LOCKED
         )
         UPDATE synchro.sync_scope_digest_cache AS cache
         SET schema_hash = locked.schema_hash,
             digest = locked.digest
         FROM locked
         WHERE cache.scope_id = locked.scope_id",
        None,
        &[pgrx::JsonB(serde_json::Value::Array(fills.to_vec())).into()],
    );
}

#[allow(dead_code)]
pub(crate) fn compute_bucket_checksums(
    client: &mut SpiClient<'_>,
    bucket_ids: &[String],
) -> Result<std::collections::HashMap<String, ChecksumObject>, String> {
    let registry = crate::registry::load_registry_from_client(client)
        .map_err(|_| "loading active registry for scope digest failed".to_string())?;
    let (schema_version, schema_hash) = get_latest_schema(client);
    if schema_version <= 0 || schema_hash.is_empty() {
        return Err("current immutable schema is missing".to_string());
    }
    let schema_hash = SchemaHash::from_lower_hex(&schema_hash)
        .map_err(|error| format!("current immutable schema hash is invalid: {error}"))?;
    let mut pending: std::collections::BTreeSet<String> = bucket_ids.iter().cloned().collect();
    let mut checksums = std::collections::HashMap::with_capacity(pending.len());
    let mut fill_attempts = 0;

    while !pending.is_empty() {
        let pending_ids = pending.iter().cloned().collect::<Vec<_>>();
        let cache_rows = client
            .select(
                "SELECT scope_id, edge_change_xid::text AS edge_change_xid, schema_hash, digest
                 FROM synchro.sync_scope_digest_cache
                 WHERE scope_id = ANY($1)",
                None,
                &[pending_ids.into()],
            )
            .map_err(|_| "loading scope digest cache failed".to_string())?;
        let mut cache_by_scope = std::collections::HashMap::with_capacity(cache_rows.len());
        for row in cache_rows {
            let scope_id = row
                .get_by_name::<String, &str>("scope_id")
                .map_err(|_| "scope digest cache scope is malformed".to_string())?
                .ok_or_else(|| "scope digest cache scope is null".to_string())?;
            let edge_change_xid = row
                .get_by_name::<String, &str>("edge_change_xid")
                .map_err(|_| "scope digest cache change identity is malformed".to_string())?
                .ok_or_else(|| "scope digest cache change identity is null".to_string())?;
            let cached_schema_hash = row
                .get_by_name::<Vec<u8>, &str>("schema_hash")
                .map_err(|_| "scope digest cache schema hash is malformed".to_string())?;
            let cached_digest = row
                .get_by_name::<Vec<u8>, &str>("digest")
                .map_err(|_| "scope digest cache value is malformed".to_string())?;
            cache_by_scope.insert(
                scope_id,
                (edge_change_xid, cached_schema_hash, cached_digest),
            );
        }

        let mut misses = std::collections::BTreeMap::new();
        for scope_id in &pending {
            match cache_by_scope.get(scope_id) {
                Some((_, Some(cached_schema_hash), Some(cached_digest)))
                    if cached_schema_hash.as_slice() == schema_hash.as_bytes() =>
                {
                    let digest = decode_digest(
                        cached_digest.clone(),
                        "cached scope digest must contain exactly 32 octets",
                    )?;
                    checksums.insert(scope_id.clone(), ChecksumObject::new(digest));
                }
                Some((edge_change_xid, _, _)) => {
                    misses.insert(scope_id.clone(), Some(edge_change_xid.clone()));
                }
                None => {
                    misses.insert(scope_id.clone(), None);
                }
            }
        }
        if misses.is_empty() {
            break;
        }
        if fill_attempts == 2 {
            return Err("scope edges changed while computing digests".to_string());
        }
        fill_attempts += 1;

        let miss_ids = misses.keys().cloned().collect::<Vec<_>>();
        let edge_rows = client
            .select(
                "SELECT bucket_id, relation_id::text AS relation_id, table_name, record_id, checksum
                 FROM synchro.sync_bucket_edges
                 WHERE bucket_id = ANY($1)
                 ORDER BY bucket_id, table_name, record_id",
                None,
                &[miss_ids.into()],
            )
            .map_err(|_| "loading scope edges failed".to_string())?;
        let mut entries_by_scope: std::collections::BTreeMap<String, Vec<ScopeDigestEntry>> =
            misses
                .keys()
                .cloned()
                .map(|scope_id| (scope_id, Vec::new()))
                .collect();
        for row in edge_rows {
            let scope_id = row
                .get_by_name::<String, &str>("bucket_id")
                .map_err(|_| "scope edge bucket is malformed".to_string())?
                .ok_or_else(|| "scope edge bucket is null".to_string())?;
            let table_name = row
                .get_by_name::<String, &str>("table_name")
                .map_err(|_| "scope edge table is malformed".to_string())?
                .ok_or_else(|| "scope edge table is null".to_string())?;
            let relation_id = row
                .get_by_name::<String, &str>("relation_id")
                .map_err(|_| "scope edge relation identity is malformed".to_string())?
                .ok_or_else(|| "scope edge relation identity is null".to_string())?;
            let record_id = row
                .get_by_name::<String, &str>("record_id")
                .map_err(|_| "scope edge record identity is malformed".to_string())?
                .ok_or_else(|| "scope edge record identity is null".to_string())?;
            let digest = decode_digest(
                row.get_by_name::<Vec<u8>, &str>("checksum")
                    .map_err(|_| "scope edge row digest is malformed".to_string())?
                    .ok_or_else(|| "scope edge row digest is null".to_string())?,
                "scope edge row digest must contain exactly 32 octets",
            )?;
            let table = registry
                .iter()
                .find(|table| table.relation_id == relation_id && table.table_name == table_name)
                .ok_or_else(|| {
                    format!(
                        "scope edge relation {relation_id:?} and table {table_name:?} are not registered together"
                    )
                })?;
            let primary_key_json = row_primary_key_json(table, &record_id)?;
            let canonical_table = canonical_table(table)?;
            let identity = row_identity(
                &canonical_table,
                &serde_json::to_string(&primary_key_json)
                    .map_err(|error| format!("encoding scope row identity: {error}"))?,
            )
            .map_err(|error| format!("computing scope row identity: {error}"))?;
            entries_by_scope
                .get_mut(&scope_id)
                .ok_or_else(|| format!("scope edge belongs to an unknown scope {scope_id:?}"))?
                .push(ScopeDigestEntry::new(identity, digest));
        }

        let mut computed = std::collections::HashMap::with_capacity(misses.len());
        let mut fills = Vec::with_capacity(misses.len());
        for (scope_id, entries) in entries_by_scope {
            let digest = synchro_core::checksum::scope_digest(schema_hash, &scope_id, &entries)
                .map_err(|error| format!("computing scope {scope_id:?} digest: {error}"))?;
            fills.push(serde_json::json!({
                "scope_id": scope_id.as_str(),
                "edge_change_xid": misses.get(&scope_id).expect("cache miss scope"),
                "schema_hash": schema_hash.to_lower_hex(),
                "digest": digest.to_lower_hex(),
            }));
            computed.insert(scope_id, ChecksumObject::new(digest));
        }
        let installed = client
            .update(
                "WITH input AS (
                     SELECT scope_id, edge_change_xid, schema_hash, digest
                     FROM jsonb_to_recordset($1::jsonb) AS fill(
                         scope_id text, edge_change_xid text, schema_hash text, digest text
                     )
                 ), updated AS (
                     UPDATE synchro.sync_scope_digest_cache AS cache
                     SET schema_hash = decode(input.schema_hash, 'hex'),
                         digest = decode(input.digest, 'hex')
                     FROM input
                     WHERE input.edge_change_xid IS NOT NULL
                       AND cache.scope_id = input.scope_id
                       AND cache.edge_change_xid = input.edge_change_xid::xid8
                     RETURNING cache.scope_id
                 ), inserted AS (
                     INSERT INTO synchro.sync_scope_digest_cache (
                         scope_id, edge_change_xid, schema_hash, digest
                     )
                     SELECT input.scope_id, pg_current_xact_id(),
                            decode(input.schema_hash, 'hex'), decode(input.digest, 'hex')
                     FROM input
                     WHERE input.edge_change_xid IS NULL
                     ON CONFLICT (scope_id) DO NOTHING
                     RETURNING scope_id
                 )
                 SELECT scope_id FROM updated
                 UNION ALL
                 SELECT scope_id FROM inserted",
                None,
                &[pgrx::JsonB(serde_json::Value::Array(fills)).into()],
            )
            .map_err(|_| "storing scope digest cache failed".to_string())?;
        let mut installed_scopes = std::collections::HashSet::with_capacity(installed.len());
        for row in installed {
            let scope_id = row
                .get_by_name::<String, &str>("scope_id")
                .map_err(|_| "stored scope digest cache key is malformed".to_string())?
                .ok_or_else(|| "stored scope digest cache key is null".to_string())?;
            installed_scopes.insert(scope_id);
        }
        for scope_id in &installed_scopes {
            let checksum = computed
                .remove(scope_id)
                .ok_or_else(|| format!("stored an unknown scope digest {scope_id:?}"))?;
            checksums.insert(scope_id.clone(), checksum);
        }
        pending = misses
            .into_keys()
            .filter(|scope_id| !installed_scopes.contains(scope_id))
            .collect();
    }

    Ok(checksums)
}

pub(crate) fn contract_pk_value(
    registry: &[TableRegistration],
    table_name: &str,
    record_id: &str,
) -> serde_json::Value {
    let table = registry
        .iter()
        .find(|table| table.table_name == table_name)
        .unwrap_or_else(|| pgrx::error!("table {:?} is not registered", table_name));
    let value = row_primary_key_json(table, record_id)
        .unwrap_or_else(|error| pgrx::error!("invalid primary key for {}: {}", table_name, error));
    let mut object = serde_json::Map::new();
    object.insert(table.primary_key_field_id.clone(), value);
    serde_json::Value::Object(object)
}

/// Double-quote a SQL identifier, escaping internal double quotes.
pub(crate) fn pg_quote_ident(name: &str) -> String {
    let escaped = name.replace('"', "\"\"");
    format!("\"{}\"", escaped)
}
