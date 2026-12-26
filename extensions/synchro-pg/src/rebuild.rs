use pgrx::prelude::*;
use pgrx::spi::{SpiClient, SpiHeapTupleData};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use synchro_core::checksum::{ChecksumObject, SchemaHash};
use synchro_core::contract::{
    ErrorBody, ErrorResponse, ProtocolErrorCode, RebuildRecord, RebuildRequest, RebuildResponse,
};
use synchro_core::limits::MAX_REBUILD_LIMIT;

use crate::client::{acquire_client_identity_lock, load_client_connect_state, validate_schema_ref};
use crate::cursor_token::{
    issue_scope_cursor, parse_scope_cursor, ParsedScopeCursor, ScopeCursorContext,
};
use crate::pull::{schema_hash_for_generation, PreparedTable};
use crate::rebuild_token::{
    issue_rebuild_continuation, parse_rebuild_continuation, RebuildContinuation,
    RebuildContinuationInput,
};
use crate::registry::{load_registry_from_client, TableRegistration};
use crate::spi_helpers::{
    column_arrays, current_utc_timestamp, decode_digest, required_text, sized_batches,
};
use crate::stream_position::{StreamBoundary, StreamPosition};

const SESSION_COLUMNS: &str = "
    session_id::text AS session_id,
    user_id,
    client_id,
    rebuild_id::text AS rebuild_id,
    scope_id,
    client_generation,
    schema_version,
    schema_hash,
    stream_generation,
    membership_generation,
    retention_generation,
    boundary_position_kind,
    boundary_commit_lsn::text AS boundary_commit_lsn,
    boundary_event_ordinal,
    boundary_effect_ordinal,
    accepted_write_epoch,
    page_limit,
    snapshot_checksum,
    staged_row_count, storage_version, last_issued_ordinal,
    to_char(expires_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"') AS expires_at,
    expires_at <= now() AS expired";

#[derive(Clone)]
struct RebuildClientState {
    bucket_subs: Vec<String>,
    client_generation: i64,
    accepted_write_epoch: i64,
}

#[derive(Clone)]
struct ScopeBinding {
    floor: StreamPosition,
    stream_generation: String,
    membership_generation: i64,
    retention_generation: i64,
}

#[derive(Clone)]
struct RebuildSession {
    session_id: String,
    user_id: String,
    client_id: String,
    rebuild_id: String,
    scope_id: String,
    client_generation: i64,
    schema_version: i64,
    schema_hash: String,
    stream_generation: String,
    membership_generation: i64,
    retention_generation: i64,
    boundary: StreamPosition,
    accepted_write_epoch: i64,
    page_limit: i64,
    snapshot_checksum: ChecksumObject,
    staged_row_count: i64,
    storage_version: i16,
    last_issued_ordinal: Option<i64>,
    expires_at: String,
    expired: bool,
}

struct StagedRecord {
    row_identity: Vec<u8>,
    table: String,
    checksum: ChecksumObject,
    encoded: Vec<u8>,
}

enum RebuildOutput {
    Immediate(pgrx::JsonB),
    Canonical(Vec<u8>),
}

fn canonical_bytes(value: &impl serde::Serialize) -> Result<Vec<u8>, String> {
    serde_json_canonicalizer::to_vec(value)
        .map_err(|error| format!("encoding canonical rebuild JSON: {error}"))
}

/// Rebuild one assigned scope from an immutable, durable projection snapshot.
#[pg_extern(name = "synchro_rebuild")]
fn synchro_rebuild_contract(p_user_id: &str, p_request: pgrx::JsonB) -> pgrx::JsonB {
    match rebuild(p_user_id, p_request) {
        RebuildOutput::Immediate(response) => response,
        RebuildOutput::Canonical(bytes) => pgrx::JsonB(
            serde_json::from_slice(&bytes)
                .unwrap_or_else(|_| pgrx::error!("invalid canonical rebuild response")),
        ),
    }
}

#[pg_extern]
fn synchro_rebuild_wire(p_user_id: &str, p_request: pgrx::JsonB) -> Vec<u8> {
    // The SQL entry point starts with an empty path. Resolve shared SPI queries
    // only in trusted schemas, with temporary objects last. The function SET
    // clause restores the caller's path on exit, including error exits.
    Spi::run("SELECT pg_catalog.set_config('search_path', 'pg_catalog, synchro, pg_temp', true)")
        .unwrap_or_else(|_| pgrx::error!("setting rebuild search path failed"));
    match rebuild(p_user_id, p_request) {
        RebuildOutput::Immediate(response) => canonical_bytes(&response.0)
            .unwrap_or_else(|_| pgrx::error!("encoding rebuild response failed")),
        RebuildOutput::Canonical(bytes) => bytes,
    }
}

fn rebuild(p_user_id: &str, p_request: pgrx::JsonB) -> RebuildOutput {
    if p_user_id.is_empty() {
        return protocol_error_response(
            ProtocolErrorCode::AuthRequired,
            "authentication is required",
            false,
        );
    }

    let request: RebuildRequest = match serde_json::from_value(p_request.0) {
        Ok(request) => request,
        Err(_) => return invalid_request_response(),
    };
    if request.validate().is_err() || request.limit > i64::from(MAX_REBUILD_LIMIT) {
        return invalid_request_response();
    }

    Spi::connect_mut(|client| {
        client
            .update(
                "SELECT set_config('app.user_id', $1, true)",
                None,
                &[p_user_id.into()],
            )
            .unwrap_or_else(|_| pgrx::error!("setting rebuild identity failed"));
        crate::registry::acquire_registry_read_lock(client)
            .unwrap_or_else(|error| pgrx::error!("locking active registry: {error}"));
        acquire_client_identity_lock(client, p_user_id, &request.client_id);
        lock_rebuild_identity(client, p_user_id, &request.client_id, &request.rebuild_id);

        let connected = match load_client_connect_state(client, p_user_id, &request.client_id) {
            Ok(state) => state,
            Err(error) => return RebuildOutput::Immediate(error),
        };
        if request.client_generation != connected.client_generation {
            return RebuildOutput::Immediate(crate::client::client_generation_expired_response(
                connected.client_generation,
            ));
        }
        if let Err(error) = validate_schema_ref(client, &request.schema) {
            return RebuildOutput::Immediate(error);
        }
        let client_state = match load_rebuild_client_state(client, p_user_id, &request.client_id) {
            Ok(Some(state)) => state,
            Ok(None) => return invalid_request_response(),
            Err(_) => return integrity_failure_with_log("loading client state"),
        };
        if request.client_generation != client_state.client_generation {
            return RebuildOutput::Immediate(crate::client::client_generation_expired_response(
                client_state.client_generation,
            ));
        }
        let authoritative_scopes = crate::client::load_authoritative_scopes(client, p_user_id);
        let scope_authorized = client_state.bucket_subs.contains(&request.scope)
            && authoritative_scopes.contains(&request.scope);

        if scope_authorized {
            if let Err(error) =
                crate::pull::lock_scope_states(client, std::slice::from_ref(&request.scope))
            {
                pgrx::warning!("rebuild locking scope state failed: {}", error);
                return integrity_failure_response();
            }
        }

        let continuation = match request.cursor.as_deref() {
            Some(cursor) => match parse_rebuild_continuation(client, cursor) {
                Ok(continuation)
                    if continuation.matches_request(
                        p_user_id,
                        &request.client_id,
                        &request.scope,
                        &request.rebuild_id,
                        request.limit,
                    ) =>
                {
                    Some(continuation)
                }
                _ => return invalid_request_response(),
            },
            None => None,
        };

        let session = match continuation.as_ref() {
            Some(continuation) => match load_session_by_id(client, &continuation.session_id) {
                Ok(Some(session)) => Some(session),
                Ok(None) => return rebuild_restart_response(&request.scope),
                Err(_) => return integrity_failure_response(),
            },
            None => match load_session_by_rebuild(
                client,
                p_user_id,
                &request.client_id,
                &request.rebuild_id,
            ) {
                Ok(session) => session,
                Err(_) => return integrity_failure_response(),
            },
        };

        if let Some(session) = session {
            if !session_identity_matches_request(&session, p_user_id, &request) {
                return invalid_request_response();
            }
            if let Some(continuation) = continuation.as_ref() {
                if !continuation_matches_session(continuation, &session) {
                    return invalid_request_response();
                }
            }
            if !scope_authorized {
                return rebuild_restart_response(&request.scope);
            }
            let snapshot = crate::read_snapshot::PinnedReadSnapshot::capture(client);
            let snapshot_scopes =
                crate::client::load_authoritative_scopes_snapshot(client, &snapshot, p_user_id);
            if !snapshot_scopes.contains(&request.scope) {
                snapshot.release();
                return rebuild_restart_response(&request.scope);
            }
            let boundary =
                match crate::stream_position::load_materialized_boundary_snapshot(&snapshot) {
                    Ok(boundary) => boundary,
                    Err(_) => {
                        snapshot.release();
                        return integrity_failure_response();
                    }
                };
            let scope_binding = match load_scope_binding(client, &request.scope) {
                Ok(Some(binding)) => binding,
                Ok(None) => {
                    snapshot.release();
                    return rebuild_restart_response(&request.scope);
                }
                Err(_) => {
                    snapshot.release();
                    return integrity_failure_response();
                }
            };
            if !session_is_current(&session, &request, &client_state, &scope_binding, &boundary) {
                snapshot.release();
                return rebuild_restart_response(&request.scope);
            }
            if crate::pull::client_has_pending_fence_snapshot(
                &snapshot,
                p_user_id,
                &request.client_id,
            ) {
                snapshot.release();
                return protocol_error_response(
                    ProtocolErrorCode::CapturePending,
                    "accepted writes are pending capture",
                    true,
                );
            }
            snapshot.release();
            let row_ordinal = continuation
                .as_ref()
                .map(|continuation| continuation.next_row_ordinal)
                .unwrap_or(0);
            return match load_stored_page(client, &session, row_ordinal) {
                Ok(Some(response)) => response_json(response),
                Ok(None) if continuation.is_some() => {
                    match create_page(client, p_user_id, &session, row_ordinal) {
                        Ok(response) => response,
                        Err(_) => integrity_failure_response(),
                    }
                }
                Ok(None) => integrity_failure_response(),
                Err(_) => integrity_failure_response(),
            };
        }

        if continuation.is_some() || !scope_authorized {
            return invalid_request_response();
        }
        let snapshot = crate::read_snapshot::PinnedReadSnapshot::capture(client);
        let snapshot_scopes =
            crate::client::load_authoritative_scopes_snapshot(client, &snapshot, p_user_id);
        if !snapshot_scopes.contains(&request.scope) {
            snapshot.release();
            return invalid_request_response();
        }
        if crate::pull::client_has_pending_fence_snapshot(&snapshot, p_user_id, &request.client_id)
        {
            snapshot.release();
            return protocol_error_response(
                ProtocolErrorCode::CapturePending,
                "accepted writes are pending capture",
                true,
            );
        }
        let boundary = match crate::stream_position::load_materialized_boundary_snapshot(&snapshot)
        {
            Ok(boundary) => boundary,
            Err(_) => {
                snapshot.release();
                return integrity_failure_with_log("loading boundary");
            }
        };
        let scope_binding = match load_scope_binding(client, &request.scope) {
            Ok(Some(binding)) => binding,
            Ok(None) => {
                snapshot.release();
                return integrity_failure_response();
            }
            Err(_) => {
                snapshot.release();
                return integrity_failure_with_log("loading scope state");
            }
        };
        if scope_binding.stream_generation != boundary.stream_generation
            || boundary.position < scope_binding.floor
        {
            snapshot.release();
            return integrity_failure_response();
        }
        let registry = match load_registry_from_client(client) {
            Ok(registry) => registry,
            Err(_) => {
                snapshot.release();
                return integrity_failure_with_log("loading registry");
            }
        };
        let (staged_records, checksum) = match stage_records(
            client,
            &snapshot,
            &registry,
            &request.scope,
            &request.schema.hash,
            &boundary,
        ) {
            Ok(staged) => staged,
            Err(_) => {
                snapshot.release();
                return integrity_failure_with_log("staging snapshot");
            }
        };
        snapshot.release();
        let chunks = pack_chunks(&staged_records, request.limit as usize);
        let session = create_session(
            client,
            p_user_id,
            &request,
            &client_state,
            &scope_binding,
            &boundary,
            checksum,
            &staged_records,
            if chunks.is_some() { 2 } else { 1 },
        )
        .unwrap_or_else(|_| pgrx::error!("creating rebuild session failed"));
        if let Some(chunks) = chunks {
            drop(staged_records);
            insert_chunks(&session, &chunks)
                .unwrap_or_else(|error| pgrx::error!("staging rebuild snapshot: {error}"));
            let count = page_count(&session, 0).expect("valid first page");
            let records = join_chunks(
                chunks
                    .into_iter()
                    .take_while(|chunk| chunk.first < count as i64),
                0,
                count,
            )
            .unwrap_or_else(|error| pgrx::error!("assembling first rebuild page: {error}"));
            issue_chunk_page(client, &session, 0, records)
        } else {
            insert_staged_records(client, &session, &staged_records)
                .unwrap_or_else(|error| pgrx::error!("staging rebuild snapshot: {error}"));
            create_page(client, p_user_id, &session, 0)
        }
        .unwrap_or_else(|error| pgrx::error!("creating first rebuild page: {error}"))
    })
}

fn lock_rebuild_identity(
    client: &mut SpiClient<'_>,
    user_id: &str,
    client_id: &str,
    rebuild_id: &str,
) {
    client
        .update(
            "SELECT pg_advisory_xact_lock(
                 hashtextextended(jsonb_build_array($1::text, $2::text, $3::text)::text, 0)
             )",
            None,
            &[user_id.into(), client_id.into(), rebuild_id.into()],
        )
        .unwrap_or_else(|error| pgrx::error!("locking rebuild identity: {error}"));
}

fn load_rebuild_client_state(
    client: &SpiClient<'_>,
    user_id: &str,
    client_id: &str,
) -> Result<Option<RebuildClientState>, String> {
    let rows = client
        .select(
            "SELECT bucket_subs, client_generation, accepted_write_epoch
             FROM sync_clients
             WHERE user_id = $1 AND client_id = $2 AND is_active = true
             FOR SHARE",
            None,
            &[user_id.into(), client_id.into()],
        )
        .map_err(|error| format!("locking rebuild client state: {error}"))?;
    let Some(row) = rows.into_iter().next() else {
        return Ok(None);
    };
    let bucket_subs = row
        .get_by_name::<Vec<String>, &str>("bucket_subs")
        .map_err(|error| format!("reading rebuild scope assignments: {error}"))?
        .ok_or_else(|| "rebuild scope assignments are missing".to_string())?;
    let client_generation = row
        .get_by_name::<i64, &str>("client_generation")
        .map_err(|error| format!("reading rebuild client generation: {error}"))?
        .filter(|generation| *generation > 0)
        .ok_or_else(|| "rebuild client generation is invalid".to_string())?;
    let accepted_write_epoch = row
        .get_by_name::<i64, &str>("accepted_write_epoch")
        .map_err(|error| format!("reading rebuild accepted-write epoch: {error}"))?
        .filter(|epoch| *epoch > 0)
        .ok_or_else(|| "rebuild accepted-write epoch is invalid".to_string())?;
    Ok(Some(RebuildClientState {
        bucket_subs,
        client_generation,
        accepted_write_epoch,
    }))
}

fn load_scope_binding(
    client: &SpiClient<'_>,
    scope_id: &str,
) -> Result<Option<ScopeBinding>, String> {
    let rows = client
        .select(
            "SELECT stream_generation, membership_generation, retention_generation,
                    floor_position_kind, floor_commit_lsn::text, floor_event_ordinal, floor_effect_ordinal
             FROM sync_scope_state
             WHERE scope_id = $1
             FOR SHARE",
            None,
            &[scope_id.into()],
        )
        .map_err(|error| format!("locking rebuild scope state: {error}"))?;
    let Some(row) = rows.into_iter().next() else {
        return Ok(None);
    };
    let stream_generation = row
        .get_by_name::<String, &str>("stream_generation")
        .map_err(|error| format!("reading rebuild scope stream generation: {error}"))?
        .filter(|generation| !generation.is_empty())
        .ok_or_else(|| "rebuild scope stream generation is missing".to_string())?;
    let membership_generation = row
        .get_by_name::<i64, &str>("membership_generation")
        .map_err(|error| format!("reading rebuild membership generation: {error}"))?
        .filter(|generation| *generation > 0)
        .ok_or_else(|| "rebuild membership generation is invalid".to_string())?;
    let retention_generation = row
        .get_by_name::<i64, &str>("retention_generation")
        .map_err(|error| format!("reading rebuild retention generation: {error}"))?
        .filter(|generation| *generation > 0)
        .ok_or_else(|| "rebuild retention generation is invalid".to_string())?;
    let floor = StreamPosition::from_sql_parts(
        &required_text(&row, "floor_position_kind", "rebuild ")?,
        row.get_by_name::<String, _>("floor_commit_lsn")
            .map_err(|e| e.to_string())?
            .as_deref(),
        row.get_by_name("floor_event_ordinal")
            .map_err(|e| e.to_string())?,
        row.get_by_name("floor_effect_ordinal")
            .map_err(|e| e.to_string())?,
    )?;
    Ok(Some(ScopeBinding {
        floor,
        stream_generation,
        membership_generation,
        retention_generation,
    }))
}

fn load_session_by_id(
    client: &SpiClient<'_>,
    session_id: &str,
) -> Result<Option<RebuildSession>, String> {
    let query = format!(
        "SELECT {SESSION_COLUMNS}
         FROM sync_rebuild_sessions
         WHERE session_id = $1::uuid
         FOR SHARE"
    );
    let rows = client
        .select(&query, None, &[session_id.into()])
        .map_err(|error| format!("loading rebuild session: {error}"))?;
    rows.into_iter().next().map(parse_session).transpose()
}

fn load_session_by_rebuild(
    client: &SpiClient<'_>,
    user_id: &str,
    client_id: &str,
    rebuild_id: &str,
) -> Result<Option<RebuildSession>, String> {
    let query = format!(
        "SELECT {SESSION_COLUMNS}
         FROM sync_rebuild_sessions
         WHERE user_id = $1 AND client_id = $2 AND rebuild_id = $3::uuid
         FOR SHARE"
    );
    let rows = client
        .select(
            &query,
            None,
            &[user_id.into(), client_id.into(), rebuild_id.into()],
        )
        .map_err(|error| format!("loading rebuild session: {error}"))?;
    rows.into_iter().next().map(parse_session).transpose()
}

fn parse_session(row: SpiHeapTupleData<'_>) -> Result<RebuildSession, String> {
    let session_id = required_text(&row, "session_id", "rebuild ")?;
    let user_id = required_text(&row, "user_id", "rebuild ")?;
    let client_id = required_text(&row, "client_id", "rebuild ")?;
    let rebuild_id = required_text(&row, "rebuild_id", "rebuild ")?;
    let scope_id = required_text(&row, "scope_id", "rebuild ")?;
    let client_generation = required_positive_i64(&row, "client_generation")?;
    let schema_version = required_positive_i64(&row, "schema_version")?;
    let schema_hash = required_text(&row, "schema_hash", "rebuild ")?;
    let stream_generation = required_text(&row, "stream_generation", "rebuild ")?;
    let membership_generation = required_positive_i64(&row, "membership_generation")?;
    let retention_generation = required_positive_i64(&row, "retention_generation")?;
    let boundary_kind = required_text(&row, "boundary_position_kind", "rebuild ")?;
    let boundary_commit_lsn = row
        .get_by_name::<String, &str>("boundary_commit_lsn")
        .map_err(|error| format!("reading rebuild boundary commit LSN: {error}"))?;
    let boundary_event_ordinal = row
        .get_by_name::<i64, &str>("boundary_event_ordinal")
        .map_err(|error| format!("reading rebuild boundary event ordinal: {error}"))?;
    let boundary_effect_ordinal = row
        .get_by_name::<i32, &str>("boundary_effect_ordinal")
        .map_err(|error| format!("reading rebuild boundary effect ordinal: {error}"))?;
    let boundary = StreamPosition::from_sql_parts(
        &boundary_kind,
        boundary_commit_lsn.as_deref(),
        boundary_event_ordinal,
        boundary_effect_ordinal,
    )?;
    if !matches!(
        &boundary,
        StreamPosition::GenerationStart | StreamPosition::TransactionEnd { .. }
    ) {
        return Err("rebuild boundary is not a snapshot boundary".to_string());
    }
    let checksum = row
        .get_by_name::<Vec<u8>, &str>("snapshot_checksum")
        .map_err(|error| format!("reading rebuild snapshot checksum: {error}"))?
        .ok_or_else(|| "rebuild snapshot checksum is missing".to_string())?;
    let snapshot_checksum = ChecksumObject::new(decode_digest(
        checksum,
        "rebuild snapshot checksum must contain exactly 32 octets",
    )?);
    let staged_row_count = row
        .get_by_name::<i64, &str>("staged_row_count")
        .map_err(|error| format!("reading rebuild staged row count: {error}"))?
        .filter(|count| *count >= 0)
        .ok_or_else(|| "rebuild staged row count is invalid".to_string())?;
    Ok(RebuildSession {
        session_id,
        user_id,
        client_id,
        rebuild_id,
        scope_id,
        client_generation,
        schema_version,
        schema_hash,
        stream_generation,
        membership_generation,
        retention_generation,
        boundary,
        accepted_write_epoch: required_positive_i64(&row, "accepted_write_epoch")?,
        page_limit: required_positive_i64(&row, "page_limit")?,
        snapshot_checksum,
        staged_row_count,
        storage_version: row
            .get_by_name::<i16, _>("storage_version")
            .map_err(|e| e.to_string())?
            .filter(|version| matches!(version, 1 | 2))
            .ok_or("invalid rebuild storage version")?,
        last_issued_ordinal: row
            .get_by_name("last_issued_ordinal")
            .map_err(|e| e.to_string())?,
        expires_at: required_text(&row, "expires_at", "rebuild ")?,
        expired: row
            .get_by_name::<bool, &str>("expired")
            .map_err(|error| format!("reading rebuild session expiry: {error}"))?
            .ok_or_else(|| "rebuild session expiry is missing".to_string())?,
    })
}

fn session_identity_matches_request(
    session: &RebuildSession,
    user_id: &str,
    request: &RebuildRequest,
) -> bool {
    session.user_id == user_id
        && session.client_id == request.client_id
        && session.rebuild_id == request.rebuild_id
        && session.scope_id == request.scope
        && session.page_limit == request.limit
}

fn continuation_matches_session(
    continuation: &RebuildContinuation,
    session: &RebuildSession,
) -> bool {
    continuation.session_id == session.session_id
        && continuation.rebuild_id == session.rebuild_id
        && continuation.stream_generation == session.stream_generation
        && continuation.client_generation == session.client_generation
        && continuation.scope_id == session.scope_id
        && continuation.schema_hash == session.schema_hash
        && continuation.membership_generation == session.membership_generation
        && continuation.retention_generation == session.retention_generation
        && continuation.snapshot_boundary == session.boundary
        && continuation.page_limit == session.page_limit
        && continuation.accepted_write_epoch == session.accepted_write_epoch
        && continuation.expires_at == session.expires_at
        && continuation.next_row_ordinal > 0
        && continuation.next_row_ordinal % session.page_limit == 0
        && continuation.next_row_ordinal < session.staged_row_count
}

fn session_is_current(
    session: &RebuildSession,
    request: &RebuildRequest,
    client: &RebuildClientState,
    scope: &ScopeBinding,
    boundary: &StreamBoundary,
) -> bool {
    !session.expired
        && session.client_generation == client.client_generation
        && session.client_generation == request.client_generation
        && session.schema_version == request.schema.version
        && session.schema_hash == request.schema.hash
        && session.accepted_write_epoch == client.accepted_write_epoch
        && session.stream_generation == boundary.stream_generation
        && session.stream_generation == scope.stream_generation
        && session.membership_generation == scope.membership_generation
        && session.retention_generation == scope.retention_generation
        && session.boundary >= scope.floor
        && session.boundary <= boundary.position
}

fn verify_staged_record(
    row: crate::read_snapshot::SnapshotRow<'_, '_>,
    prepared_table: &PreparedTable<'_>,
    boundary: &StreamBoundary,
) -> Result<StagedRecord, String> {
    let table = prepared_table.registration;
    let table_name = row
        .get::<String>(2)
        .map_err(|error| format!("reading rebuild table_name: {error}"))?
        .filter(|value| !value.is_empty())
        .ok_or_else(|| "rebuild table_name is missing".to_string())?;
    let record_id = row
        .get::<String>(3)
        .map_err(|error| format!("reading rebuild record_id: {error}"))?
        .ok_or_else(|| "rebuild record_id is missing".to_string())?;
    if table.table_name != table_name {
        return Err("rebuild edge table identity is invalid".to_string());
    }
    let row_identity = row.get::<Vec<u8>>(4).map_err(|e| e.to_string())?;
    let edge_checksum = row
        .get::<Vec<u8>>(5)
        .map_err(|error| format!("reading rebuild edge checksum: {error}"))?
        .ok_or_else(|| "rebuild edge checksum is missing".to_string())?;
    let captured_checksum = row
        .get::<Vec<u8>>(9)
        .map_err(|error| format!("reading rebuild captured checksum: {error}"))?
        .ok_or_else(|| "rebuild captured row is missing".to_string())?;
    let row_checksum = decode_digest(
        captured_checksum,
        "rebuild captured checksum must contain exactly 32 octets",
    )?;
    if edge_checksum.as_slice() != row_checksum.as_bytes() {
        return Err("rebuild edge checksum differs from captured row".to_string());
    }
    let edge_version = row
        .get::<String>(6)
        .map_err(|error| format!("reading rebuild edge version: {error}"))?
        .filter(|version| !version.is_empty())
        .ok_or_else(|| "rebuild edge version is missing".to_string())?;
    let server_version = row
        .get::<String>(8)
        .map_err(|error| format!("reading rebuild captured version: {error}"))?
        .filter(|version| !version.is_empty())
        .ok_or_else(|| "rebuild captured version is missing".to_string())?;
    if edge_version != server_version {
        return Err("rebuild edge version differs from captured row".to_string());
    }
    let deleted = row
        .get::<bool>(10)
        .map_err(|error| format!("reading rebuild captured deletion state: {error}"))?
        .ok_or_else(|| "rebuild captured deletion state is missing".to_string())?;
    if deleted {
        return Err("rebuild edge references a captured tombstone".to_string());
    }
    let source_stream_generation = snapshot_required_text(&row, 11, "source_stream_generation")?;
    let captured_generation = snapshot_required_positive_i64(&row, 17, "registry_generation")?;
    if source_stream_generation != boundary.stream_generation
        || captured_generation != table.registry_generation
    {
        return Err("rebuild captured row binding is invalid".to_string());
    }
    let source_reset_id = row
        .get::<String>(14)
        .map_err(|error| format!("reading rebuild reset provenance: {error}"))?;
    if source_reset_id.is_some() {
        let reset_stream_generation = snapshot_required_text(&row, 15, "reset_stream_generation")?;
        let reset_lifecycle = snapshot_required_text(&row, 16, "reset_lifecycle")?;
        let source_commit_lsn = row
            .get::<String>(12)
            .map_err(|error| format!("reading rebuild source LSN: {error}"))?;
        let source_event_ordinal = row
            .get::<i64>(13)
            .map_err(|error| format!("reading rebuild source event ordinal: {error}"))?;
        if reset_stream_generation != boundary.stream_generation
            || !matches!(reset_lifecycle.as_str(), "activated" | "cleanup_complete")
            || source_commit_lsn.is_some()
            || source_event_ordinal.is_some()
        {
            return Err("rebuild reset baseline binding is invalid".to_string());
        }
    } else {
        let source_commit_lsn = snapshot_required_text(&row, 12, "source_commit_lsn")?;
        row.get::<i64>(13)
            .map_err(|error| format!("reading rebuild source event ordinal: {error}"))?
            .filter(|ordinal| *ordinal >= 0)
            .ok_or_else(|| "rebuild source event ordinal is invalid".to_string())?;
        let source_position = StreamPosition::transaction_end(&source_commit_lsn)?;
        if !matches!(&boundary.position, StreamPosition::TransactionEnd { .. })
            || source_position > boundary.position
        {
            return Err("rebuild captured row is outside the snapshot boundary".to_string());
        }
    }
    let row = row
        .get::<pgrx::JsonB>(7)
        .map_err(|error| format!("reading rebuild captured row: {error}"))?
        .map(|value| value.0)
        .filter(serde_json::Value::is_object)
        .ok_or_else(|| "rebuild captured row is missing".to_string())?;
    let canonical = prepared_table.canonicalize(row, &record_id, &server_version)?;
    if canonical.digest != row_checksum {
        return Err("rebuild captured row checksum does not match".to_string());
    }
    let pk = serde_json::Value::Object(serde_json::Map::from_iter([(
        table.primary_key_field_id.clone(),
        canonical.primary_key,
    )]));
    if row_identity
        .as_ref()
        .is_some_and(|identity| identity != &canonical.identity)
    {
        return Err("rebuild edge identity differs from captured row".into());
    }
    let record = RebuildRecord {
        table: table.table_id.clone(),
        pk,
        row: canonical.data,
        row_checksum: ChecksumObject::new(row_checksum),
        server_version,
    };
    stage_record(canonical.identity, record)
}

fn stage_record(row_identity: Vec<u8>, record: RebuildRecord) -> Result<StagedRecord, String> {
    record
        .validate()
        .map_err(|error| format!("invalid rebuild record: {error}"))?;
    Ok(StagedRecord {
        row_identity,
        encoded: encode_record(&record)
            .map_err(|error| format!("encoding rebuild record: {error}"))?,
        table: record.table,
        checksum: record.row_checksum,
    })
}

fn stage_records(
    client: &SpiClient<'_>,
    snapshot: &crate::read_snapshot::PinnedReadSnapshot<'_>,
    registry: &[TableRegistration],
    scope_id: &str,
    schema_hash: &str,
    boundary: &StreamBoundary,
) -> Result<(Vec<StagedRecord>, ChecksumObject), String> {
    let mut registrations = HashMap::with_capacity(registry.len());
    for table in registry {
        if registrations
            .insert(table.relation_id.as_str(), table)
            .is_some()
        {
            return Err("duplicate rebuild relation".to_string());
        }
    }
    let mut staged = Vec::new();
    let mut hashes = HashMap::new();
    let mut prepared = HashMap::new();
    snapshot
        .for_each_chunk(
            "SELECT edge.relation_id::text AS relation_id,
                    edge.table_name,
                    edge.record_id,
                    edge.row_identity AS edge_identity,
                    edge.checksum AS edge_checksum,
                    edge.row_version::text AS edge_row_version,
                    captured.row_data,
                    captured.row_version::text AS captured_row_version,
                    captured.checksum AS captured_checksum,
                    captured.deleted AS captured_deleted,
                     captured.source_stream_generation,
                     captured.source_commit_lsn::text AS source_commit_lsn,
                     captured.source_event_ordinal,
                     captured.source_reset_id::text AS source_reset_id,
                     source_reset.target_stream_generation AS reset_stream_generation,
                     source_reset.lifecycle AS reset_lifecycle,
                     captured.registry_generation
              FROM sync_bucket_edges edge
              LEFT JOIN sync_captured_rows captured
                ON captured.relation_id = edge.relation_id
               AND captured.record_id = edge.record_id
              LEFT JOIN sync_stream_resets source_reset
                ON source_reset.reset_id = captured.source_reset_id
             WHERE edge.bucket_id = $1",
            &[scope_id.into()],
            1000,
            |rows| -> Result<(), String> {
                rows.check_columns(&[
                    "relation_id",
                    "table_name",
                    "record_id",
                    "edge_identity",
                    "edge_checksum",
                    "edge_row_version",
                    "row_data",
                    "captured_row_version",
                    "captured_checksum",
                    "captured_deleted",
                    "source_stream_generation",
                    "source_commit_lsn",
                    "source_event_ordinal",
                    "source_reset_id",
                    "reset_stream_generation",
                    "reset_lifecycle",
                    "registry_generation",
                ])
                .map_err(|_| "invalid rebuild staging projection".to_string())?;
                for row in rows {
                    let relation_id = row
                        .get::<String>(1)
                        .map_err(|error| format!("reading rebuild relation_id: {error}"))?
                        .filter(|value| !value.is_empty())
                        .ok_or_else(|| "rebuild relation_id is missing".to_string())?;
                    let table = *registrations
                        .get(relation_id.as_str())
                        .ok_or_else(|| "rebuild edge relation is not registered".to_string())?;
                    let prepared_table = match prepared.entry(table.relation_id.as_str()) {
                        std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                        std::collections::hash_map::Entry::Vacant(entry) => {
                            let generation = table.registry_generation;
                            let hash = match hashes.entry(generation) {
                                std::collections::hash_map::Entry::Occupied(entry) => *entry.get(),
                                std::collections::hash_map::Entry::Vacant(entry) => {
                                    *entry.insert(schema_hash_for_generation(client, generation)?)
                                }
                            };
                            entry.insert(PreparedTable::new(table, hash)?)
                        }
                    };
                    staged.push(verify_staged_record(row, prepared_table, boundary)?);
                }
                Ok(())
            },
        )
        .map_err(|error| format!("loading rebuild source projections: {error}"))??;
    staged.sort_by(|left, right| {
        left.table
            .as_bytes()
            .cmp(right.table.as_bytes())
            .then_with(|| left.row_identity.cmp(&right.row_identity))
    });
    let schema_hash = SchemaHash::from_lower_hex(schema_hash)
        .map_err(|error| format!("rebuild schema hash is invalid: {error}"))?;
    let mut digest_writer = synchro_core::checksum::ScopeDigestWriter::new(
        schema_hash,
        scope_id,
        u64::try_from(staged.len())
            .map_err(|_| "rebuild staged row count exceeds u64".to_string())?,
    )
    .map_err(|error| format!("initializing rebuild snapshot checksum: {error}"))?;
    let mut by_identity = staged
        .iter()
        .map(|record| (record.row_identity.as_slice(), record.checksum.digest()))
        .collect::<Vec<_>>();
    // This sorted index spans the entire snapshot, including page boundaries.
    by_identity.sort_unstable_by(|left, right| left.0.cmp(right.0));
    if by_identity.windows(2).any(|pair| pair[0].0 == pair[1].0) {
        return Err("duplicate canonical rebuild identity".into());
    }
    for (identity, row_checksum) in by_identity {
        digest_writer
            .push(identity, row_checksum)
            .map_err(|error| format!("streaming rebuild snapshot checksum: {error}"))?;
    }
    let checksum = digest_writer
        .finish()
        .map_err(|error| format!("computing rebuild snapshot checksum: {error}"))?;
    Ok((staged, ChecksumObject::new(checksum)))
}

#[allow(clippy::too_many_arguments)]
fn create_session(
    client: &SpiClient<'_>,
    user_id: &str,
    request: &RebuildRequest,
    client_state: &RebuildClientState,
    scope_binding: &ScopeBinding,
    boundary: &StreamBoundary,
    checksum: ChecksumObject,
    staged_records: &[StagedRecord],
    storage_version: i16,
) -> Result<RebuildSession, String> {
    let staged_row_count = i64::try_from(staged_records.len())
        .map_err(|_| "rebuild staged row count exceeds int64".to_string())?;
    let boundary_lsn = boundary.position.commit_lsn();
    let rows = client
        .select(
            "INSERT INTO sync_rebuild_sessions (
                 user_id, client_id, rebuild_id, scope_id, client_generation,
                 schema_version, schema_hash, stream_generation,
                 membership_generation, retention_generation,
                 boundary_position_kind, boundary_commit_lsn,
                 boundary_event_ordinal, boundary_effect_ordinal,
                 accepted_write_epoch, page_limit, snapshot_checksum, staged_row_count, storage_version
             ) VALUES (
                 $1, $2, $3::uuid, $4, $5,
                 $6, $7, $8,
                 $9, $10,
                 $11, $12::pg_lsn,
                 NULL, NULL,
                 $13, $14, $15, $16, $17
             )
             RETURNING
                 session_id::text AS session_id,
                 user_id,
                 client_id,
                 rebuild_id::text AS rebuild_id,
                 scope_id,
                 client_generation,
                 schema_version,
                 schema_hash,
                 stream_generation,
                 membership_generation,
                 retention_generation,
                 boundary_position_kind,
                 boundary_commit_lsn::text AS boundary_commit_lsn,
                 boundary_event_ordinal,
                 boundary_effect_ordinal,
                 accepted_write_epoch,
                 page_limit,
                 snapshot_checksum,
                 staged_row_count, storage_version, last_issued_ordinal,
                 to_char(expires_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"') AS expires_at,
                 false AS expired",
            None,
            &[
                user_id.into(),
                request.client_id.as_str().into(),
                request.rebuild_id.as_str().into(),
                request.scope.as_str().into(),
                request.client_generation.into(),
                request.schema.version.into(),
                request.schema.hash.as_str().into(),
                boundary.stream_generation.as_str().into(),
                scope_binding.membership_generation.into(),
                scope_binding.retention_generation.into(),
                boundary.position.kind().into(),
                boundary_lsn.as_deref().into(),
                client_state.accepted_write_epoch.into(),
                request.limit.into(),
                checksum.digest().as_bytes().to_vec().into(),
                staged_row_count.into(),
                storage_version.into(),
            ],
        )
        .map_err(|error| format!("creating rebuild session: {error}"))?;
    rows.into_iter()
        .next()
        .ok_or_else(|| "rebuild session insert returned no row".to_string())
        .and_then(parse_session)
}

// The target bounds grouping. A single larger record stays intact. Payloads
// above the native wire budget retain the per-row legacy storage path.
const CHUNK_TARGET: usize = 1024 * 1024;
const MAX_CHUNK_BYTES: usize = 64 * 1024 * 1024;

struct Chunk {
    first: i64,
    count: i32,
    records: Vec<u8>,
    digest: [u8; 32],
}

// RFC 8785 orders these fixed members by UTF-16 code unit. The validated
// field maps normally contain only ASCII UUIDs in sorted order. Use the
// general encoder for other key orders, nested containers and binary64.
fn encode_fields(out: &mut Vec<u8>, fields: &serde_json::Value) -> serde_json::Result<()> {
    let object = fields.as_object().expect("validated rebuild object");
    let start = out.len();
    let mut previous = "";
    out.push(b'{');
    for (i, (key, value)) in object.iter().enumerate() {
        if !key.is_ascii() || key.as_str() <= previous {
            out.truncate(start);
            return serde_json_canonicalizer::to_writer(fields, out);
        }
        previous = key;
        if i != 0 {
            out.push(b',');
        }
        serde_json::to_writer(&mut *out, key)?;
        out.push(b':');
        match value {
            serde_json::Value::Number(_)
            | serde_json::Value::Object(_)
            | serde_json::Value::Array(_) => serde_json_canonicalizer::to_writer(value, out)?,
            _ => serde_json::to_writer(&mut *out, value)?,
        }
    }
    out.push(b'}');
    Ok(())
}

fn encode_record(record: &RebuildRecord) -> serde_json::Result<Vec<u8>> {
    let mut out = Vec::with_capacity(512);
    out.extend_from_slice(br#"{"pk":"#);
    encode_fields(&mut out, &record.pk)?;
    out.extend_from_slice(br#","row":"#);
    encode_fields(&mut out, &record.row)?;
    out.extend_from_slice(br#","row_checksum":{"algorithm":"sha256","digest":""#);
    out.extend_from_slice(record.row_checksum.digest().to_lower_hex().as_bytes());
    out.extend_from_slice(br#"","encoding":"hex","version":1},"server_version":"#);
    serde_json::to_writer(&mut out, &record.server_version)?;
    out.extend_from_slice(br#","table":"#);
    serde_json::to_writer(&mut out, &record.table)?;
    out.push(b'}');
    Ok(out)
}

fn pack_chunks(staged: &[StagedRecord], limit: usize) -> Option<Vec<Chunk>> {
    let mut chunks = Vec::with_capacity(staged.len().div_ceil(limit));
    let mut first = 0;
    for mut page in staged.chunks(limit) {
        while !page.is_empty() {
            let mut bytes = 2;
            let mut count = 0;
            for row in page {
                let size = row.encoded.len() + usize::from(count > 0);
                if count > 0 && bytes + size > CHUNK_TARGET {
                    break;
                }
                bytes += size;
                if bytes > MAX_CHUNK_BYTES {
                    return None;
                }
                count += 1;
            }
            let (rows, rest) = page.split_at(count);
            let mut records = Vec::with_capacity(bytes);
            records.push(b'[');
            for (index, row) in rows.iter().enumerate() {
                if index > 0 {
                    records.push(b',');
                }
                records.extend_from_slice(&row.encoded);
            }
            records.push(b']');
            chunks.push(Chunk {
                first,
                count: count as i32,
                digest: Sha256::digest(&records).into(),
                records,
            });
            first += count as i64;
            page = rest;
        }
    }
    Some(chunks)
}

fn insert_chunks(session: &RebuildSession, chunks: &[Chunk]) -> Result<(), String> {
    let mut next = 0;
    for chunk in chunks {
        if chunk.first != next
            || chunk.count <= 0
            || i64::from(chunk.count) > session.page_limit - next % session.page_limit
        {
            return Err("invalid rebuild chunk span".into());
        }
        next += i64::from(chunk.count);
    }
    if next != session.staged_row_count {
        return Err("incomplete rebuild snapshot".into());
    }
    for batch in
        crate::spi_helpers::sized_batches(chunks, 1000, |chunk| Ok(chunk.records.len() + 64))?
    {
        Spi::connect_mut(|client| -> Result<(), String> {
            let arrays = column_arrays!(
                batch,
                |chunk| starts = chunk.first,
                counts = chunk.count,
                payloads = chunk.records.as_slice(),
                hashes = chunk.digest.as_slice(),
            )?;
            let mut args = vec![session.session_id.as_str().into()];
            args.extend(arrays);
            let inserted = client
                .update(
                    "INSERT INTO synchro.sync_rebuild_chunks
                    (session_id, first_ordinal, row_count, format, records, content_sha256)
                 SELECT $1::uuid, first_ordinal, row_count, 1, records, digest
                 FROM unnest($2::bigint[], $3::integer[], $4::bytea[], $5::bytea[])
                    AS data(first_ordinal, row_count, records, digest)
                 RETURNING first_ordinal",
                    None,
                    &args,
                )
                .map_err(|e| format!("inserting rebuild chunks: {e}"))?;
            if inserted.len() != batch.len() {
                return Err("rebuild chunk insert count differs".into());
            }
            Ok(())
        })?;
    }
    Ok(())
}

fn join_chunks(
    chunks: impl Iterator<Item = Chunk>,
    start: i64,
    count: usize,
) -> Result<Vec<u8>, String> {
    let end = start + count as i64;
    let mut next = start;
    let mut records = Vec::new();
    for chunk in chunks {
        if chunk.first != next
            || chunk.count <= 0
            || i64::from(chunk.count) > end - next
            || !chunk.records.starts_with(b"[{")
            || !chunk.records.ends_with(b"}]")
            || chunk.digest != <[u8; 32]>::from(Sha256::digest(&chunk.records))
        {
            return Err("invalid rebuild chunk".into());
        }
        next += i64::from(chunk.count);
        if records.is_empty() {
            records = chunk.records;
        } else {
            records.pop();
            records.push(b',');
            records.extend_from_slice(&chunk.records[1..]);
        }
    }
    if next != end {
        return Err("missing rebuild chunk".into());
    }
    if records.is_empty() {
        records.extend_from_slice(b"[]");
    }
    Ok(records)
}

fn load_chunks(
    client: &SpiClient<'_>,
    session: &RebuildSession,
    start: i64,
    count: usize,
) -> Result<Vec<u8>, String> {
    let rows = client
        .select(
            "SELECT first_ordinal, row_count, format, records, content_sha256
             FROM synchro.sync_rebuild_chunks
             WHERE session_id = $1::uuid AND first_ordinal >= $2
               AND (first_ordinal < $3 OR $3 = $4)
             ORDER BY first_ordinal",
            None,
            &[
                session.session_id.as_str().into(),
                start.into(),
                (start + count as i64).into(),
                session.staged_row_count.into(),
            ],
        )
        .map_err(|e| format!("loading rebuild chunks: {e}"))?;
    let mut chunks = Vec::with_capacity(rows.len());
    for row in rows {
        if row.get::<i16>(3).map_err(|e| e.to_string())? != Some(1) {
            return Err("invalid rebuild chunk format".into());
        }
        chunks.push(Chunk {
            first: row
                .get(1)
                .map_err(|e| e.to_string())?
                .ok_or("missing chunk start")?,
            count: row
                .get(2)
                .map_err(|e| e.to_string())?
                .ok_or("missing chunk count")?,
            records: row
                .get(4)
                .map_err(|e| e.to_string())?
                .ok_or("missing chunk data")?,
            digest: row
                .get::<Vec<u8>>(5)
                .map_err(|e| e.to_string())?
                .ok_or("missing chunk digest")?
                .try_into()
                .map_err(|_| "invalid chunk digest")?,
        });
    }
    join_chunks(chunks.into_iter(), start, count)
}

// Both inputs are canonical. A literal quoted member cannot occur inside
// an escaped JSON string. Only replace the empty array in the typed envelope.
fn assemble_page(meta: &RebuildResponse, records: &[u8]) -> Result<Vec<u8>, String> {
    meta.validate().map_err(|e| e.to_string())?;
    if !meta.records.is_empty() {
        return Err("unexpected records in rebuild envelope".into());
    }
    let envelope = canonical_bytes(meta)?;
    let field = br#""records":[]"#;
    let offset = envelope
        .windows(field.len())
        .position(|window| window == field)
        .ok_or("missing rebuild records field")?
        + field.len()
        - 2;
    let mut bytes = Vec::with_capacity(envelope.len() + records.len() - 2);
    bytes.extend_from_slice(&envelope[..offset]);
    bytes.extend_from_slice(records);
    bytes.extend_from_slice(&envelope[offset + 2..]);
    Ok(bytes)
}

fn issue_chunk_page(
    client: &mut SpiClient<'_>,
    session: &RebuildSession,
    start: i64,
    records: Vec<u8>,
) -> Result<RebuildOutput, String> {
    let count = page_count(session, start)? as i32;
    let meta = issue_metadata(client, &session.user_id, session, start)?;
    let bytes = assemble_page(&meta, &records)?;
    let digest = Sha256::digest(&bytes);
    let json = pgrx::JsonB(serde_json::to_value(meta).map_err(|e| e.to_string())?);
    let inserted = client
        .update(
            "INSERT INTO synchro.sync_rebuild_pages
                (session_id, next_row_ordinal, page_meta, record_count, response_sha256)
             VALUES ($1::uuid, $2, $3, $4, $5) RETURNING next_row_ordinal",
            None,
            &[
                session.session_id.as_str().into(),
                start.into(),
                json.into(),
                count.into(),
                digest.as_slice().into(),
            ],
        )
        .unwrap_or_else(|_| pgrx::error!("storing rebuild envelope failed"));
    if inserted.len() != 1 {
        pgrx::error!("rebuild envelope insert count differs");
    }
    // Record issuance independently so a missing last page is never re-signed.
    let advanced = client
        .update(
            "UPDATE synchro.sync_rebuild_sessions SET last_issued_ordinal = $2
             WHERE session_id = $1::uuid RETURNING last_issued_ordinal",
            None,
            &[session.session_id.as_str().into(), start.into()],
        )
        .unwrap_or_else(|_| pgrx::error!("recording rebuild issuance failed"));
    if advanced.len() != 1 {
        pgrx::error!("missing rebuild issuance");
    }
    Ok(response_json(bytes))
}

fn verify_page_token(
    client: &SpiClient<'_>,
    session: &RebuildSession,
    start: i64,
    response: &RebuildResponse,
) -> Result<(), String> {
    let next = start + page_count(session, start)? as i64;
    if response.scope != session.scope_id || response.has_more != (next < session.staged_row_count)
    {
        return Err("invalid rebuild replay binding".into());
    }
    if let Some(cursor) = &response.cursor {
        let token = parse_rebuild_continuation(client, cursor)
            .map_err(|_| "invalid stored continuation")?;
        if !token.matches_request(
            &session.user_id,
            &session.client_id,
            &session.scope_id,
            &session.rebuild_id,
            session.page_limit,
        ) || !continuation_matches_session(&token, session)
            || token.next_row_ordinal != next
        {
            return Err("invalid stored continuation binding".into());
        }
    } else {
        let context = ScopeCursorContext::new(
            &session.user_id,
            &session.client_id,
            session.client_generation,
            &session.scope_id,
            &session.schema_hash,
        )?;
        let token = response
            .final_scope_cursor
            .as_deref()
            .ok_or("missing final cursor")?;
        if response.checksum != Some(session.snapshot_checksum)
            || parse_scope_cursor(client, &context, token)?
                != ParsedScopeCursor::Current(session.boundary.clone())
        {
            return Err("invalid stored final cursor binding".into());
        }
    }
    Ok(())
}

fn replay_chunk_page(
    client: &SpiClient<'_>,
    session: &RebuildSession,
    start: i64,
) -> Result<Option<Vec<u8>>, String> {
    let last = session
        .last_issued_ordinal
        .ok_or("missing first rebuild page")?;
    if start > last {
        if start - last != session.page_limit {
            return Err("rebuild page gap".into());
        }
        return Ok(None);
    }
    let row = client
        .select(
            "SELECT page_meta, record_count, response_sha256 FROM synchro.sync_rebuild_pages
             WHERE session_id = $1::uuid AND next_row_ordinal = $2",
            None,
            &[session.session_id.as_str().into(), start.into()],
        )
        .map_err(|e| e.to_string())?
        .next()
        .ok_or("missing issued rebuild page")?;
    let meta: RebuildResponse = serde_json::from_value(
        row.get::<pgrx::JsonB>(1)
            .map_err(|e| e.to_string())?
            .ok_or("missing rebuild envelope")?
            .0,
    )
    .map_err(|e| e.to_string())?;
    let count = page_count(session, start)?;
    if row.get::<i32>(2).map_err(|e| e.to_string())? != Some(count as i32) {
        return Err("rebuild replay count differs".into());
    }
    let digest = row
        .get::<Vec<u8>>(3)
        .map_err(|e| e.to_string())?
        .ok_or("missing page digest")?;
    verify_page_token(client, session, start, &meta)?;
    let records = load_chunks(client, session, start, count)?;
    let bytes = assemble_page(&meta, &records)?;
    if Sha256::digest(&bytes).as_slice() != digest {
        return Err("invalid rebuild replay digest".into());
    }
    Ok(Some(bytes))
}

const REBUILD_STAGE_INSERT_CHUNK_SIZE: usize = 1000;

fn insert_staged_records(
    client: &mut SpiClient<'_>,
    session: &RebuildSession,
    records: &[StagedRecord],
) -> Result<(), String> {
    let mut base = 0i64;
    for chunk in sized_batches(records, REBUILD_STAGE_INSERT_CHUNK_SIZE, |staged| {
        Ok(staged.encoded.len() + staged.row_identity.len() + 128)
    })? {
        // Only snapshots containing an oversized record need legacy JSONB columns.
        let decoded = chunk
            .iter()
            .map(|staged| {
                serde_json::from_slice::<RebuildRecord>(&staged.encoded)
                    .map(|record| (staged, record))
                    .map_err(|error| format!("decoding legacy rebuild record: {error}"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let arrays = column_arrays!(
            decoded,
            |pair| tables = pair.0.table.as_str(),
            identities = pair.0.row_identity.as_slice(),
            keys = pgrx::JsonB(pair.1.pk),
            rows = pgrx::JsonB(pair.1.row),
            checksums = pair.0.checksum.digest().as_bytes().to_vec(),
            versions = pair.1.server_version,
        )?;
        let mut params = vec![session.session_id.as_str().into(), base.into()];
        params.extend(arrays);
        let inserted = client
            .update(
                "INSERT INTO sync_rebuild_staged_rows (
                     session_id, row_ordinal, table_id, row_identity,
                     primary_key, row_data, row_checksum, server_version
                 )
                 SELECT $1::uuid, $2 + (stage.ordinality - 1),
                        stage.table_id, stage.row_identity, stage.primary_key,
                        stage.row_data, stage.row_checksum, stage.server_version
                 FROM unnest($3::text[], $4::bytea[], $5::jsonb[],
                             $6::jsonb[], $7::bytea[], $8::text[])
                 WITH ORDINALITY AS stage(table_id, row_identity, primary_key,
                                          row_data, row_checksum, server_version, ordinality)
                 RETURNING row_ordinal",
                None,
                &params,
            )
            .map_err(|error| format!("staging rebuild rows: {error}"))?;
        if inserted.len() != chunk.len() {
            return Err("rebuild staging count differs".to_string());
        }
        base = base
            .checked_add(i64::try_from(chunk.len()).map_err(|_| "invalid chunk length")?)
            .ok_or("rebuild row ordinal exceeds int64")?;
    }
    if base != session.staged_row_count {
        return Err("rebuild staged snapshot is incomplete".to_string());
    }
    Ok(())
}

fn load_stored_page(
    client: &SpiClient<'_>,
    session: &RebuildSession,
    row_ordinal: i64,
) -> Result<Option<Vec<u8>>, String> {
    if session.storage_version == 2 {
        return replay_chunk_page(client, session, row_ordinal);
    }
    let rows = client
        .select(
            "SELECT response
             FROM sync_rebuild_pages
             WHERE session_id = $1::uuid AND next_row_ordinal = $2",
            None,
            &[session.session_id.as_str().into(), row_ordinal.into()],
        )
        .map_err(|error| format!("loading stored rebuild page: {error}"))?;
    let Some(row) = rows.into_iter().next() else {
        return Ok(None);
    };
    let response = row
        .get_by_name::<pgrx::JsonB, &str>("response")
        .map_err(|error| format!("reading stored rebuild page: {error}"))?
        .ok_or_else(|| "stored rebuild page is missing".to_string())?;
    let response: RebuildResponse = serde_json::from_value(response.0)
        .map_err(|error| format!("stored rebuild page is invalid: {error}"))?;
    if response.records.len() != page_count(session, row_ordinal)? {
        return Err("stored rebuild page count differs".into());
    }
    response
        .validate()
        .map_err(|error| format!("stored rebuild page violates the contract: {error}"))?;
    verify_page_token(client, session, row_ordinal, &response)?;
    canonical_bytes(&response).map(Some)
}

fn page_count(session: &RebuildSession, row_ordinal: i64) -> Result<usize, String> {
    if row_ordinal < 0 || row_ordinal > session.staged_row_count {
        return Err("rebuild page ordinal is outside the staged snapshot".to_string());
    }
    usize::try_from((session.staged_row_count - row_ordinal).min(session.page_limit))
        .map_err(|_| "rebuild page count is invalid".to_string())
}

fn create_page(
    client: &mut SpiClient<'_>,
    user_id: &str,
    session: &RebuildSession,
    row_ordinal: i64,
) -> Result<RebuildOutput, String> {
    let count = page_count(session, row_ordinal)?;
    if session.storage_version == 2 {
        let records = load_chunks(client, session, row_ordinal, count)?;
        return issue_chunk_page(client, session, row_ordinal, records);
    }
    let rows = client
        .select(
            "SELECT row_ordinal, table_id, primary_key, row_data, row_checksum, server_version
             FROM sync_rebuild_staged_rows
             WHERE session_id = $1::uuid AND row_ordinal >= $2
             ORDER BY row_ordinal
             LIMIT $3",
            None,
            &[
                session.session_id.as_str().into(),
                row_ordinal.into(),
                i64::try_from(count)
                    .map_err(|_| "invalid page count")?
                    .into(),
            ],
        )
        .map_err(|error| format!("reading staged rebuild page: {error}"))?;
    if rows.len() != count {
        return Err("staged rebuild rows are incomplete".to_string());
    }
    let mut records = Vec::with_capacity(rows.len());
    for (offset, row) in rows.into_iter().enumerate() {
        let ordinal = row
            .get_by_name::<i64, &str>("row_ordinal")
            .map_err(|error| format!("reading staged rebuild ordinal: {error}"))?
            .ok_or_else(|| "staged rebuild ordinal is missing".to_string())?;
        if ordinal
            != row_ordinal + i64::try_from(offset).map_err(|_| "rebuild offset is invalid")?
        {
            return Err("staged rebuild ordinals are not contiguous".to_string());
        }
        let checksum = row
            .get_by_name::<Vec<u8>, &str>("row_checksum")
            .map_err(|error| format!("reading staged rebuild checksum: {error}"))?
            .ok_or_else(|| "staged rebuild checksum is missing".to_string())?;
        records.push(RebuildRecord {
            table: required_text(&row, "table_id", "rebuild ")?,
            pk: row
                .get_by_name::<pgrx::JsonB, &str>("primary_key")
                .map_err(|error| format!("reading staged rebuild primary key: {error}"))?
                .map(|value| value.0)
                .ok_or_else(|| "staged rebuild primary key is missing".to_string())?,
            row: row
                .get_by_name::<pgrx::JsonB, &str>("row_data")
                .map_err(|error| format!("reading staged rebuild row: {error}"))?
                .map(|value| value.0)
                .ok_or_else(|| "staged rebuild row is missing".to_string())?,
            row_checksum: ChecksumObject::new(decode_digest(
                checksum,
                "staged rebuild checksum must contain exactly 32 octets",
            )?),
            server_version: required_text(&row, "server_version", "rebuild ")?,
        });
    }
    let mut response = issue_metadata(client, user_id, session, row_ordinal)?;
    response.records = records;
    response.validate().map_err(|e| e.to_string())?;
    let bytes = canonical_bytes(&response)?;
    let json = serde_json::to_value(response).map_err(|e| e.to_string())?;
    let inserted = client
        .update(
            "INSERT INTO synchro.sync_rebuild_pages (session_id, next_row_ordinal, response)
         VALUES ($1::uuid, $2, $3) RETURNING next_row_ordinal",
            None,
            &[
                session.session_id.as_str().into(),
                row_ordinal.into(),
                pgrx::JsonB(json).into(),
            ],
        )
        .map_err(|e| e.to_string())?;
    if inserted.len() != 1 {
        pgrx::error!("legacy rebuild page insert count differs");
    }
    Ok(response_json(bytes))
}

fn issue_metadata(
    client: &mut SpiClient<'_>,
    user_id: &str,
    session: &RebuildSession,
    row_ordinal: i64,
) -> Result<RebuildResponse, String> {
    let count = page_count(session, row_ordinal)? as i64;
    let next_row_ordinal = row_ordinal
        .checked_add(count)
        .ok_or_else(|| "rebuild page ordinal overflow".to_string())?;
    let has_more = next_row_ordinal < session.staged_row_count;
    let (cursor, final_scope_cursor, checksum) = if has_more {
        let continuation = RebuildContinuation::new(RebuildContinuationInput {
            stream_generation: session.stream_generation.clone(),
            user_binding: user_id.to_string(),
            client_binding: session.client_id.clone(),
            client_generation: session.client_generation,
            scope_id: session.scope_id.clone(),
            schema_hash: session.schema_hash.clone(),
            membership_generation: session.membership_generation,
            retention_generation: session.retention_generation,
            session_id: session.session_id.clone(),
            rebuild_id: session.rebuild_id.clone(),
            snapshot_boundary: session.boundary.clone(),
            next_row_ordinal,
            page_limit: session.page_limit,
            accepted_write_epoch: session.accepted_write_epoch,
            issued_at: current_utc_timestamp(client, "rebuild token issue time", "rebuild ")?,
            expires_at: session.expires_at.clone(),
        });
        (
            Some(issue_rebuild_continuation(client, &continuation)?),
            None,
            None,
        )
    } else {
        let cursor_context = ScopeCursorContext::new(
            user_id,
            &session.client_id,
            session.client_generation,
            &session.scope_id,
            &session.schema_hash,
        )?;
        (
            None,
            Some(issue_scope_cursor(
                client,
                &cursor_context,
                &session.boundary,
            )?),
            Some(session.snapshot_checksum),
        )
    };
    let response = RebuildResponse {
        scope: session.scope_id.clone(),
        records: Vec::new(),
        cursor,
        has_more,
        final_scope_cursor,
        checksum,
    };
    response
        .validate()
        .map_err(|error| format!("rebuild page violates the contract: {error}"))?;
    Ok(response)
}

fn snapshot_required_text(
    row: &crate::read_snapshot::SnapshotRow<'_, '_>,
    column: i32,
    name: &str,
) -> Result<String, String> {
    row.get::<String>(column)
        .map_err(|error| format!("reading rebuild {name}: {error}"))?
        .filter(|value| !value.is_empty())
        .ok_or_else(|| format!("rebuild {name} is missing"))
}

fn snapshot_required_positive_i64(
    row: &crate::read_snapshot::SnapshotRow<'_, '_>,
    column: i32,
    name: &str,
) -> Result<i64, String> {
    row.get::<i64>(column)
        .map_err(|error| format!("reading rebuild {name}: {error}"))?
        .filter(|value| *value > 0)
        .ok_or_else(|| format!("rebuild {name} is invalid"))
}

fn required_positive_i64(row: &SpiHeapTupleData<'_>, name: &str) -> Result<i64, String> {
    row.get_by_name::<i64, &str>(name)
        .map_err(|error| format!("reading rebuild {name}: {error}"))?
        .filter(|value| *value > 0)
        .ok_or_else(|| format!("rebuild {name} is invalid"))
}

fn response_json(response: Vec<u8>) -> RebuildOutput {
    RebuildOutput::Canonical(response)
}

fn protocol_error_response(
    code: ProtocolErrorCode,
    message: &str,
    retryable: bool,
) -> RebuildOutput {
    RebuildOutput::Immediate(crate::client::protocol_error_response(
        code, message, retryable,
    ))
}

fn invalid_request_response() -> RebuildOutput {
    protocol_error_response(
        ProtocolErrorCode::InvalidRequest,
        "invalid rebuild request",
        false,
    )
}

fn integrity_failure_response() -> RebuildOutput {
    protocol_error_response(
        ProtocolErrorCode::SyncIntegrityFailure,
        "rebuild state is inconsistent",
        false,
    )
}

// Rebuild failure details can contain record identity, row values, or SQL text.
// The log names only the fixed rebuild operation.
fn integrity_failure_with_log(operation: &str) -> RebuildOutput {
    pgrx::warning!("rebuild {} failed", operation);
    integrity_failure_response()
}

fn rebuild_restart_response(scope_id: &str) -> RebuildOutput {
    let response = ErrorResponse {
        error: ErrorBody {
            code: ProtocolErrorCode::RebuildRestartRequired,
            message: "rebuild session must restart".to_string(),
            retryable: false,
            current_schema: None,
            received_schema: None,
            current_client_generation: None,
            scope_id: Some(scope_id.to_string()),
            required_protocol_version: None,
            received_protocol_version: None,
            minimum_client_version: None,
            received_client_version: None,
            reason: None,
            field: None,
            minimum: None,
            maximum: None,
        },
    };
    response
        .validate()
        .unwrap_or_else(|error| pgrx::error!("encoding rebuild restart response: {error}"));
    RebuildOutput::Immediate(pgrx::JsonB(serde_json::to_value(response).unwrap_or_else(
        |error| pgrx::error!("encoding rebuild restart response: {error}"),
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use synchro_core::checksum::Sha256Digest;

    #[test]
    fn staged_chunks_match_rfc8785_records_and_pages() {
        let controls: String = (0..32).map(char::from).collect();
        let cases = [
            json!({"a": null, "b": true, "c": false, "d": controls, "e": "🚲\n\\\"/\u{2028}"}),
            json!({"a": -0.0, "b": 1e-7, "c": 1e-6, "d": 1e20, "e": 1e21, "f": 5e-324, "g": f64::MAX}),
            json!({"key": [null, false, [1, 1.25, -1e30], {"\u{e000}": 0, "😀": "x"}], "nested": {"z": [], "a": {}}}),
            json!({"\u{e000}": 9007199254740991i64, "😀": -2147483648i64, "a": "{\"k\":true}"}),
            json!({"long": "x".repeat(CHUNK_TARGET)}),
        ];
        let records: Vec<_> = cases
            .into_iter()
            .enumerate()
            .map(|(index, row)| RebuildRecord {
                table: format!("t\t\"{index}"),
                pk: if index % 2 == 0 {
                    json!({"id":index})
                } else {
                    json!({"pk\\":"a\"\r\n🦊"})
                },
                row,
                row_checksum: ChecksumObject::new(Sha256Digest::from_bytes([index as u8 * 53; 32])),
                server_version: format!("v\\\n{index}"),
            })
            .collect();
        let staged: Vec<_> = records
            .iter()
            .enumerate()
            .map(|(i, record)| {
                let staged = stage_record(vec![i as u8], record.clone()).unwrap();
                assert_eq!(staged.encoded, canonical_bytes(record).unwrap());
                staged
            })
            .collect();
        for limit in [1, 2, 3, 1000] {
            let mut next = 0;
            for chunk in pack_chunks(&staged, limit).unwrap() {
                let end = next + chunk.count as usize;
                assert_eq!(chunk.first, next as i64);
                assert_eq!(next / limit, (end - 1) / limit);
                assert!(chunk.records.len() <= CHUNK_TARGET || chunk.count == 1);
                assert_eq!(
                    chunk.records,
                    canonical_bytes(&&records[next..end]).unwrap()
                );
                assert_eq!(
                    chunk.digest,
                    <[u8; 32]>::from(Sha256::digest(&chunk.records))
                );
                next = end;
            }
            assert_eq!(next, records.len());
        }
    }
}
