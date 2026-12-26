use std::collections::{BTreeMap, HashSet};

use chrono::{SecondsFormat, Timelike, Utc};
use pgrx::prelude::*;
use pgrx::spi::SpiClient;
use sha2::{Digest, Sha256};
use synchro_core::contract::{
    ConnectRequest, ConnectResponse, ContractViolation, ErrorBody, ErrorResponse,
    ProtocolErrorCode, SchemaAction, SchemaDescriptor, SchemaRef, ScopeAssignment,
    ScopeAssignmentDelta, ScopeCursorRef,
};

pub(crate) const SQL_CONTRACT_VERSION: i32 = 1;
pub(crate) const PROTOCOL_VERSION: u32 = 3;
pub(crate) const CLIENT_GENERATION_CURRENT_SQL: &str = "is_active
    AND (generation_expires_at IS NULL
         OR generation_expires_at > pg_catalog.statement_timestamp())
    AND COALESCE(last_acknowledged_at, generation_created_at)
        > pg_catalog.statement_timestamp() - interval '30 days'";
const MAX_SAFE_INTEGER: i64 = 9_007_199_254_740_991;
const SERVER_CAPABILITIES: &[&str] = &["atomic_push", "connect_attempt_id", "empty_column_insert"];

#[derive(Debug, Clone)]
pub(crate) struct ClientConnectState {
    pub(crate) bucket_subs: Vec<String>,
    pub(crate) scope_set_version: i64,
    pub(crate) client_generation: i64,
}

#[derive(Debug)]
struct StoredClientState {
    bucket_subs: Vec<String>,
    scope_set_version: i64,
    client_generation: i64,
    generation_expired: bool,
    connect_attempt_id: Option<String>,
    connect_attempt_fingerprint: Option<Vec<u8>>,
}

#[derive(Debug)]
struct ClientConnectProposal {
    state: ClientConnectState,
    generation_transition_applied: bool,
    requires_generation_cursor_reset: bool,
    assigned_history: Vec<String>,
    removed_history: Vec<String>,
}

struct ScopeCursorUpdateInput<'a> {
    user_id: &'a str,
    request: &'a ConnectRequest,
    assigned_scopes: &'a [String],
    delta: &'a ScopeAssignmentDelta,
    schema_action: SchemaAction,
    affected_scopes: Option<&'a [String]>,
    requires_generation_cursor_reset: bool,
    client_generation: i64,
    current_schema_hash: &'a str,
}

#[derive(serde::Serialize)]
struct ContractInfo {
    extension_version: &'static str,
    sql_contract_version: i32,
    protocol_version: u32,
    library_build_fingerprint: &'static str,
    installed_build_fingerprint: Option<String>,
    extension_objects_current: bool,
    capabilities: &'static [&'static str],
}

#[pg_extern]
fn synchro_contract_info() -> pgrx::JsonB {
    let installed_build_fingerprint = crate::build_fingerprint::installed_fingerprint();
    pgrx::JsonB(
        serde_json::to_value(ContractInfo {
            extension_version: env!("CARGO_PKG_VERSION"),
            sql_contract_version: SQL_CONTRACT_VERSION,
            protocol_version: PROTOCOL_VERSION,
            library_build_fingerprint: crate::build_fingerprint::library_fingerprint(),
            extension_objects_current: installed_build_fingerprint.as_deref().is_some_and(
                |installed| installed == crate::build_fingerprint::library_fingerprint(),
            ),
            installed_build_fingerprint,
            capabilities: SERVER_CAPABILITIES,
        })
        .unwrap(),
    )
}

pub(crate) fn load_client_connect_state(
    client: &SpiClient<'_>,
    user_id: &str,
    client_id: &str,
) -> Result<ClientConnectState, pgrx::JsonB> {
    if client_is_retired(client, user_id, client_id) {
        return Err(client_retired_response());
    }

    let query = format!(
        "SELECT bucket_subs, scope_set_version, client_generation,
                ({CLIENT_GENERATION_CURRENT_SQL}) AS current
         FROM sync_clients
         WHERE user_id = $1 AND client_id = $2"
    );
    let rows = client
        .select(&query, None, &[user_id.into(), client_id.into()])
        .unwrap_or_else(|err| pgrx::error!("loading sync client state: {}", err));

    if let Some(row) = rows.into_iter().next() {
        let mut bucket_subs: Vec<String> = row
            .get_by_name::<Vec<String>, &str>("bucket_subs")
            .unwrap_or(None)
            .unwrap_or_default();
        sort_scope_ids(&mut bucket_subs);
        let scope_set_version: i64 = row
            .get_by_name::<i64, &str>("scope_set_version")
            .unwrap_or(None)
            .unwrap_or(1);
        let client_generation: i64 = row
            .get_by_name::<i64, &str>("client_generation")
            .unwrap_or(None)
            .unwrap_or(1);
        // A bound client that compaction deactivated or whose generation
        // expired renews through connect, like push.
        if row.get_by_name::<bool, &str>("current").unwrap_or(None) != Some(true) {
            return Err(client_generation_expired_response(client_generation));
        }

        Ok(ClientConnectState {
            bucket_subs,
            scope_set_version,
            client_generation,
        })
    } else {
        Err(protocol_error_response(
            ProtocolErrorCode::AuthRequired,
            "authentication is required",
            false,
        ))
    }
}

/// Canonical connect/bootstrap handshake.
///
/// This keeps `user_id` as a separate extension parameter while using the
/// shared-core canonical connect request and response shapes internally.
#[pg_extern]
fn synchro_connect(p_user_id: &str, p_request: pgrx::JsonB) -> pgrx::JsonB {
    if p_user_id.is_empty() {
        return protocol_error_response(
            ProtocolErrorCode::AuthRequired,
            "authentication is required",
            false,
        );
    }

    let request: ConnectRequest = match serde_json::from_value(p_request.0) {
        Ok(request) => request,
        Err(_) => {
            return protocol_error_response(
                ProtocolErrorCode::InvalidRequest,
                "invalid connect request",
                false,
            );
        }
    };

    if request.protocol_version != PROTOCOL_VERSION {
        return upgrade_required_response(request.protocol_version);
    }
    if let Err(error) = request.validate() {
        return match error {
            ContractViolation::InvalidSchemaReference
            | ContractViolation::InvalidFreshSchemaReference => {
                invalid_schema_reference_response(request.schema.clone())
            }
            _ => protocol_error_response(
                ProtocolErrorCode::InvalidRequest,
                "invalid connect request",
                false,
            ),
        };
    }

    Spi::connect_mut(|client| {
        let _ = client.update(
            "SELECT set_config('app.user_id', $1, true)",
            None,
            &[p_user_id.into()],
        );

        acquire_client_identity_lock(client, p_user_id, &request.client_id);
        if client_is_retired(client, p_user_id, &request.client_id) {
            return client_retired_response();
        }

        let prior = load_stored_client_state(client, p_user_id, &request.client_id);
        let attempt_fingerprint = connect_attempt_fingerprint(p_user_id, &request);
        let recovered_attempt = match (
            request.attempt_id.as_deref(),
            attempt_fingerprint.as_deref(),
            prior.as_ref(),
        ) {
            (Some(req_id), Some(req_fp), Some(prior_state))
                if prior_state.connect_attempt_id.as_deref() == Some(req_id) =>
            {
                if prior_state.connect_attempt_fingerprint.as_deref() != Some(req_fp) {
                    return protocol_error_response(
                        ProtocolErrorCode::InvalidRequest,
                        "connect attempt_id reused with different request",
                        false,
                    );
                }
                true
            }
            _ => false,
        };
        if request.schema.is_fresh_sentinel() && prior.is_some() && !recovered_attempt {
            return invalid_schema_reference_response(request.schema.clone());
        }
        if prior.is_some() && request.client_generation.is_none() && !recovered_attempt {
            return invalid_schema_reference_response(request.schema.clone());
        }

        // Manifest publication is lazy shared initialization. It does not depend
        // on this request, so it can precede a rejection.
        crate::schema::ensure_schema_manifest(client);
        // The runtime fence orders connect with reset and projection activation.
        // The scope and checkpoint fences order it with membership backfill.
        // Publication above takes the registry lock first, so the fence follows it.
        client
            .update(
                "LOCK TABLE synchro.sync_runtime_state, synchro.sync_scope_state,
                            synchro.sync_client_checkpoints
                 IN ROW EXCLUSIVE MODE",
                None,
                &[],
            )
            .unwrap_or_else(|err| pgrx::error!("locking connect decision state: {}", err));
        let current_manifest = crate::schema::load_latest_schema_manifest(client);
        let server_scopes = load_authoritative_scopes(client, p_user_id);
        let is_first_connect_or_recovery =
            (prior.is_none() || recovered_attempt) && request.client_generation.is_none();
        let is_first_connect = prior.is_none() && request.client_generation.is_none();
        let withdrawn_seeded_scopes = if is_first_connect {
            crate::portable_seed::verified_withdrawn_seed_scopes(client, &request, &server_scopes)
        } else {
            std::collections::BTreeSet::new()
        };
        if is_first_connect
            && request.known_scopes.keys().any(|scope| {
                !server_scopes.contains(scope) && !withdrawn_seeded_scopes.contains(scope)
            })
        {
            return protocol_error_response(
                ProtocolErrorCode::InvalidRequest,
                "connect contains an unknown scope",
                false,
            );
        }
        let (schema_action, schema_reason, affected_scopes) = if request.schema_reset == Some(true)
        {
            if server_scopes.is_empty() {
                (SchemaAction::Replace, None, None)
            } else {
                (
                    SchemaAction::RebuildLocal,
                    None,
                    Some(server_scopes.clone()),
                )
            }
        } else if request.schema.is_fresh_sentinel() {
            (SchemaAction::Replace, None, None)
        } else {
            let decision = crate::schema::resolve_schema_lineage(client, &request.schema);
            if decision.action == SchemaAction::Unsupported {
                (decision.action, decision.reason, None)
            } else {
                let affected = intersect_scopes(&server_scopes, &decision.affected_scopes);
                if affected.is_empty() {
                    (decision.action, None, None)
                } else {
                    (SchemaAction::RebuildLocal, None, Some(affected))
                }
            }
        };
        let receipts_validated = request.seed_receipts.is_some() && is_first_connect_or_recovery;
        let parses_cursors = !request.schema.is_fresh_sentinel()
            && request.schema_reset != Some(true)
            && matches!(
                schema_action,
                SchemaAction::Replace | SchemaAction::RebuildLocal
            );
        // Prevalidation parses every assigned cursor of the presented generation.
        // A first connect's reconciliation parses the assigned cursors outside the
        // affected scopes.
        let mut protected_scope_ids: Vec<String> = request
            .known_scopes
            .iter()
            .filter(|(scope_id, cursor_ref)| {
                parses_cursors
                    && cursor_ref.cursor.is_some()
                    && server_scopes.contains(scope_id)
                    && match prior.as_ref() {
                        Some(prior) => {
                            request.client_generation == Some(prior.client_generation)
                                && !prior.generation_expired
                        }
                        None => {
                            request.client_generation.is_none()
                                && !affected_scopes
                                    .as_ref()
                                    .is_some_and(|affected| affected.contains(scope_id))
                        }
                    }
            })
            .map(|(scope_id, _)| scope_id.clone())
            .collect();
        // Seed issuance uses only receipted scopes in these loaded assignments.
        // Their rows stay locked even while a declaration is not portable.
        if let Some(receipts) = request
            .seed_receipts
            .as_ref()
            .filter(|_| receipts_validated)
        {
            protected_scope_ids.extend(
                receipts
                    .keys()
                    .filter(|scope_id| server_scopes.contains(scope_id))
                    .cloned(),
            );
        }
        sort_scope_ids(&mut protected_scope_ids);
        // Validation, replacement issuance, and seed issuance read these bindings
        // and floors. The shared locks keep them fixed until transaction end.
        // A receipt set is validated against every portable scope.
        if !protected_scope_ids.is_empty() || receipts_validated {
            client
                .update(
                    "SELECT state.scope_id
                     FROM synchro.sync_scope_state AS state
                     WHERE state.scope_id = ANY($1::text[])
                        OR ($2 AND state.scope_id IN (
                            SELECT shared.scope_id
                            FROM synchro.sync_shared_scopes AS shared
                            WHERE shared.portable
                        ))
                     ORDER BY state.scope_id
                     FOR SHARE OF state",
                    None,
                    &[protected_scope_ids.into(), receipts_validated.into()],
                )
                .unwrap_or_else(|err| pgrx::error!("locking validated scope state: {}", err));
        }
        if let Err(response) = prevalidate_scope_cursor_replacements(
            client,
            p_user_id,
            &request,
            prior.as_ref(),
            recovered_attempt,
            &server_scopes,
            schema_action,
        ) {
            return response;
        }
        let seed_positions = match request.seed_receipts.as_ref() {
            Some(receipts) if is_first_connect_or_recovery => {
                match crate::portable_seed::validate_seed_receipts(
                    client,
                    receipts,
                    &current_manifest.schema_hash,
                ) {
                    Ok(positions) => positions,
                    Err(response) => return response,
                }
            }
            Some(_) => {
                return protocol_error_response(
                    ProtocolErrorCode::InvalidRequest,
                    "portable seed receipts are valid only on first connect",
                    false,
                )
            }
            None => BTreeMap::new(),
        };
        let prior_generation = prior.as_ref().map(|p| p.client_generation);
        let proposal = match propose_client_connect_state(
            &request,
            prior,
            recovered_attempt,
            &server_scopes,
        ) {
            Ok(proposal) => proposal,
            Err(response) => return response,
        };

        if request.scope_set_version > proposal.state.scope_set_version {
            return protocol_error_response(
                ProtocolErrorCode::InvalidRequest,
                "invalid connect request",
                false,
            );
        }
        if !known_scopes_were_assigned(
            client,
            p_user_id,
            &request,
            &proposal,
            prior_generation,
            recovered_attempt,
            &withdrawn_seeded_scopes,
        ) {
            return protocol_error_response(
                ProtocolErrorCode::InvalidRequest,
                "connect contains an unknown scope",
                false,
            );
        }

        let assigned_scopes = &proposal.state.bucket_subs;

        let mut scopes = build_scope_delta(&request.known_scopes, assigned_scopes);
        // The wire contract places a receipted but unassigned scope in
        // scopes.remove, so the client discards its stored receipt.
        if let Some(receipts) = request.seed_receipts.as_ref() {
            for scope_id in receipts.keys() {
                if !assigned_scopes.contains(scope_id)
                    && !request.known_scopes.contains_key(scope_id)
                    && !scopes.remove.contains(scope_id)
                {
                    scopes.remove.push(scope_id.clone());
                }
            }
            scopes
                .remove
                .sort_by(|left, right| left.as_bytes().cmp(right.as_bytes()));
        }
        let mut scope_cursor_updates = match build_scope_cursor_updates(
            client,
            ScopeCursorUpdateInput {
                user_id: p_user_id,
                request: &request,
                assigned_scopes,
                delta: &scopes,
                schema_action,
                affected_scopes: affected_scopes.as_deref(),
                requires_generation_cursor_reset: proposal.requires_generation_cursor_reset,
                client_generation: proposal.state.client_generation,
                current_schema_hash: &current_manifest.schema_hash,
            },
        ) {
            Ok(updates) => updates,
            Err(response) => return response,
        };

        // Every result-valued rejection precedes this first request-dependent write.
        persist_client_connect_state(
            client,
            p_user_id,
            &request,
            &proposal,
            attempt_fingerprint.as_deref(),
        );

        for scope in &mut scopes.add {
            let Some(position) = seed_positions.get(&scope.id) else {
                continue;
            };
            scope.cursor = Some(issue_seed_scope_cursor(
                client,
                p_user_id,
                &request.client_id,
                proposal.state.client_generation,
                &scope.id,
                &current_manifest.schema_hash,
                position,
            ));
        }
        for (scope_id, position) in &seed_positions {
            if !request.known_scopes.contains_key(scope_id) || !assigned_scopes.contains(scope_id) {
                continue;
            }
            scope_cursor_updates.insert(
                scope_id.clone(),
                Some(issue_seed_scope_cursor(
                    client,
                    p_user_id,
                    &request.client_id,
                    proposal.state.client_generation,
                    scope_id,
                    &current_manifest.schema_hash,
                    position,
                )),
            );
        }
        // A receipted assigned scope without a validated seed position gets a
        // null cursor, so the client discards the receipt and rebuilds.
        if let Some(receipts) = request.seed_receipts.as_ref() {
            for scope_id in receipts.keys() {
                if request.known_scopes.contains_key(scope_id)
                    && assigned_scopes.contains(scope_id)
                    && !seed_positions.contains_key(scope_id)
                {
                    scope_cursor_updates.entry(scope_id.clone()).or_insert(None);
                }
            }
        }

        let response = ConnectResponse {
            server_time: canonical_server_time(),
            protocol_version: PROTOCOL_VERSION,
            client_generation: proposal.state.client_generation,
            scope_set_version: proposal.state.scope_set_version,
            schema: SchemaDescriptor {
                version: current_manifest.schema_version,
                hash: current_manifest.schema_hash.clone(),
                action: schema_action,
                reason: schema_reason,
            },
            scopes,
            scope_cursor_updates,
            schema_definition: schema_action
                .requires_schema_definition()
                .then_some(current_manifest),
            affected_scopes,
        };

        if let Err(err) = response.validate() {
            pgrx::error!("invalid connect response: {}", err);
        }

        pgrx::JsonB(canonical_connect_response_value(&response).unwrap())
    })
}

fn issue_seed_scope_cursor(
    client: &SpiClient<'_>,
    user_id: &str,
    client_id: &str,
    client_generation: i64,
    scope_id: &str,
    schema_hash: &str,
    position: &crate::stream_position::StreamPosition,
) -> String {
    let context = crate::cursor_token::ScopeCursorContext::new(
        user_id,
        client_id,
        client_generation,
        scope_id,
        schema_hash,
    )
    .unwrap_or_else(|error| pgrx::error!("building seed scope cursor: {}", error));
    crate::cursor_token::issue_scope_cursor(client, &context, position)
        .unwrap_or_else(|error| pgrx::error!("issuing seed scope cursor: {}", error))
}

fn canonical_server_time() -> chrono::DateTime<Utc> {
    let now = Utc::now();
    now.with_nanosecond((now.nanosecond() / 1_000) * 1_000)
        .expect("truncated nanoseconds remain valid")
}

fn canonical_connect_response_value(
    response: &ConnectResponse,
) -> Result<serde_json::Value, serde_json::Error> {
    let mut value = serde_json::to_value(response)?;
    value["server_time"] = serde_json::Value::String(
        response
            .server_time
            .to_rfc3339_opts(SecondsFormat::Micros, true),
    );
    Ok(value)
}

pub(crate) fn validate_schema_ref(
    client: &SpiClient<'_>,
    schema: &SchemaRef,
) -> Result<(), pgrx::JsonB> {
    if schema.validate_normal().is_err() {
        return Err(protocol_error_response(
            ProtocolErrorCode::InvalidRequest,
            "invalid schema reference",
            false,
        ));
    }

    let manifest = crate::schema::load_latest_schema_manifest(client);
    let current = SchemaRef {
        version: manifest.schema_version,
        hash: manifest.schema_hash,
    };
    if *schema == current {
        return Ok(());
    }

    Err(schema_mismatch_response(current, schema.clone()))
}

pub(crate) fn protocol_error_response(
    code: ProtocolErrorCode,
    message: impl Into<String>,
    retryable: bool,
) -> pgrx::JsonB {
    encode_error(error_body(code, message, retryable))
}

fn upgrade_required_response(received_protocol_version: u32) -> pgrx::JsonB {
    let mut error = error_body(
        ProtocolErrorCode::UpgradeRequired,
        "unsupported protocol version",
        false,
    );
    error.required_protocol_version = Some(PROTOCOL_VERSION);
    error.received_protocol_version = Some(received_protocol_version);
    encode_validated_error(error)
}

fn invalid_schema_reference_response(received_schema: SchemaRef) -> pgrx::JsonB {
    let mut error = error_body(
        ProtocolErrorCode::InvalidSchemaReference,
        "invalid schema reference",
        false,
    );
    error.received_schema = Some(received_schema);
    encode_validated_error(error)
}

fn schema_mismatch_response(current_schema: SchemaRef, received_schema: SchemaRef) -> pgrx::JsonB {
    let mut error = error_body(
        ProtocolErrorCode::SchemaMismatch,
        "schema does not match the current server schema",
        false,
    );
    error.current_schema = Some(current_schema);
    error.received_schema = Some(received_schema);
    encode_validated_error(error)
}

pub(crate) fn client_generation_expired_response(current_generation: i64) -> pgrx::JsonB {
    let mut error = error_body(
        ProtocolErrorCode::ClientGenerationExpired,
        "client generation has expired",
        false,
    );
    error.current_client_generation = Some(current_generation);
    encode_validated_error(error)
}

fn client_retired_response() -> pgrx::JsonB {
    encode_validated_error(error_body(
        ProtocolErrorCode::ClientRetired,
        "client identity is retired",
        false,
    ))
}

fn error_body(code: ProtocolErrorCode, message: impl Into<String>, retryable: bool) -> ErrorBody {
    ErrorBody {
        code,
        message: message.into(),
        retryable,
        current_schema: None,
        received_schema: None,
        current_client_generation: None,
        scope_id: None,
        required_protocol_version: None,
        received_protocol_version: None,
        minimum_client_version: None,
        received_client_version: None,
        reason: None,
        field: None,
        minimum: None,
        maximum: None,
    }
}

fn encode_validated_error(error: ErrorBody) -> pgrx::JsonB {
    if let Err(validation_error) = error.validate() {
        pgrx::error!("invalid protocol error response: {}", validation_error);
    }
    encode_error(error)
}

fn encode_error(error: ErrorBody) -> pgrx::JsonB {
    pgrx::JsonB(serde_json::to_value(ErrorResponse { error }).unwrap())
}

pub(crate) fn acquire_client_identity_lock(
    client: &mut SpiClient<'_>,
    user_id: &str,
    client_id: &str,
) {
    client
        .update(
            "SELECT pg_advisory_xact_lock(
                 hashtextextended(jsonb_build_array($1::text, $2::text)::text, 0)
             )",
            None,
            &[user_id.into(), client_id.into()],
        )
        .unwrap_or_else(|err| pgrx::error!("locking sync client identity: {}", err));
}

fn connect_attempt_fingerprint(user_id: &str, request: &ConnectRequest) -> Option<Vec<u8>> {
    let attempt_id = request.attempt_id.as_deref()?;
    let mut hasher = Sha256::new();
    fn feed_bytes(hasher: &mut Sha256, bytes: &[u8]) {
        hasher.update((bytes.len() as u64).to_be_bytes());
        hasher.update(bytes);
    }
    hasher.update(b"synchro-connect-attempt-v1\0");
    feed_bytes(&mut hasher, user_id.as_bytes());
    feed_bytes(&mut hasher, request.client_id.as_bytes());
    feed_bytes(&mut hasher, attempt_id.as_bytes());
    match request.client_generation {
        Some(generation) => {
            hasher.update([1u8]);
            hasher.update(generation.to_be_bytes());
        }
        None => hasher.update([0u8]),
    }
    feed_bytes(&mut hasher, request.platform.as_bytes());
    feed_bytes(&mut hasher, request.app_version.as_bytes());
    hasher.update(request.protocol_version.to_be_bytes());
    match request.schema_reset {
        None => hasher.update([0u8]),
        Some(false) => hasher.update([1u8]),
        Some(true) => hasher.update([2u8]),
    }
    hasher.update(request.schema.version.to_be_bytes());
    feed_bytes(&mut hasher, request.schema.hash.as_bytes());
    hasher.update(request.scope_set_version.to_be_bytes());
    hasher.update((request.known_scopes.len() as u64).to_be_bytes());
    for (scope_id, cursor_ref) in &request.known_scopes {
        feed_bytes(&mut hasher, scope_id.as_bytes());
        match cursor_ref.cursor.as_deref() {
            Some(cursor) => {
                hasher.update([1u8]);
                feed_bytes(&mut hasher, cursor.as_bytes());
            }
            None => hasher.update([0u8]),
        }
    }
    match request.seed_receipts.as_ref() {
        Some(receipts) => {
            hasher.update([1u8]);
            hasher.update((receipts.len() as u64).to_be_bytes());
            for (scope_id, receipt) in receipts {
                feed_bytes(&mut hasher, scope_id.as_bytes());
                feed_bytes(&mut hasher, receipt.as_bytes());
            }
        }
        None => hasher.update([0u8]),
    }
    Some(hasher.finalize().to_vec())
}

fn prevalidate_scope_cursor_replacements(
    client: &SpiClient<'_>,
    user_id: &str,
    request: &ConnectRequest,
    prior: Option<&StoredClientState>,
    recovered_attempt: bool,
    assigned_scopes: &[String],
    schema_action: SchemaAction,
) -> Result<(), pgrx::JsonB> {
    if request.schema.is_fresh_sentinel()
        || request.schema_reset == Some(true)
        || !matches!(
            schema_action,
            SchemaAction::Replace | SchemaAction::RebuildLocal
        )
    {
        return Ok(());
    }
    let Some(prior) = prior else {
        return Ok(());
    };
    if prior.generation_expired || request.client_generation != Some(prior.client_generation) {
        return Ok(());
    }
    if recovered_attempt && request.client_generation.is_none() {
        return Ok(());
    }

    let assigned: HashSet<&str> = assigned_scopes.iter().map(String::as_str).collect();

    for (scope_id, cursor_ref) in &request.known_scopes {
        if !assigned.contains(scope_id.as_str()) {
            continue;
        }
        let Some(cursor) = cursor_ref.cursor.as_deref() else {
            continue;
        };
        let context = crate::cursor_token::ScopeCursorContext::new(
            user_id,
            &request.client_id,
            prior.client_generation,
            scope_id,
            &request.schema.hash,
        )
        .map_err(|_| {
            protocol_error_response(
                ProtocolErrorCode::InvalidRequest,
                "invalid scope cursor",
                false,
            )
        })?;
        crate::cursor_token::parse_scope_cursor(client, &context, cursor).map_err(|_| {
            protocol_error_response(
                ProtocolErrorCode::InvalidRequest,
                "invalid scope cursor",
                false,
            )
        })?;
    }
    Ok(())
}

fn client_is_retired(client: &SpiClient<'_>, user_id: &str, client_id: &str) -> bool {
    client
        .select(
            "SELECT EXISTS (
                 SELECT 1 FROM sync_client_retirements
                 WHERE user_id = $1 AND client_id = $2
             ) AS retired",
            None,
            &[user_id.into(), client_id.into()],
        )
        .unwrap_or_else(|err| pgrx::error!("checking client retirement: {}", err))
        .first()
        .get_one::<bool>()
        .unwrap_or_else(|err| pgrx::error!("reading client retirement state: {}", err))
        .unwrap_or(false)
}

fn load_stored_client_state(
    client: &SpiClient<'_>,
    user_id: &str,
    client_id: &str,
) -> Option<StoredClientState> {
    let query = format!(
        "SELECT bucket_subs, scope_set_version, client_generation,
                NOT ({CLIENT_GENERATION_CURRENT_SQL}) AS generation_expired,
                connect_attempt_id::text AS connect_attempt_id,
                connect_attempt_fingerprint
         FROM sync_clients
         WHERE user_id = $1 AND client_id = $2
         FOR UPDATE"
    );
    let rows = client
        .select(&query, None, &[user_id.into(), client_id.into()])
        .unwrap_or_else(|err| pgrx::error!("loading durable sync client: {}", err));
    let row = rows.into_iter().next()?;
    let mut bucket_subs = row
        .get_by_name::<Vec<String>, &str>("bucket_subs")
        .unwrap_or(None)
        .unwrap_or_default();
    sort_scope_ids(&mut bucket_subs);
    Some(StoredClientState {
        bucket_subs,
        scope_set_version: row
            .get_by_name::<i64, &str>("scope_set_version")
            .unwrap_or(None)
            .unwrap_or(1),
        client_generation: row
            .get_by_name::<i64, &str>("client_generation")
            .unwrap_or(None)
            .unwrap_or(1),
        generation_expired: row
            .get_by_name::<bool, &str>("generation_expired")
            .unwrap_or(None)
            .unwrap_or(false),
        connect_attempt_id: row
            .get_by_name::<String, &str>("connect_attempt_id")
            .unwrap_or(None),
        connect_attempt_fingerprint: row
            .get_by_name::<Vec<u8>, &str>("connect_attempt_fingerprint")
            .unwrap_or(None),
    })
}

pub(crate) fn load_authoritative_scopes(client: &SpiClient<'_>, user_id: &str) -> Vec<String> {
    let rows = client
        .select("SELECT scope_id FROM sync_shared_scopes", None, &[])
        .unwrap_or_else(|err| pgrx::error!("loading authoritative client scopes: {}", err));
    // A user holds its own private scope unless that scope has been revoked.
    // The scope is a default, not a permanent property of the user.
    let identity_scope = format!("user:{user_id}");
    let identity_revoked = client
        .select(
            "SELECT count(*) AS revoked
             FROM sync_user_scopes
             WHERE user_id = $1 AND scope_id = $2 AND NOT assigned",
            None,
            &[user_id.into(), identity_scope.as_str().into()],
        )
        .unwrap_or_else(|err| pgrx::error!("loading revoked identity scope: {}", err))
        .first()
        .get_one::<i64>()
        .unwrap_or_else(|err| pgrx::error!("reading revoked identity scope: {}", err))
        .unwrap_or(0)
        > 0;
    let mut scopes = if identity_revoked {
        Vec::new()
    } else {
        vec![identity_scope]
    };
    for row in rows {
        let scope_id = row
            .get_by_name::<String, &str>("scope_id")
            .unwrap_or_else(|err| pgrx::error!("reading authoritative client scope: {}", err))
            .unwrap_or_else(|| pgrx::error!("authoritative client scope is missing"));
        scopes.push(scope_id);
    }
    // Grants and assignment function results are the per-user assignments a
    // user can gain and lose. A shared scope belongs to every user.
    let granted = client
        .select(
            "SELECT scope_id FROM sync_user_scopes
             WHERE user_id = $1 AND assigned
             ORDER BY scope_id",
            None,
            &[user_id.into()],
        )
        .unwrap_or_else(|err| pgrx::error!("loading granted user scopes: {}", err));
    for row in granted {
        let scope_id = row
            .get_by_name::<String, &str>("scope_id")
            .unwrap_or_else(|err| pgrx::error!("reading granted user scope: {}", err))
            .unwrap_or_else(|| pgrx::error!("granted user scope is missing"));
        if !scopes.iter().any(|existing| existing == &scope_id) {
            scopes.push(scope_id);
        }
    }
    for scope_id in crate::portable_seed::load_assigned_scopes(client, user_id) {
        if !scopes.contains(&scope_id) {
            scopes.push(scope_id);
        }
    }
    sort_scope_ids(&mut scopes);
    scopes
}

pub(crate) fn load_authoritative_scopes_snapshot(
    client: &SpiClient<'_>,
    snapshot: &crate::read_snapshot::PinnedReadSnapshot<'_>,
    user_id: &str,
) -> Vec<String> {
    let rows = snapshot
        .select("SELECT scope_id FROM sync_shared_scopes", &[])
        .unwrap_or_else(|err| pgrx::error!("loading authoritative client scopes: {}", err));
    let identity_scope = format!("user:{user_id}");
    let identity_revoked = snapshot
        .select(
            "SELECT count(*)::bigint AS revoked
             FROM sync_user_scopes
             WHERE user_id = $1 AND scope_id = $2 AND NOT assigned",
            &[user_id.into(), identity_scope.as_str().into()],
        )
        .unwrap_or_else(|err| pgrx::error!("loading revoked identity scope: {}", err))
        .first()
        .and_then(|row| {
            row.get_by_name::<i64, &str>("revoked")
                .unwrap_or_else(|err| pgrx::error!("reading revoked identity scope: {}", err))
        })
        .unwrap_or(0)
        > 0;
    let mut scopes = if identity_revoked {
        Vec::new()
    } else {
        vec![identity_scope]
    };
    for row in &rows {
        let scope_id = row
            .get_by_name::<String, &str>("scope_id")
            .unwrap_or_else(|err| pgrx::error!("reading authoritative client scope: {}", err))
            .unwrap_or_else(|| pgrx::error!("authoritative client scope is missing"));
        scopes.push(scope_id);
    }
    let granted = snapshot
        .select(
            "SELECT scope_id FROM sync_user_scopes
             WHERE user_id = $1 AND assigned
             ORDER BY scope_id",
            &[user_id.into()],
        )
        .unwrap_or_else(|err| pgrx::error!("loading granted user scopes: {}", err));
    for row in &granted {
        let scope_id = row
            .get_by_name::<String, &str>("scope_id")
            .unwrap_or_else(|err| pgrx::error!("reading granted user scope: {}", err))
            .unwrap_or_else(|| pgrx::error!("granted user scope is missing"));
        if !scopes.iter().any(|existing| existing == &scope_id) {
            scopes.push(scope_id);
        }
    }
    for scope_id in crate::portable_seed::load_assigned_scopes_snapshot(client, snapshot, user_id) {
        if !scopes.contains(&scope_id) {
            scopes.push(scope_id);
        }
    }
    sort_scope_ids(&mut scopes);
    scopes
}

/// Computes the client state that a connect claims without a durable write.
/// The caller rejects the request or persists this one proposal.
fn propose_client_connect_state(
    request: &ConnectRequest,
    prior: Option<StoredClientState>,
    recovered_attempt: bool,
    server_scopes: &[String],
) -> Result<ClientConnectProposal, pgrx::JsonB> {
    let (
        client_generation,
        generation_transition_applied,
        requires_generation_cursor_reset,
        prior_scope_set_version,
        prior_scopes,
        client_was_new,
    ) = match prior {
        None => {
            if request.client_generation.is_some() {
                return Err(protocol_error_response(
                    ProtocolErrorCode::InvalidRequest,
                    "invalid connect request",
                    false,
                ));
            }
            (1, false, false, 1, Vec::new(), true)
        }
        Some(prior) => {
            if !recovered_attempt && request.client_generation != Some(prior.client_generation) {
                return Err(protocol_error_response(
                    ProtocolErrorCode::InvalidRequest,
                    "invalid connect request",
                    false,
                ));
            }
            if prior.generation_expired {
                let next = prior
                    .client_generation
                    .checked_add(1)
                    .filter(|generation| *generation <= MAX_SAFE_INTEGER)
                    .unwrap_or_else(|| pgrx::error!("client generation allocation overflow"));
                (
                    next,
                    true,
                    true,
                    prior.scope_set_version,
                    prior.bucket_subs,
                    false,
                )
            } else {
                let recovered_renewal = recovered_attempt
                    && request
                        .client_generation
                        .is_some_and(|presented| presented < prior.client_generation);
                (
                    prior.client_generation,
                    false,
                    recovered_renewal,
                    prior.scope_set_version,
                    prior.bucket_subs,
                    false,
                )
            }
        }
    };

    let scope_set_version = if client_was_new {
        1
    } else {
        next_scope_set_version(&prior_scopes, prior_scope_set_version, server_scopes)
    };
    let (assigned_history, removed_history) = scope_history_changes(
        &prior_scopes,
        server_scopes,
        client_was_new || generation_transition_applied,
    );

    Ok(ClientConnectProposal {
        state: ClientConnectState {
            bucket_subs: server_scopes.to_vec(),
            scope_set_version,
            client_generation,
        },
        generation_transition_applied,
        requires_generation_cursor_reset,
        assigned_history,
        removed_history,
    })
}

/// A known scope is valid when the durable history of the presented generation
/// records it or when this proposal records it. An expired generation still
/// names the history that assigned its revoked scopes, so they are removed.
fn known_scopes_were_assigned(
    client: &SpiClient<'_>,
    user_id: &str,
    request: &ConnectRequest,
    proposal: &ClientConnectProposal,
    _prior_generation: Option<i64>,
    recovered_attempt: bool,
    withdrawn_seeded_scopes: &std::collections::BTreeSet<String>,
) -> bool {
    // An authenticated exact replay already matched the stored SHA-256 request
    // fingerprint from when this connect attempt originally passed scope
    // validation and committed. Current authorization is still recomputed
    // freshly and any seed continuation still requires live receipt validation.
    if recovered_attempt {
        return true;
    }
    let unrecorded: Vec<String> = request
        .known_scopes
        .keys()
        .filter(|scope| {
            let recorded = proposal.assigned_history.contains(scope)
                || proposal.removed_history.contains(scope)
                || (request.client_generation.is_none()
                    && withdrawn_seeded_scopes.contains(*scope));
            !recorded
        })
        .cloned()
        .collect();
    if unrecorded.is_empty() {
        return true;
    }
    match request.client_generation {
        Some(generation) => scopes_were_assigned(
            client,
            user_id,
            &request.client_id,
            generation,
            unrecorded.iter(),
        ),
        None => false,
    }
}

fn persist_client_connect_state(
    client: &mut SpiClient<'_>,
    user_id: &str,
    request: &ConnectRequest,
    proposal: &ClientConnectProposal,
    attempt_fingerprint: Option<&[u8]>,
) {
    let server_scopes = &proposal.state.bucket_subs;
    client
        .update(
            "INSERT INTO sync_clients (
                 user_id, client_id, platform, app_version, bucket_subs,
                 scope_set_version, client_generation, accepted_write_epoch,
                 generation_created_at, generation_expires_at,
                 last_acknowledged_at, is_active,
                 connect_attempt_id, connect_attempt_fingerprint
             ) VALUES (
                 $1, $2, $3, $4, $5, $6, $7, 1, now(), NULL, NULL, true,
                 $8::uuid, $9
             )
             ON CONFLICT (user_id, client_id) DO UPDATE SET
                 platform = EXCLUDED.platform,
                 app_version = EXCLUDED.app_version,
                 bucket_subs = EXCLUDED.bucket_subs,
                 scope_set_version = EXCLUDED.scope_set_version,
                 client_generation = EXCLUDED.client_generation,
                 generation_created_at = CASE
                     WHEN sync_clients.client_generation <> EXCLUDED.client_generation
                         THEN now()
                     ELSE sync_clients.generation_created_at
                 END,
                 generation_expires_at = CASE
                     WHEN sync_clients.client_generation <> EXCLUDED.client_generation
                         THEN NULL
                     ELSE sync_clients.generation_expires_at
                 END,
                 last_acknowledged_at = CASE
                     WHEN sync_clients.client_generation <> EXCLUDED.client_generation
                         THEN NULL
                     ELSE sync_clients.last_acknowledged_at
                 END,
                 is_active = true,
                 updated_at = now(),
                 connect_attempt_id = EXCLUDED.connect_attempt_id,
                 connect_attempt_fingerprint = EXCLUDED.connect_attempt_fingerprint",
            None,
            &[
                user_id.into(),
                request.client_id.as_str().into(),
                request.platform.as_str().into(),
                request.app_version.as_str().into(),
                server_scopes.to_vec().into(),
                proposal.state.scope_set_version.into(),
                proposal.state.client_generation.into(),
                request.attempt_id.as_deref().into(),
                attempt_fingerprint.into(),
            ],
        )
        .unwrap_or_else(|err| pgrx::error!("persisting sync client state: {}", err));

    if proposal.generation_transition_applied {
        client
            .update(
                "DELETE FROM sync_client_checkpoints
                 WHERE user_id = $1 AND client_id = $2",
                None,
                &[user_id.into(), request.client_id.as_str().into()],
            )
            .unwrap_or_else(|err| pgrx::error!("invalidating expired client checkpoints: {}", err));
    }
    persist_scope_transition(
        client,
        user_id,
        &request.client_id,
        proposal.state.client_generation,
        proposal.state.scope_set_version,
        server_scopes,
        &proposal.assigned_history,
        &proposal.removed_history,
    );
}

/// Returns the scopes that a transition assigns and removes. A full history
/// records every new scope as assigned, for a new or renewed generation.
fn scope_history_changes(
    prior_scopes: &[String],
    new_scopes: &[String],
    full_history: bool,
) -> (Vec<String>, Vec<String>) {
    if full_history {
        return (new_scopes.to_vec(), Vec::new());
    }
    (
        new_scopes
            .iter()
            .filter(|scope| !prior_scopes.contains(scope))
            .cloned()
            .collect(),
        prior_scopes
            .iter()
            .filter(|scope| !new_scopes.contains(scope))
            .cloned()
            .collect(),
    )
}

pub(crate) fn next_scope_set_version(
    prior_scopes: &[String],
    prior_version: i64,
    new_scopes: &[String],
) -> i64 {
    if prior_scopes == new_scopes {
        return prior_version;
    }
    prior_version
        .checked_add(1)
        .filter(|version| *version <= MAX_SAFE_INTEGER)
        .unwrap_or_else(|| pgrx::error!("scope set version allocation overflow"))
}

pub(crate) fn persist_pull_scope_transition(
    client: &mut SpiClient<'_>,
    user_id: &str,
    client_id: &str,
    client_generation: i64,
    prior_scopes: &[String],
    new_scopes: &[String],
    scope_set_version: i64,
) {
    client
        .update(
            "UPDATE sync_clients
             SET bucket_subs = $3, scope_set_version = $4, updated_at = now()
             WHERE user_id = $1 AND client_id = $2",
            None,
            &[
                user_id.into(),
                client_id.into(),
                new_scopes.to_vec().into(),
                scope_set_version.into(),
            ],
        )
        .unwrap_or_else(|err| pgrx::error!("persisting reconciled client scopes: {}", err));
    let (assigned, removed) = scope_history_changes(prior_scopes, new_scopes, false);
    persist_scope_transition(
        client,
        user_id,
        client_id,
        client_generation,
        scope_set_version,
        new_scopes,
        &assigned,
        &removed,
    );
}

#[allow(clippy::too_many_arguments)]
fn persist_scope_transition(
    client: &mut SpiClient<'_>,
    user_id: &str,
    client_id: &str,
    client_generation: i64,
    scope_set_version: i64,
    new_scopes: &[String],
    assigned: &[String],
    removed: &[String],
) {
    client
        .update(
            "INSERT INTO sync_scope_state (scope_id, stream_generation)
             SELECT scope_id, rs.stream_generation
             FROM unnest($1::text[]) AS scope_id
             CROSS JOIN sync_runtime_state rs
             WHERE rs.singleton = true
             ON CONFLICT (scope_id) DO NOTHING",
            None,
            &[new_scopes.to_vec().into()],
        )
        .unwrap_or_else(|err| pgrx::error!("persisting scope generation state: {}", err));
    persist_scope_history(
        client,
        user_id,
        client_id,
        client_generation,
        scope_set_version,
        assigned,
        true,
    );
    persist_scope_history(
        client,
        user_id,
        client_id,
        client_generation,
        scope_set_version,
        removed,
        false,
    );
    client
        .update(
            "INSERT INTO sync_client_checkpoints (
                 user_id, client_id, bucket_id, stream_generation, position_kind
             )
             SELECT $1, $2, scope_id, rs.stream_generation, 'generation_start'
             FROM unnest($3::text[]) AS scope_id
             CROSS JOIN sync_runtime_state rs
             WHERE rs.singleton = true
             ON CONFLICT (user_id, client_id, bucket_id) DO NOTHING",
            None,
            &[user_id.into(), client_id.into(), new_scopes.to_vec().into()],
        )
        .unwrap_or_else(|err| pgrx::error!("persisting sync client checkpoints: {}", err));
}

fn persist_scope_history(
    client: &mut SpiClient<'_>,
    user_id: &str,
    client_id: &str,
    client_generation: i64,
    scope_set_version: i64,
    scopes: &[String],
    assigned: bool,
) {
    if scopes.is_empty() {
        return;
    }
    client
        .update(
            "INSERT INTO sync_client_scope_history (
                 user_id, client_id, client_generation, scope_id,
                 scope_set_version, assigned, assignment_source,
                 membership_generation, retention_generation
             )
             SELECT $1, $2, $3, scope.scope_id, $4, $5,
                    CASE WHEN scope.scope_id = 'user:' || $1 THEN 'identity'
                         WHEN EXISTS (
                             SELECT 1 FROM sync_user_scopes granted
                             WHERE granted.user_id = $1
                               AND granted.scope_id = scope.scope_id
                         ) THEN 'assignment_rule'
                         WHEN EXISTS (
                             SELECT 1 FROM sync_shared_scopes shared
                             WHERE shared.scope_id = scope.scope_id
                         ) THEN 'shared'
                         ELSE 'assignment_rule' END,
                    state.membership_generation, state.retention_generation
             FROM unnest($6::text[]) AS scope(scope_id)
             JOIN sync_scope_state state ON state.scope_id = scope.scope_id",
            None,
            &[
                user_id.into(),
                client_id.into(),
                client_generation.into(),
                scope_set_version.into(),
                assigned.into(),
                scopes.to_vec().into(),
            ],
        )
        .unwrap_or_else(|error| pgrx::error!("persisting scope assignment history: {}", error));
}

pub(crate) fn scopes_were_assigned<'a>(
    client: &SpiClient<'_>,
    user_id: &str,
    client_id: &str,
    client_generation: i64,
    scopes: impl Iterator<Item = &'a String>,
) -> bool {
    let scopes = scopes.cloned().collect::<Vec<_>>();
    if scopes.is_empty() {
        return true;
    }
    let count = client
        .select(
            "SELECT count(DISTINCT scope_id) AS count
             FROM sync_client_scope_history
             WHERE user_id = $1
               AND client_id = $2
               AND client_generation = $3
               AND scope_id = ANY($4)",
            None,
            &[
                user_id.into(),
                client_id.into(),
                client_generation.into(),
                scopes.clone().into(),
            ],
        )
        .unwrap_or_else(|error| pgrx::error!("validating scope assignment history: {}", error))
        .first()
        .get_by_name::<i64, &str>("count")
        .unwrap_or_else(|error| pgrx::error!("reading scope assignment history: {}", error))
        .unwrap_or(0);
    count == i64::try_from(scopes.len()).unwrap_or(i64::MAX)
}

fn build_scope_cursor_updates(
    client: &SpiClient<'_>,
    input: ScopeCursorUpdateInput<'_>,
) -> Result<BTreeMap<String, Option<String>>, pgrx::JsonB> {
    let added: HashSet<&str> = input
        .delta
        .add
        .iter()
        .map(|scope| scope.id.as_str())
        .collect();
    let removed: HashSet<&str> = input.delta.remove.iter().map(String::as_str).collect();
    let affected: HashSet<&str> = input
        .affected_scopes
        .unwrap_or_default()
        .iter()
        .map(String::as_str)
        .collect();
    let assigned: HashSet<&str> = input.assigned_scopes.iter().map(String::as_str).collect();
    let schema_changed = matches!(
        input.schema_action,
        SchemaAction::Replace | SchemaAction::RebuildLocal
    ) && !input.request.schema.is_fresh_sentinel();
    let reset = input.request.schema_reset == Some(true);

    let mut updates = BTreeMap::new();
    for (scope_id, cursor_ref) in &input.request.known_scopes {
        if !assigned.contains(scope_id.as_str())
            || added.contains(scope_id.as_str())
            || removed.contains(scope_id.as_str())
        {
            continue;
        }
        if input.requires_generation_cursor_reset || reset || affected.contains(scope_id.as_str()) {
            updates.insert(scope_id.clone(), None);
            continue;
        }
        if !schema_changed {
            continue;
        }

        let Some(cursor) = cursor_ref.cursor.as_deref() else {
            updates.insert(scope_id.clone(), None);
            continue;
        };
        let presented_context = crate::cursor_token::ScopeCursorContext::new(
            input.user_id,
            &input.request.client_id,
            input.client_generation,
            scope_id,
            &input.request.schema.hash,
        )
        .map_err(|_| {
            protocol_error_response(
                ProtocolErrorCode::InvalidRequest,
                "invalid scope cursor",
                false,
            )
        })?;
        match crate::cursor_token::parse_scope_cursor(client, &presented_context, cursor) {
            Ok(crate::cursor_token::ParsedScopeCursor::Current(position)) => {
                let replacement_context = crate::cursor_token::ScopeCursorContext::new(
                    input.user_id,
                    &input.request.client_id,
                    input.client_generation,
                    scope_id,
                    input.current_schema_hash,
                )
                .unwrap_or_else(|err| pgrx::error!("building replacement cursor: {}", err));
                let replacement = crate::cursor_token::issue_scope_cursor(
                    client,
                    &replacement_context,
                    &position,
                )
                .unwrap_or_else(|err| pgrx::error!("issuing replacement scope cursor: {}", err));
                updates.insert(scope_id.clone(), Some(replacement));
            }
            Ok(crate::cursor_token::ParsedScopeCursor::Stale) => {
                updates.insert(scope_id.clone(), None);
            }
            Err(_) => {
                return Err(protocol_error_response(
                    ProtocolErrorCode::InvalidRequest,
                    "invalid scope cursor",
                    false,
                ));
            }
        }
    }
    Ok(updates)
}

fn intersect_scopes(assigned: &[String], affected: &[String]) -> Vec<String> {
    let affected: HashSet<&str> = affected.iter().map(String::as_str).collect();
    assigned
        .iter()
        .filter(|scope| affected.contains(scope.as_str()))
        .cloned()
        .collect()
}

fn sort_scope_ids(scopes: &mut Vec<String>) {
    scopes.sort_by(|left, right| left.as_bytes().cmp(right.as_bytes()));
    scopes.dedup();
}

pub(crate) fn build_scope_delta(
    known_scopes: &BTreeMap<String, ScopeCursorRef>,
    server_scopes: &[String],
) -> ScopeAssignmentDelta {
    let known_ids: HashSet<&str> = known_scopes.keys().map(String::as_str).collect();
    let server_ids: HashSet<&str> = server_scopes.iter().map(String::as_str).collect();

    let add = server_scopes
        .iter()
        .filter(|scope_id| !known_ids.contains(scope_id.as_str()))
        .map(|scope_id| ScopeAssignment {
            id: scope_id.clone(),
            cursor: None,
        })
        .collect();
    let remove = known_scopes
        .keys()
        .filter(|scope_id| !server_ids.contains(scope_id.as_str()))
        .cloned()
        .collect();

    ScopeAssignmentDelta { add, remove }
}
