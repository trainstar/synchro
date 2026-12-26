use std::collections::{HashMap, HashSet};
use std::ffi::CString;
use std::panic::{RefUnwindSafe, UnwindSafe};

use pgrx::bgworkers::*;
use pgrx::prelude::*;
use pgrx::spi::{SpiClient, SpiHeapTupleData, SpiTupleTable};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use synchro_core::change::ChangeOperation;
use synchro_core::checksum::{SchemaHash, Sha256Digest};
use synchro_core::edge_diff::{build_edge_diff_entries, diff_bucket_sets};

use crate::bucketing::resolve_dependency_impacts;
use crate::pull::{schema_hash_for_generation, synced_row_digest_with_schema_hash};
use crate::registry::{
    load_membership_dependencies_from_client, load_registry_generation_entries,
    load_registry_generation_for_activation, load_registry_generation_for_worker,
    load_registry_generation_from_client, MembershipDependency, RegistrationKind,
    TableRegistration,
};
use crate::spi_helpers::{jsonb_batches, jsonb_payload_parameters, required_record_id};
use crate::wal_decoder::{
    ColumnInfo, DecodeError, RelationKey, TupleImage, TupleValue, WalDecoder, WalEvent,
    WalTransaction, BEGIN_MSG, MAX_TRANSACTION_BYTES,
};

// Avoid formatting diagnostics unless PostgreSQL will emit them.
fn profiling_enabled() -> bool {
    unsafe { pg_sys::message_level_is_interesting(pg_sys::DEBUG1 as i32) }
}

macro_rules! wal_debug {
    ($($arg:tt)*) => {
        if profiling_enabled() {
            debug1!($($arg)*);
        }
    };
}

mod batch;

const BATCH_SIZE: i32 = 4096;
const PEEK_CURSOR_FETCH_SIZE: i64 = 256;
const JSONB_BATCH_SIZE: usize = 500;
const IDLE_POLL_MS: i32 = 100;
const WORKER_ID: &str = "synchro_wal_consumer";
const REGISTRY_PREFIX: &str = "synchro_registry";
const FENCE_PREFIX: &str = "synchro_fence";
const MAX_CONTROL_MESSAGE_BYTES: usize = 4096;
const MAX_POISON_DETAIL_BYTES: usize = 512;
const MAX_PEEK_BATCH_BYTES: usize = MAX_TRANSACTION_BYTES;
const STARTUP_RETRY_BUDGET: std::time::Duration = std::time::Duration::from_secs(30);
const STARTUP_RETRY_WAIT: std::time::Duration = std::time::Duration::from_secs(1);
const UNOWNED_SLOT_COLLISION: &str =
    "configured replication slot exists without synchro ownership evidence";

#[derive(Clone)]
struct PoisonFailure {
    class: &'static str,
    detail: String,
    commit_lsn: u64,
    relation_id: Option<String>,
    commit_timestamp: Option<i64>,
}

enum PollFailure {
    Poison(PoisonFailure),
    Transient(&'static str),
    ActivationBarrier,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RegistryActivation {
    generation: i64,
    action: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct FenceMessage {
    fence_id: String,
    dml_ordinal: u64,
    registration_kind: String,
    relation_id: String,
    table_id: Option<String>,
    physical_schema: String,
    physical_relation: String,
    physical_relation_oid: u32,
    operation: String,
    old_record_id: Option<String>,
    new_record_id: Option<String>,
    old_capture_key: Option<serde_json::Value>,
    new_capture_key: Option<serde_json::Value>,
    row_version: String,
}

struct ApplicableEvent<'a> {
    commit_lsn: u64,
    event: &'a WalEvent,
    registration: &'a TableRegistration,
    operation: ChangeOperation,
    operation_name: &'static str,
    record_id: String,
    old_capture_key: Option<serde_json::Value>,
    new_capture_key: Option<serde_json::Value>,
    row_version: String,
    fence_id: String,
}

#[derive(Clone)]
struct ImpactedRow {
    commit_lsn: u64,
    registration_index: usize,
    record_id: String,
    operation: ChangeOperation,
    direct_change: bool,
    event_ordinal: u64,
    row_version: String,
    delete_projection_image: Option<&'static str>,
    digest: Option<synchro_core::checksum::Sha256Digest>,
}

#[derive(Clone)]
struct CapturedRow {
    row_data: serde_json::Value,
    row_version: String,
    digest: synchro_core::checksum::Sha256Digest,
    deleted: bool,
    registry_generation: i64,
}

#[derive(Clone)]
struct CaptureDependencyRow {
    capture_key: serde_json::Value,
    row_data: serde_json::Value,
}

#[derive(Clone)]
enum SyncedRowRef {
    Existing(CapturedRow),
    Pending(usize),
}

#[derive(Clone)]
struct SyncedFoldState {
    row: SyncedRowRef,
    raw_by_column: serde_json::Map<String, serde_json::Value>,
    canonical_by_field: serde_json::Map<String, serde_json::Value>,
}

struct PendingSyncedAfter {
    registration_index: usize,
    event_index: usize,
    raw: serde_json::Value,
    canonical_overlay: serde_json::Map<String, serde_json::Value>,
}

struct FoldedSyncedEvent {
    event_index: usize,
    prior: Option<SyncedRowRef>,
    after: Option<usize>,
}

#[derive(Clone)]
enum CaptureRowRef {
    Existing(CaptureDependencyRow),
    Pending(usize),
}

#[derive(Clone)]
struct CaptureFoldState {
    row: CaptureRowRef,
    raw: serde_json::Map<String, serde_json::Value>,
}

struct PendingCaptureAfter {
    registration_index: usize,
    capture_key: serde_json::Value,
    raw: serde_json::Value,
}

struct FoldedCaptureEvent {
    event_index: usize,
    prior: Option<CaptureRowRef>,
    after: Option<usize>,
}

struct DependencyEvent {
    dependency_relation_id: String,
    dependency_registration_kind: RegistrationKind,
    event_ordinal: u64,
    old_row: Option<serde_json::Value>,
    new_row: Option<serde_json::Value>,
}

#[derive(Default)]
struct PersistedEvents {
    direct_impacts: Vec<ImpactedRow>,
    dependency_events: Vec<DependencyEvent>,
    /// Each changed synced row, in first-touch order, with whether its
    /// captured row existed before the events of this call.
    initial_presence: Vec<((usize, String), bool)>,
}

struct MaterializedTransaction {
    end_lsn: u64,
    wakeup_payloads: Vec<String>,
}

#[derive(Clone)]
struct WorkerIdentity {
    session_login_oid: i64,
    worker_role_oid: pg_sys::Oid,
    startup_runtime: WorkerStartupIdentity,
}

struct WorkerSlotPreparation {
    session_login_oid: i64,
    worker_role_oid: pg_sys::Oid,
    startup: WorkerStartupIdentity,
    connected_database: String,
    slot_exists: bool,
    pending_create_intent_id: Option<String>,
}

struct PublicationIdentity {
    name: String,
    oid: i64,
}

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct WorkerRuntimeIdentity {
    pub(crate) stream_generation: String,
    pub(crate) slot_name: String,
}

#[derive(Clone, PartialEq, Eq)]
pub(crate) struct WorkerStartupIdentity {
    pub(crate) runtime: WorkerRuntimeIdentity,
    pub(crate) active_slot_is_unbound: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SlotBindingDecision {
    Reuse,
    Create,
    Fail,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SlotReconciliation {
    Current,
    AdoptSlot(u64),
    RestoreSlot(u64),
}

#[derive(Clone, PartialEq, Eq)]
struct RuntimeCaptureIdentity {
    stream_generation: String,
    slot_name: String,
    registry_generation: i64,
}

struct DecoderState {
    identity: RuntimeCaptureIdentity,
    decoder: WalDecoder,
}

#[derive(Clone, PartialEq, Eq)]
struct CandidateCaptureIdentity {
    bootstrap_id: String,
    slot_name: String,
    registry_generation: i64,
}

struct CandidateBootstrap {
    identity: CandidateCaptureIdentity,
    source_stream_generation: String,
    source_registry_generation: i64,
    consistent_point: u64,
    activation_barrier: u64,
    acknowledged_end_lsn: u64,
}

struct CandidateDecoderState {
    identity: CandidateCaptureIdentity,
    decoder: WalDecoder,
}

#[derive(Clone, Copy)]
enum ProjectionTarget<'a> {
    Active {
        stream_generation: &'a str,
    },
    Candidate {
        bootstrap_id: &'a str,
        registry_generation: i64,
    },
}

impl<'a> ProjectionTarget<'a> {
    const fn bootstrap_id(self) -> Option<&'a str> {
        match self {
            Self::Active { .. } => None,
            Self::Candidate { bootstrap_id, .. } => Some(bootstrap_id),
        }
    }

    const fn registry_generation(self) -> Option<i64> {
        match self {
            Self::Active { .. } => None,
            Self::Candidate {
                registry_generation,
                ..
            } => Some(registry_generation),
        }
    }
}

trait CandidateRow {
    fn candidate_text(&self, name: &str) -> Result<Option<String>, spi::Error>;
}

impl CandidateRow for SpiTupleTable<'_> {
    fn candidate_text(&self, name: &str) -> Result<Option<String>, spi::Error> {
        self.get_by_name::<String, &str>(name)
    }
}

impl CandidateRow for SpiHeapTupleData<'_> {
    fn candidate_text(&self, name: &str) -> Result<Option<String>, spi::Error> {
        self.get_by_name::<String, &str>(name)
    }
}

#[derive(Clone, Copy)]
enum FenceTarget<'a> {
    Active,
    Candidate {
        source_stream_generation: &'a str,
        source_registry_generation: i64,
        target_registry_generation: i64,
    },
}

/// Format 2 binds the row boundary of each logical message, because the
/// boundary selects the registry generation of each row event. A transaction
/// record from an earlier release keeps format 1, which omits the boundary. The
/// worker of that release applied one generation to every row event.
const TRANSACTION_HASH_FORMAT: i16 = 2;
const LEGACY_TRANSACTION_HASH_FORMAT: i16 = 1;

fn transaction_content_hash(transaction: &WalTransaction, format: i16) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hash_u64(&mut hasher, u64::from(transaction.xid));
    hash_u64(&mut hasher, transaction.final_lsn);
    hash_u64(&mut hasher, transaction.commit_lsn);
    hash_u64(&mut hasher, transaction.end_lsn);
    hasher.update(transaction.commit_timestamp.to_be_bytes());
    hash_u64(&mut hasher, transaction.events.len() as u64);
    for event in &transaction.events {
        hash_u64(&mut hasher, event.event_ordinal);
        hash_relation(&mut hasher, &event.relation);
        hash_bytes(&mut hasher, operation_name(event.operation).as_bytes());
        hash_image(&mut hasher, event.before.as_ref());
        hash_image(&mut hasher, event.after.as_ref());
    }
    hash_u64(&mut hasher, transaction.truncates.len() as u64);
    for truncate in &transaction.truncates {
        hash_u64(&mut hasher, truncate.event_ordinal);
        hash_relation(&mut hasher, &truncate.relation);
    }
    hash_u64(&mut hasher, transaction.messages.len() as u64);
    for message in &transaction.messages {
        hash_u64(&mut hasher, message.message_lsn);
        hash_bytes(&mut hasher, message.prefix.as_bytes());
        hash_bytes(&mut hasher, &message.content);
        if format != LEGACY_TRANSACTION_HASH_FORMAT {
            hash_u64(&mut hasher, message.event_boundary);
        }
    }
    hasher.finalize().into()
}

fn hash_relation(hasher: &mut Sha256, relation: &RelationKey) {
    hash_bytes(hasher, relation.namespace.as_bytes());
    hash_bytes(hasher, relation.name.as_bytes());
    hash_u64(hasher, u64::from(relation.oid));
}

fn hash_image(hasher: &mut Sha256, image: Option<&TupleImage>) {
    let Some(image) = image else {
        hasher.update([0]);
        return;
    };
    hasher.update([1]);
    let mut columns: Vec<_> = image.iter().collect();
    columns.sort_by(|left, right| left.0.as_bytes().cmp(right.0.as_bytes()));
    hash_u64(hasher, columns.len() as u64);
    for (column, value) in columns {
        hash_bytes(hasher, column.as_bytes());
        match value {
            TupleValue::Null => hasher.update([0]),
            TupleValue::Text(bytes) => {
                hasher.update([1]);
                hash_bytes(hasher, bytes);
            }
            TupleValue::Binary(bytes) => {
                hasher.update([2]);
                hash_bytes(hasher, bytes);
            }
            TupleValue::Unchanged => hasher.update([3]),
        }
    }
}

fn hash_bytes(hasher: &mut Sha256, value: &[u8]) {
    hash_u64(hasher, value.len() as u64);
    hasher.update(value);
}

fn hash_u64(hasher: &mut Sha256, value: u64) {
    hasher.update(value.to_be_bytes());
}

fn configured_replication_slot() -> String {
    configured_string(&crate::REPLICATION_SLOT_GUC, "synchro_slot")
}

fn publication_name() -> String {
    configured_string(&crate::PUBLICATION_NAME_GUC, "synchro_pub")
}

fn database_name() -> String {
    configured_string(&crate::DATABASE_GUC, "postgres")
}

fn configured_string(setting: &pgrx::GucSetting<Option<CString>>, fallback: &str) -> String {
    setting
        .get()
        .and_then(|value| value.to_str().ok().map(String::from))
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| fallback.to_string())
}

pub fn register_bgworker() {
    BackgroundWorkerBuilder::new("synchro WAL consumer")
        .set_function("synchro_wal_worker_main")
        .set_library("synchro_pg")
        .set_argument(0i32.into_datum())
        .set_restart_time(Some(std::time::Duration::from_secs(5)))
        .enable_spi_access()
        .load();
}

fn startup_retry_exhausted(started_at: std::time::Instant) -> bool {
    started_at.elapsed() >= STARTUP_RETRY_BUDGET
}

/// Waits until the installed extension objects match this library build.
/// Returns false when the worker must exit.
fn wait_for_current_extension_objects(worker_login: &str) -> bool {
    let mut logged = false;
    let mut failing_since: Option<std::time::Instant> = None;
    loop {
        match run_worker_transaction(|| {
            Spi::connect_mut(|client| {
                let (_, worker_role_oid) = validated_worker_identity(client, worker_login)?;
                activate_worker_role_in_transaction(client, worker_role_oid)?;
                installed_extension_objects_current(client)
            })
        }) {
            Ok(true) => return true,
            Ok(false) => {
                failing_since = None;
                if !logged {
                    log!(
                        "synchro WAL worker waits for ALTER EXTENSION synchro_pg UPDATE: installed extension objects do not match the library build"
                    );
                    logged = true;
                }
            }
            Err(error) => {
                let started_at = *failing_since.get_or_insert_with(std::time::Instant::now);
                if startup_retry_exhausted(started_at) {
                    log!(
                        "synchro WAL worker preparation failed after {} seconds: {error}",
                        STARTUP_RETRY_BUDGET.as_secs()
                    );
                    pgrx::error!(
                        "synchro WAL worker preparation failed after {} seconds: {error}",
                        STARTUP_RETRY_BUDGET.as_secs()
                    );
                }
            }
        }
        if !BackgroundWorker::wait_latch(Some(STARTUP_RETRY_WAIT)) {
            return false;
        }
    }
}

fn installed_extension_objects_current(client: &SpiClient<'_>) -> Result<bool, String> {
    let readable = client
        .select(
            "SELECT COALESCE(pg_catalog.has_table_privilege(pg_catalog.to_regclass('synchro.sync_extension_build'), 'SELECT'), false) AS readable",
            None,
            &[],
        )
        .map_err(|_| "reading extension build privilege failed".to_string())?
        .first()
        .get_by_name::<bool, &str>("readable")
        .map_err(|_| "reading extension build privilege failed".to_string())?
        .unwrap_or(false);
    if !readable {
        return Ok(false);
    }
    let installed = client
        .select(
            "SELECT installed_fingerprint FROM synchro.sync_extension_build WHERE singleton",
            None,
            &[],
        )
        .map_err(|_| "reading installed extension build failed".to_string())?
        .first()
        .get_by_name::<String, &str>("installed_fingerprint")
        .map_err(|_| "reading installed extension build failed".to_string())?;
    Ok(installed.as_deref() == Some(crate::build_fingerprint::library_fingerprint()))
}

#[pg_guard]
#[no_mangle]
pub extern "C-unwind" fn synchro_wal_worker_main(_arg: pg_sys::Datum) {
    BackgroundWorker::attach_signal_handlers(SignalWakeFlags::SIGHUP | SignalWakeFlags::SIGTERM);
    // The pgrx SIGTERM handler only sets a latch flag, so a statement that
    // runs at fast shutdown outlives the postmaster wait budget. The
    // standard backend die handler raises FATAL at the next interrupt
    // check inside the executor and inside lock waits, which bounds the
    // exit. The postmaster does not restart workers while it shuts down,
    // and an isolated SIGTERM restarts the worker through the configured
    // restart time, which is the designed self-heal path.
    unsafe extern "C-unwind" fn worker_die(signal: core::ffi::c_int) {
        unsafe { pg_sys::die(signal) };
    }
    unsafe {
        #[cfg(feature = "pg18")]
        pg_sys::pqsignal_be(pg_sys::SIGTERM as i32, Some(worker_die));
        #[cfg(not(feature = "pg18"))]
        pg_sys::pqsignal(pg_sys::SIGTERM as i32, Some(worker_die));
    }
    // PostgreSQL restarts this worker only after a nonzero exit status.
    // Self-heal paths must raise errors. Shutdown returns cleanly.
    let Some(worker_login) = crate::configured_worker_login() else {
        pgrx::error!("synchro WAL worker login is unavailable");
    };
    let database = database_name();
    BackgroundWorker::connect_worker_to_spi(Some(&database), Some(&worker_login));
    if !wait_for_current_extension_objects(&worker_login) {
        return;
    }

    let preparation_started_at = std::time::Instant::now();
    let identity = 'prepare: loop {
        let expected_runtime = loop {
            match run_worker_transaction(|| {
                capture_worker_preparation_identity(&database, &worker_login)
            }) {
                Ok(identity) => break identity,
                Err(error) => {
                    if startup_retry_exhausted(preparation_started_at) {
                        log!(
                            "synchro WAL worker preparation failed after {} seconds: {error}",
                            STARTUP_RETRY_BUDGET.as_secs()
                        );
                        pgrx::error!(
                            "synchro WAL worker preparation failed after {} seconds: {error}",
                            STARTUP_RETRY_BUDGET.as_secs()
                        );
                    }
                    if !BackgroundWorker::wait_latch(Some(STARTUP_RETRY_WAIT)) {
                        return;
                    }
                }
            }
        };
        if let Err(error) = validate_worker_preparation_identity(&worker_login, &expected_runtime) {
            if error == "worker runtime identity changed" {
                continue 'prepare;
            }
            log!("synchro WAL worker identity changed: {error}");
            pgrx::error!("synchro WAL worker identity changed: {error}");
        }
        match prepare_worker(&database, &worker_login) {
            Ok(identity) => {
                if !preparation_runtime_matches(&expected_runtime, &identity.startup_runtime) {
                    continue 'prepare;
                }
                if let Err(error) = validate_worker_startup_authorization(&worker_login, &identity)
                {
                    log!("synchro WAL worker identity changed: {error}");
                    pgrx::error!("synchro WAL worker identity changed: {error}");
                }
                break identity;
            }
            Err(error) => {
                if let Err(identity_error) =
                    validate_worker_preparation_identity(&worker_login, &expected_runtime)
                {
                    if identity_error == "worker runtime identity changed" {
                        continue 'prepare;
                    }
                    log!("synchro WAL worker identity changed: {identity_error}");
                    pgrx::error!("synchro WAL worker identity changed: {identity_error}");
                }
                if startup_retry_exhausted(preparation_started_at) {
                    log!(
                        "synchro WAL worker preparation failed after {} seconds: {error}",
                        STARTUP_RETRY_BUDGET.as_secs()
                    );
                    pgrx::error!(
                        "synchro WAL worker preparation failed after {} seconds: {error}",
                        STARTUP_RETRY_BUDGET.as_secs()
                    );
                }
                if !BackgroundWorker::wait_latch(Some(STARTUP_RETRY_WAIT)) {
                    return;
                }
            }
        }
    };
    activate_worker_role(identity.worker_role_oid);

    let initialization_started_at = std::time::Instant::now();
    loop {
        if let Err(error) = validate_worker_startup_authorization(&worker_login, &identity) {
            log!("synchro WAL worker identity changed: {error}");
            pgrx::error!("synchro WAL worker identity changed: {error}");
        }
        match run_worker_transaction(|| {
            initialize_worker(
                &database,
                identity.session_login_oid,
                identity.worker_role_oid,
            )
        }) {
            Ok(()) => break,
            Err(error) => {
                if let Err(identity_error) =
                    validate_worker_startup_authorization(&worker_login, &identity)
                {
                    log!("synchro WAL worker identity changed: {identity_error}");
                    pgrx::error!("synchro WAL worker identity changed: {identity_error}");
                }
                if startup_retry_exhausted(initialization_started_at) {
                    log!(
                        "synchro WAL worker initialization failed after {} seconds: {error}",
                        STARTUP_RETRY_BUDGET.as_secs()
                    );
                    pgrx::error!(
                        "synchro WAL worker initialization failed after {} seconds: {error}",
                        STARTUP_RETRY_BUDGET.as_secs()
                    );
                }
            }
        }
        if !BackgroundWorker::wait_latch(Some(STARTUP_RETRY_WAIT)) {
            return;
        }
    }

    let mut decoder_failure_logged = false;
    let mut decoder_state = loop {
        if let Err(error) = validate_worker_authorization(&worker_login, &identity) {
            log!("synchro WAL worker identity changed: {error}");
            pgrx::error!("synchro WAL worker identity changed: {error}");
        }
        match fresh_decoder(identity.worker_role_oid) {
            Ok(state) => break state,
            Err(error) => {
                if !decoder_failure_logged {
                    log!("synchro WAL decoder initialization blocked: {error}");
                    decoder_failure_logged = true;
                }
                let _ = heartbeat("blocked", identity.worker_role_oid);
                if !BackgroundWorker::wait_latch(Some(std::time::Duration::from_secs(1))) {
                    return;
                }
            }
        }
    };
    let mut candidate_decoder_state = None;
    let mut candidate_failure_logged = false;
    let mut transient_failure_logged = false;
    let mut poll_gate_failure_logged = false;
    crate::worker_wake::publish_database();
    let mut schedule = PollSchedule::Immediate;
    let mut consecutive_immediate_polls: u32 = 0;
    const MAX_CONSECUTIVE_IMMEDIATE_POLLS: u32 = 32;

    loop {
        let authorization = std::time::Instant::now();
        if let Err(error) = validate_worker_role_authorization(&worker_login, &identity) {
            log!("synchro WAL worker identity changed: {error}");
            pgrx::error!("synchro WAL worker identity changed: {error}");
        }
        let authorization_us = authorization.elapsed().as_micros();
        let started = std::time::Instant::now();
        if matches!(schedule, PollSchedule::Immediate)
            && consecutive_immediate_polls < MAX_CONSECUTIVE_IMMEDIATE_POLLS
        {
            consecutive_immediate_polls += 1;
        } else {
            consecutive_immediate_polls = 0;
            match schedule {
                PollSchedule::Idle => crate::worker_wake::wait(IDLE_POLL_MS),
                PollSchedule::Immediate | PollSchedule::Blocked => {
                    let ms = if matches!(schedule, PollSchedule::Blocked) {
                        IDLE_POLL_MS
                    } else {
                        1
                    };
                    if !BackgroundWorker::wait_latch(Some(std::time::Duration::from_millis(
                        ms as u64,
                    ))) {
                        break;
                    }
                }
            }
        }
        pg_sys::check_for_interrupts!();
        if BackgroundWorker::sighup_received() {
            reload_worker_configuration();
        }
        let hinted = crate::worker_wake::consume();
        wal_debug!(
            "synchro WAL wait schedule={schedule:?} hinted={hinted} authorization_us={authorization_us} elapsed_us={}",
            started.elapsed().as_micros()
        );
        let gate = std::time::Instant::now();
        if let Err(error) = acquire_worker_poll_gate() {
            if !poll_gate_failure_logged {
                log!("synchro WAL poll gate blocked: {error}");
                poll_gate_failure_logged = true;
            }
            let _ = heartbeat("blocked", identity.worker_role_oid);
            schedule = PollSchedule::Blocked;
            continue;
        }
        wal_debug!("synchro WAL gate elapsed_us={}", gate.elapsed().as_micros());
        poll_gate_failure_logged = false;
        schedule = poll_worker_once(
            &mut decoder_state,
            &mut candidate_decoder_state,
            &mut candidate_failure_logged,
            &mut transient_failure_logged,
            identity.worker_role_oid,
        );
        if let Err(error) = release_worker_poll_gate() {
            log!("synchro WAL poll gate release failed: {error}");
            pgrx::error!("synchro WAL poll gate release failed: {error}");
        }
    }

    let _ = heartbeat("stopped", identity.worker_role_oid);
}

fn reload_worker_configuration() {
    unsafe {
        // SAFETY: The worker is outside a transaction, as PostgreSQL requires for a configuration reload.
        std::ptr::addr_of_mut!(pg_sys::ConfigReloadPending).write_volatile(0);
        pg_sys::ProcessConfigFile(pg_sys::GucContext::PGC_SIGHUP);
    }
}

#[derive(Debug)]
enum PollSchedule {
    Immediate,
    Idle,
    Blocked,
}

fn poll_worker_once(
    decoder_state: &mut DecoderState,
    candidate_decoder_state: &mut Option<CandidateDecoderState>,
    candidate_failure_logged: &mut bool,
    transient_failure_logged: &mut bool,
    worker_role_oid: pg_sys::Oid,
) -> PollSchedule {
    let mut blocked = false;
    let mut backlog = false;
    let started = std::time::Instant::now();
    let mut candidate_possible = true;
    match validated_runtime(worker_role_oid) {
        Ok(runtime) => {
            candidate_possible = runtime.candidate_possible;
            let (poisoned, repairable) = runtime.poison;
            let identity = runtime.identity;
            if identity != decoder_state.identity {
                let refreshed = retire_prior_generation_poison_for_worker(
                    &identity.stream_generation,
                    worker_role_oid,
                )
                .and_then(|_| fresh_decoder_for(identity, worker_role_oid));
                match refreshed {
                    Ok(fresh) => *decoder_state = fresh,
                    Err(error) => {
                        if !*transient_failure_logged {
                            log!("synchro WAL runtime decoder refresh blocked: {error}");
                            *transient_failure_logged = true;
                        }
                        blocked = true;
                    }
                }
            }
            if !blocked && poisoned {
                blocked = true;
                if repairable {
                    if let Ok(fresh) = fresh_decoder(worker_role_oid) {
                        *decoder_state = fresh;
                        blocked = false;
                    }
                }
            }
        }
        Err(error) => {
            if error == "loading active capture identity failed"
                || error == "active replication slot is unavailable"
            {
                pgrx::error!("synchro WAL runtime identity changed: {error}");
            }
            if !*transient_failure_logged {
                log!("synchro WAL runtime identity blocked: {error}");
                *transient_failure_logged = true;
            }
            blocked = true;
        }
    }
    wal_debug!(
        "synchro WAL runtime elapsed_us={}",
        started.elapsed().as_micros()
    );
    if !blocked {
        match poll_and_process(
            &mut decoder_state.decoder,
            &decoder_state.identity.slot_name,
            worker_role_oid,
        ) {
            Ok(may_have_more) => {
                *transient_failure_logged = false;
                backlog = may_have_more;
            }
            Err(PollFailure::Poison(failure)) => {
                let failure_class = failure.class;
                if let Err(error) = persist_poison(failure) {
                    log!("synchro WAL poison persistence failed for {failure_class}: {error}");
                }
                blocked = true;
            }
            Err(PollFailure::Transient(stage)) => {
                if !*transient_failure_logged {
                    log!("synchro WAL poll blocked by transient {stage} failure");
                    *transient_failure_logged = true;
                }
                blocked = true;
            }
            Err(PollFailure::ActivationBarrier) => {
                if !*transient_failure_logged {
                    log!("synchro WAL poll blocked at a registry activation barrier");
                    *transient_failure_logged = true;
                }
                blocked = true;
                if let Ok(fresh) = fresh_decoder(worker_role_oid) {
                    *decoder_state = fresh;
                }
            }
        }
    }

    if candidate_possible || candidate_decoder_state.is_some() {
        match poll_candidate_once(candidate_decoder_state, worker_role_oid) {
            Ok(candidate_worked) => {
                *candidate_failure_logged = false;
                backlog |= candidate_worked;
            }
            Err(error) => {
                if !*candidate_failure_logged {
                    log!("synchro projection bootstrap candidate failed: {error}");
                    *candidate_failure_logged = true;
                }
                *candidate_decoder_state = None;
                blocked = true;
            }
        }
    }
    let _ = heartbeat(if blocked { "blocked" } else { "running" }, worker_role_oid);
    if blocked {
        PollSchedule::Blocked
    } else if backlog {
        PollSchedule::Immediate
    } else {
        PollSchedule::Idle
    }
}

fn acquire_worker_poll_gate() -> Result<(), String> {
    run_worker_transaction(|| {
        Spi::connect(|client| {
            client
                .select(
                    "SELECT pg_catalog.pg_advisory_lock_shared($1::bigint)",
                    None,
                    &[crate::WAL_WORKER_GATE_LOCK_KEY.into()],
                )
                .map_err(|_| "locking WAL worker poll failed".to_string())?;
            Ok(())
        })
    })
}

fn release_worker_poll_gate() -> Result<(), String> {
    run_worker_transaction(|| {
        Spi::connect(|client| {
            let released = client
                .select(
                    "SELECT pg_catalog.pg_advisory_unlock_shared($1::bigint) AS released",
                    None,
                    &[crate::WAL_WORKER_GATE_LOCK_KEY.into()],
                )
                .map_err(|_| "unlocking WAL worker poll failed".to_string())?
                .first()
                .get_by_name::<bool, &str>("released")
                .map_err(|_| "reading WAL worker poll unlock failed".to_string())?
                .unwrap_or(false);
            if !released {
                return Err("WAL worker poll lock was not held".to_string());
            }
            Ok(())
        })
    })
}

#[pg_extern]
fn synchro_retry_wal_poison() -> bool {
    Spi::connect_mut(|client| {
        let updated = client
            .update(
                "UPDATE synchro.sync_wal_poison
                 SET retry_requested_at = now()
                 WHERE lifecycle = 'active'
                   AND stream_generation = (
                       SELECT stream_generation
                       FROM synchro.sync_runtime_state
                       WHERE singleton
                   )
                   AND failure_class <> 'truncate_unsupported'",
                None,
                &[],
            )
            .unwrap_or_else(|_| pgrx::error!("requesting WAL poison retry failed"));
        updated.len() == 1
    })
}

fn validate_worker_authorization(
    worker_login: &str,
    expected_identity: &WorkerIdentity,
) -> Result<(), String> {
    run_worker_transaction(|| {
        Spi::connect_mut(|client| {
            let (session_login_oid, worker_role_oid) =
                validated_worker_identity(client, worker_login)?;
            activate_worker_role_in_transaction(client, worker_role_oid)?;
            (|| {
                validate_worker_runtime_identity(
                    client,
                    &expected_identity.startup_runtime.runtime,
                )?;
                if session_login_oid != expected_identity.session_login_oid
                    || worker_role_oid != expected_identity.worker_role_oid
                {
                    return Err("worker group role identity changed".to_string());
                }
                Ok(())
            })()
        })
    })
}

fn validate_worker_role_authorization(
    worker_login: &str,
    expected_identity: &WorkerIdentity,
) -> Result<(), String> {
    run_worker_transaction(|| {
        Spi::connect_mut(|client| {
            let (session_login_oid, worker_role_oid) =
                validated_worker_identity(client, worker_login)?;
            activate_worker_role_in_transaction(client, worker_role_oid)?;
            if session_login_oid != expected_identity.session_login_oid
                || worker_role_oid != expected_identity.worker_role_oid
            {
                return Err("worker group role identity changed".to_string());
            }
            Ok(())
        })
    })
}

fn validate_worker_startup_authorization(
    worker_login: &str,
    expected_identity: &WorkerIdentity,
) -> Result<(), String> {
    run_worker_transaction(|| {
        Spi::connect_mut(|client| {
            let (session_login_oid, worker_role_oid) =
                validated_worker_identity(client, worker_login)?;
            activate_worker_role_in_transaction(client, worker_role_oid)?;
            (|| {
                validate_worker_startup_identity(client, &expected_identity.startup_runtime)?;
                if session_login_oid != expected_identity.session_login_oid
                    || worker_role_oid != expected_identity.worker_role_oid
                {
                    return Err("worker group role identity changed".to_string());
                }
                Ok(())
            })()
        })
    })
}

fn validate_worker_preparation_identity(
    worker_login: &str,
    expected_identity: &WorkerStartupIdentity,
) -> Result<(), String> {
    run_worker_transaction(|| {
        Spi::connect_mut(|client| {
            let (_, worker_role_oid) = validated_worker_identity(client, worker_login)?;
            activate_worker_role_in_transaction(client, worker_role_oid)?;
            validate_worker_startup_identity(client, expected_identity)
        })
    })
}

fn validated_worker_identity(
    client: &SpiClient<'_>,
    worker_login: &str,
) -> Result<(i64, pg_sys::Oid), String> {
    let validation = crate::health::validate_worker_login(client, worker_login)?;
    if !validation.is_valid() {
        return Err("worker login authorization is invalid".to_string());
    }
    let session_user_oid = validation
        .session_user_oid
        .ok_or_else(|| "worker session authorization is invalid".to_string())?;
    if validation.worker_login_oid != Some(session_user_oid) {
        return Err("worker session authorization is invalid".to_string());
    }
    let worker_role_oid = validation
        .worker_role_oid
        .and_then(|oid| u32::try_from(oid).ok())
        .map(pg_sys::Oid::from)
        .filter(|oid| *oid != pg_sys::InvalidOid)
        .ok_or_else(|| "worker group role is invalid".to_string())?;
    Ok((session_user_oid, worker_role_oid))
}

fn activate_worker_role(worker_role_oid: pg_sys::Oid) {
    // SAFETY: Catalog validation proved membership and all negative role attributes.
    unsafe { pg_sys::SetCurrentRoleId(worker_role_oid, false) };
}

fn activate_worker_role_in_transaction(
    _client: &mut SpiClient<'_>,
    worker_role_oid: pg_sys::Oid,
) -> Result<(), String> {
    activate_worker_role(worker_role_oid);
    // SAFETY: The direct role switch must select the validated worker group role.
    if unsafe { pg_sys::GetCurrentRoleId() } != worker_role_oid {
        return Err("worker group role identity changed".to_string());
    }
    Ok(())
}

fn activate_session_login() {
    // SAFETY: PostgreSQL defines InvalidOid as SET ROLE NONE for the session user.
    unsafe { pg_sys::SetCurrentRoleId(pg_sys::InvalidOid, false) };
}

fn prepare_worker(database: &str, worker_login: &str) -> Result<WorkerIdentity, String> {
    let configured_slot = configured_replication_slot();
    let preparation = run_worker_transaction(|| {
        Spi::connect_mut(|client| {
            let (session_login_oid, worker_role_oid) =
                validated_worker_identity(client, worker_login)?;
            activate_worker_role_in_transaction(client, worker_role_oid)?;
            let (_, connected_database) = connected_database(client, database)?;
            let startup = capture_worker_startup_identity(client, &configured_slot)?;
            let slot_exists = worker_slot_exists(client, &startup.runtime.slot_name)?;
            if slot_binding_decision(&startup, slot_exists) == SlotBindingDecision::Fail {
                return Err(UNOWNED_SLOT_COLLISION.to_string());
            }
            let pending_create_intent_id = if startup.active_slot_is_unbound {
                find_pending_slot_operation(
                    client,
                    &startup.runtime.slot_name,
                    "create_active",
                    &startup.runtime.stream_generation,
                )?
            } else {
                None
            };
            Ok(WorkerSlotPreparation {
                session_login_oid,
                worker_role_oid,
                startup,
                connected_database,
                slot_exists,
                pending_create_intent_id,
            })
        })
    })?;
    let startup_runtime = match slot_binding_decision(&preparation.startup, preparation.slot_exists)
    {
        SlotBindingDecision::Fail => return Err(UNOWNED_SLOT_COLLISION.to_string()),
        SlotBindingDecision::Reuse => prepare_bound_worker_slot(&preparation, &configured_slot)?,
        SlotBindingDecision::Create => {
            let intent_id = match preparation.pending_create_intent_id.clone() {
                Some(existing) => existing,
                None => record_slot_operation_intent(
                    preparation.worker_role_oid,
                    &preparation.startup.runtime.slot_name,
                    "create_active",
                    &preparation.startup.runtime.stream_generation,
                    None,
                    None,
                )?,
            };
            let boundary = run_replication_transaction(preparation.worker_role_oid, || {
                Spi::connect_mut(|client| {
                    create_unbound_slot(
                        client,
                        &preparation.startup.runtime.slot_name,
                        &preparation.connected_database,
                    )
                })
            })?;
            bind_unbound_worker_slot(
                &preparation,
                &configured_slot,
                &boundary,
                Some((intent_id.as_str(), "completed")),
            )?
        }
    };
    Ok(WorkerIdentity {
        session_login_oid: preparation.session_login_oid,
        worker_role_oid: preparation.worker_role_oid,
        startup_runtime,
    })
}

fn preparation_runtime_matches(
    expected: &WorkerStartupIdentity,
    prepared: &WorkerStartupIdentity,
) -> bool {
    if !expected.active_slot_is_unbound {
        return expected == prepared;
    }
    !prepared.active_slot_is_unbound
        && prepared.runtime.stream_generation == expected.runtime.stream_generation
        && prepared.runtime.slot_name == expected.runtime.slot_name
}

fn capture_worker_preparation_identity(
    database: &str,
    worker_login: &str,
) -> Result<WorkerStartupIdentity, String> {
    let configured_slot = configured_replication_slot();
    Spi::connect_mut(|client| {
        let (_, worker_role_oid) = validated_worker_identity(client, worker_login)?;
        let _ = connected_database(client, database)?;
        activate_worker_role_in_transaction(client, worker_role_oid)?;
        capture_worker_startup_identity(client, &configured_slot)
    })
}

fn initialize_worker(
    database: &str,
    worker_login_oid: i64,
    worker_role_oid: pg_sys::Oid,
) -> Result<(), String> {
    let configured_slot = configured_replication_slot();
    let publication = publication_name();
    Spi::connect_mut(|client| {
        lock_worker_gate_for_startup(client)?;
        activate_worker_role_in_transaction(client, worker_role_oid)?;
        let (database_oid, connected_database) = connected_database(client, database)?;
        let publication = ensure_publication(client, &publication)?;
        let (runtime, active_slot_is_unbound) =
            capture_worker_runtime_identity(client, &configured_slot)?;
        if active_slot_is_unbound {
            return Err("active replication slot is unavailable".to_string());
        }
        validate_bound_slot(
            client,
            &runtime,
            &connected_database,
            &publication,
            worker_role_oid,
        )?;
        let stream_generation = active_stream_generation(client)?;
        retire_prior_generation_poison(client, &stream_generation)?;
        client
            .update(
                "INSERT INTO synchro.sync_wal_worker_state (
                     worker_id, database_oid, database_name, worker_login_oid,
                     backend_pid, state,
                     registry_generation, materialized_commit_lsn, materialized_end_lsn,
                     heartbeat_at, updated_at
                 )
                 SELECT $1, $2::oid, $3, $4::oid, pg_backend_pid(), 'starting', registry_generation,
                        materialized_commit_lsn, materialized_end_lsn, now(), now()
                 FROM synchro.sync_wal_progress
                 WHERE singleton = true
                 ON CONFLICT (worker_id) DO UPDATE SET
                     database_oid = EXCLUDED.database_oid,
                     database_name = EXCLUDED.database_name,
                     worker_login_oid = EXCLUDED.worker_login_oid,
                     backend_pid = EXCLUDED.backend_pid,
                     state = EXCLUDED.state,
                     registry_generation = EXCLUDED.registry_generation,
                     materialized_commit_lsn = EXCLUDED.materialized_commit_lsn,
                     materialized_end_lsn = EXCLUDED.materialized_end_lsn,
                     heartbeat_at = EXCLUDED.heartbeat_at,
                     updated_at = now()",
                None,
                &[
                    WORKER_ID.into(),
                    database_oid.into(),
                    connected_database.as_str().into(),
                    worker_login_oid.into(),
                ],
            )
            .map_err(|_| "storing worker state failed".to_string())?;
        Ok(())
    })
}

fn connected_database(
    client: &SpiClient<'_>,
    expected_database: &str,
) -> Result<(i64, String), String> {
    let row = client
        .select(
            "SELECT oid::bigint AS database_oid, current_database()::text AS database_name
             FROM pg_catalog.pg_database
             WHERE datname = current_database()",
            None,
            &[],
        )
        .map_err(|_| "loading configured database failed".to_string())?
        .first();
    let database_oid = row
        .get_by_name::<i64, &str>("database_oid")
        .map_err(|_| "loading configured database failed".to_string())?
        .ok_or_else(|| "configured database is unavailable".to_string())?;
    let connected_database = row
        .get_by_name::<String, &str>("database_name")
        .map_err(|_| "loading configured database failed".to_string())?
        .ok_or_else(|| "configured database is unavailable".to_string())?;
    if connected_database != expected_database {
        return Err("worker connected to the wrong database".to_string());
    }
    Ok((database_oid, connected_database))
}

#[cfg(feature = "pg_test")]
pub(crate) fn effective_slot_name(
    client: &SpiClient<'_>,
    configured_slot: &str,
) -> Result<String, String> {
    capture_worker_runtime_identity(client, configured_slot).map(|(identity, _)| identity.slot_name)
}

pub(crate) fn capture_worker_startup_identity(
    client: &SpiClient<'_>,
    configured_slot: &str,
) -> Result<WorkerStartupIdentity, String> {
    capture_worker_runtime_identity(client, configured_slot).map(
        |(runtime, active_slot_is_unbound)| WorkerStartupIdentity {
            runtime,
            active_slot_is_unbound,
        },
    )
}

pub(crate) fn capture_worker_runtime_identity(
    client: &SpiClient<'_>,
    configured_slot: &str,
) -> Result<(WorkerRuntimeIdentity, bool), String> {
    let row = client
        .select(
            "SELECT stream_generation,
                    active_slot_name::text AS active_slot_name
             FROM synchro.sync_runtime_state WHERE singleton = true",
            None,
            &[],
        )
        .map_err(|_| "loading active replication slot failed".to_string())?
        .first();
    let stream_generation = row
        .get_by_name::<String, &str>("stream_generation")
        .map_err(|_| "loading active replication slot failed".to_string())?
        .filter(|value| !value.is_empty())
        .ok_or_else(|| "active stream generation is unavailable".to_string())?;
    let active_slot_name = row
        .get_by_name::<String, &str>("active_slot_name")
        .map_err(|_| "loading active replication slot failed".to_string())?;
    let (slot_name, bootstrap) = match active_slot_name {
        Some(slot) if !slot.is_empty() => (slot, false),
        Some(_) => return Err("active replication slot is invalid".to_string()),
        None if !configured_slot.is_empty() => (configured_slot.to_string(), true),
        None => return Err("configured replication slot is invalid".to_string()),
    };
    Ok((
        WorkerRuntimeIdentity {
            stream_generation,
            slot_name,
        },
        bootstrap,
    ))
}

pub(crate) fn validate_worker_runtime_identity(
    client: &SpiClient<'_>,
    identity: &WorkerRuntimeIdentity,
) -> Result<(), String> {
    validate_worker_identity(client, identity, false)
}

pub(crate) fn validate_worker_startup_identity(
    client: &SpiClient<'_>,
    identity: &WorkerStartupIdentity,
) -> Result<(), String> {
    validate_worker_identity(client, &identity.runtime, identity.active_slot_is_unbound)
}

fn validate_worker_identity(
    client: &SpiClient<'_>,
    identity: &WorkerRuntimeIdentity,
    active_slot_is_unbound: bool,
) -> Result<(), String> {
    let valid = client
        .select(
            "SELECT EXISTS (
                 SELECT 1
                 FROM pg_catalog.pg_namespace namespace
                 WHERE namespace.nspname = 'synchro'
                   AND (
                       SELECT count(*)
                       FROM pg_catalog.pg_class class
                       WHERE class.relnamespace = namespace.oid
                         AND class.relkind IN ('r', 'p')
                         AND class.relname IN (
                             'sync_registry',
                             'sync_registry_generations',
                             'sync_runtime_state',
                             'sync_stream_resets',
                             'sync_wal_poison',
                             'sync_wal_progress',
                             'sync_wal_worker_state'
                         )
                   ) = 7
                   AND EXISTS (
                       SELECT 1
                        FROM synchro.sync_runtime_state runtime
                        WHERE runtime.singleton
                          AND runtime.stream_generation = $1
                          AND (
                              ($3 AND runtime.active_slot_name IS NULL)
                              OR (NOT $3 AND runtime.active_slot_name::text = $2)
                          )
                    )
              ) AS valid",
            None,
            &[
                identity.stream_generation.as_str().into(),
                identity.slot_name.as_str().into(),
                active_slot_is_unbound.into(),
            ],
        )
        .map_err(|_| "validating worker runtime identity failed".to_string())?
        .first()
        .get_by_name::<bool, &str>("valid")
        .map_err(|_| "validating worker runtime identity failed".to_string())?
        .unwrap_or(false);
    if !valid {
        return Err("worker runtime identity changed".to_string());
    }
    Ok(())
}

struct PollRuntime {
    identity: RuntimeCaptureIdentity,
    poison: (bool, bool),
    candidate_possible: bool,
}

fn validated_runtime(worker_role_oid: pg_sys::Oid) -> Result<PollRuntime, String> {
    run_worker_transaction(|| {
        Spi::connect_mut(|client| {
            activate_worker_role_in_transaction(client, worker_role_oid)?;
            load_poll_runtime(client)
        })
    })
}

// The worker gate protects the runtime binding. A positive candidate probe
// still requires the complete post-poll bootstrap and slot validation.
fn load_poll_runtime(client: &mut SpiClient<'_>) -> Result<PollRuntime, String> {
    let publication = publication_name();
    let row = client.select(concat!(
        "SELECT runtime.stream_generation,
                runtime.active_slot_name::text AS active_slot_name,
                progress.registry_generation,
                EXISTS (SELECT 1 FROM synchro.sync_stream_resets
                        WHERE operation_kind = 'projection_bootstrap'
                          AND lifecycle = 'catching_up') AS candidate_possible,
                EXISTS (
                    SELECT 1 FROM synchro.sync_registry_generations registry
                    JOIN pg_catalog.pg_replication_slots slot ON slot.slot_name = runtime.active_slot_name
                    JOIN pg_catalog.pg_publication publication
                      ON publication.oid = runtime.active_publication_oid
                     AND publication.pubname = runtime.active_publication_name
                     AND publication.pubname::text = $1
                     AND NOT publication.puballtables
                    JOIN pg_catalog.pg_database database
                      ON database.oid = slot.datoid
                     AND database.datname = pg_catalog.current_database()
                    WHERE registry.generation = progress.registry_generation
                      AND registry.state = 'active'
                      AND registry.validated
                      AND registry.stream_generation = runtime.stream_generation
                      AND progress.stream_generation = runtime.stream_generation
                      AND runtime.active_publication_name::text = $1
                      AND progress.generation_start_lsn IS NOT NULL
                      AND COALESCE(progress.acknowledged_end_lsn, progress.generation_start_lsn)
                          = slot.confirmed_flush_lsn
                      AND slot.slot_type = 'logical'
                      AND slot.plugin = 'pgoutput'
                      AND NOT slot.temporary
                      AND ", crate::slot::invalidation_reason!("slot"), " IS NULL
                      AND slot.wal_status IS DISTINCT FROM 'lost'
                      AND slot.restart_lsn IS NOT NULL
                      AND slot.confirmed_flush_lsn IS NOT NULL
                ) AS valid
         FROM synchro.sync_runtime_state runtime
         JOIN synchro.sync_wal_progress progress ON progress.singleton
         WHERE runtime.singleton"),
         None, &[publication.as_str().into()])
        .map_err(|_| "loading active capture identity failed".to_string())?
        .first();
    let identity = RuntimeCaptureIdentity {
        stream_generation: row
            .get_by_name::<String, &str>("stream_generation")
            .map_err(|_| "loading active capture identity failed".to_string())?
            .filter(|value| !value.is_empty())
            .ok_or_else(|| "active stream generation is unavailable".to_string())?,
        slot_name: row
            .get_by_name::<String, &str>("active_slot_name")
            .map_err(|_| "loading active capture identity failed".to_string())?
            .filter(|value| !value.is_empty())
            .ok_or_else(|| "active replication slot is unavailable".to_string())?,
        registry_generation: row
            .get_by_name::<i64, &str>("registry_generation")
            .map_err(|_| "loading active capture identity failed".to_string())?
            .filter(|value| *value > 0)
            .ok_or_else(|| "active registry generation is unavailable".to_string())?,
    };
    if row
        .get_by_name::<bool, _>("valid")
        .map_err(|_| "validating active replication slot failed".to_string())?
        != Some(true)
    {
        return Err("active replication slot is invalid".to_string());
    }
    let candidate_possible = row
        .get_by_name::<bool, _>("candidate_possible")
        .map_err(|_| "loading candidate bootstrap failed".to_string())?
        .unwrap_or(true);
    let poison = load_active_poison_state(client, &identity.stream_generation)?;
    Ok(PollRuntime {
        identity,
        poison,
        candidate_possible,
    })
}

fn prepare_bound_worker_slot(
    preparation: &WorkerSlotPreparation,
    configured_slot: &str,
) -> Result<WorkerStartupIdentity, String> {
    run_worker_transaction(|| {
        Spi::connect_mut(|client| {
            activate_worker_role_in_transaction(client, preparation.worker_role_oid)?;
            let publication = ensure_publication(client, &publication_name())?;
            validate_bound_slot(
                client,
                &preparation.startup.runtime,
                &preparation.connected_database,
                &publication,
                preparation.worker_role_oid,
            )?;
            let prepared = capture_worker_startup_identity(client, configured_slot)?;
            if prepared.active_slot_is_unbound {
                return Err("active replication slot is unavailable".to_string());
            }
            Ok(prepared)
        })
    })
}

fn worker_slot_exists(client: &mut SpiClient<'_>, slot: &str) -> Result<bool, String> {
    client
        .select(
            "SELECT EXISTS (
                 SELECT 1 FROM pg_catalog.pg_replication_slots WHERE slot_name = $1
             ) AS present",
            None,
            &[slot.into()],
        )
        .map_err(|_| "checking replication slot failed".to_string())?
        .first()
        .get_by_name::<bool, &str>("present")
        .map_err(|_| "checking replication slot failed".to_string())?
        .ok_or_else(|| "checking replication slot failed".to_string())
}

fn find_pending_slot_operation(
    client: &SpiClient<'_>,
    slot_name: &str,
    operation_kind: &str,
    stream_generation: &str,
) -> Result<Option<String>, String> {
    let rows = client
        .select(
            "SELECT operation_id::text AS operation_id
             FROM synchro.sync_slot_operations
             WHERE slot_name = $1::name
               AND operation_kind = $2
               AND stream_generation = $3
               AND state = 'pending'
             ORDER BY created_at DESC
             LIMIT 1",
            None,
            &[
                slot_name.into(),
                operation_kind.into(),
                stream_generation.into(),
            ],
        )
        .map_err(|_| "loading pending slot operation intent failed".to_string())?;
    let Some(row) = rows.into_iter().next() else {
        return Ok(None);
    };
    row.get_by_name::<String, &str>("operation_id")
        .map_err(|_| "reading pending slot operation intent failed".to_string())
}

fn record_slot_operation_intent(
    worker_role_oid: pg_sys::Oid,
    slot_name: &str,
    operation_kind: &str,
    stream_generation: &str,
    expected_previous_lsn: Option<&str>,
    target_lsn: Option<&str>,
) -> Result<String, String> {
    run_worker_transaction(|| {
        Spi::connect_mut(|client| {
            activate_worker_role_in_transaction(client, worker_role_oid)?;
            client
                .update(
                    "INSERT INTO synchro.sync_slot_operations (
                         slot_name, operation_kind, stream_generation,
                         expected_previous_lsn, target_lsn, state
                     ) VALUES ($1::name, $2, $3, $4::pg_lsn, $5::pg_lsn, 'pending')
                     RETURNING operation_id::text AS operation_id",
                    None,
                    &[
                        slot_name.into(),
                        operation_kind.into(),
                        stream_generation.into(),
                        expected_previous_lsn.into(),
                        target_lsn.into(),
                    ],
                )
                .map_err(|_| "recording slot operation intent failed".to_string())?
                .first()
                .get_by_name::<String, &str>("operation_id")
                .map_err(|_| "reading slot operation intent failed".to_string())?
                .ok_or_else(|| "slot operation intent was not returned".to_string())
        })
    })
}

fn finish_slot_operation_intent(
    client: &mut SpiClient<'_>,
    operation_id: &str,
    final_state: &str,
) -> Result<(), String> {
    let updated = client
        .update(
            "UPDATE synchro.sync_slot_operations
             SET state = $2, completed_at = now()
             WHERE operation_id = $1::uuid
               AND state = 'pending'",
            None,
            &[operation_id.into(), final_state.into()],
        )
        .map_err(|_| "completing slot operation intent failed".to_string())?
        .len();
    if updated != 1 {
        return Err("slot operation intent state changed before completion".to_string());
    }
    Ok(())
}

fn reconcile_pending_advance_intents(
    client: &mut SpiClient<'_>,
    slot_name: &str,
    operation_kind: &str,
    stream_generation: &str,
    observed_slot_lsn: u64,
    original_acknowledged_lsn: u64,
    processed_end_lsn: u64,
) -> Result<(), String> {
    let pending_rows = client
        .update(
            "SELECT operation_id::text AS operation_id,
                    expected_previous_lsn::text AS expected_previous_lsn,
                    target_lsn::text AS target_lsn
             FROM synchro.sync_slot_operations
             WHERE slot_name = $1::name
               AND operation_kind = $2
               AND stream_generation = $3
               AND state = 'pending'
             ORDER BY created_at ASC
             FOR UPDATE",
            None,
            &[
                slot_name.into(),
                operation_kind.into(),
                stream_generation.into(),
            ],
        )
        .map_err(|_| "loading pending slot advance intents failed".to_string())?;
    let mut intents = Vec::with_capacity(pending_rows.len());
    for row in pending_rows {
        let operation_id = row
            .get_by_name::<String, &str>("operation_id")
            .map_err(|_| "reading pending slot advance intent failed".to_string())?
            .ok_or_else(|| "pending slot advance intent id is missing".to_string())?;
        let expected_prev = row
            .get_by_name::<String, &str>("expected_previous_lsn")
            .map_err(|_| "reading pending slot advance expected LSN failed".to_string())?
            .and_then(|value| parse_lsn(&value))
            .ok_or_else(|| {
                "pending slot advance intent has no expected previous LSN".to_string()
            })?;
        let target = row
            .get_by_name::<String, &str>("target_lsn")
            .map_err(|_| "reading pending slot advance target LSN failed".to_string())?
            .and_then(|value| parse_lsn(&value))
            .ok_or_else(|| "pending slot advance intent has no target LSN".to_string())?;
        intents.push((operation_id, expected_prev, target));
    }
    for (operation_id, expected_prev, target) in intents {
        if observed_slot_lsn > processed_end_lsn {
            return Err(
                "replication slot advanced beyond durable materialization boundary".to_string(),
            );
        }
        if expected_prev != original_acknowledged_lsn {
            return Err(
                "pending slot advance intent expected previous LSN does not match durable acknowledgement"
                    .to_string(),
            );
        }
        let final_state = if observed_slot_lsn == target && target <= processed_end_lsn {
            "reconciled"
        } else if observed_slot_lsn == expected_prev {
            "failed"
        } else {
            return Err(
                "pending slot advance intent does not match observed replication slot boundary"
                    .to_string(),
            );
        };
        finish_slot_operation_intent(client, &operation_id, final_state)?;
    }
    Ok(())
}

fn confirm_existing_unbound_slot(
    client: &mut SpiClient<'_>,
    slot: &str,
    connected_database: &str,
) -> Result<String, String> {
    client
        .select(
            concat!(
                "SELECT confirmed_flush_lsn::text AS confirmed_flush_lsn
             FROM pg_catalog.pg_replication_slots slot
             WHERE slot_name = $1
               AND slot_type = 'logical'
               AND plugin = 'pgoutput'
               AND database = $2
               AND NOT temporary
               AND ",
                crate::slot::invalidation_reason!("slot"),
                " IS NULL
               AND wal_status IS DISTINCT FROM 'lost'
               AND restart_lsn IS NOT NULL
               AND confirmed_flush_lsn IS NOT NULL"
            ),
            None,
            &[slot.into(), connected_database.into()],
        )
        .map_err(|_| "confirming existing replication slot failed".to_string())?
        .first()
        .get_by_name::<String, &str>("confirmed_flush_lsn")
        .map_err(|_| "confirming existing replication slot failed".to_string())?
        .ok_or_else(|| "existing replication slot is invalid for reconciliation".to_string())
}

fn create_unbound_slot(
    client: &mut SpiClient<'_>,
    slot: &str,
    connected_database: &str,
) -> Result<String, String> {
    client
        .select(
            "SELECT pg_catalog.pg_create_logical_replication_slot($1, 'pgoutput')",
            None,
            &[slot.into()],
        )
        .map_err(|_| "creating replication slot failed".to_string())?;
    confirm_existing_unbound_slot(client, slot, connected_database)
}

fn bind_unbound_worker_slot(
    preparation: &WorkerSlotPreparation,
    configured_slot: &str,
    boundary: &str,
    intent: Option<(&str, &str)>,
) -> Result<WorkerStartupIdentity, String> {
    run_worker_transaction(|| {
        Spi::connect_mut(|client| {
            activate_worker_role_in_transaction(client, preparation.worker_role_oid)?;
            let publication = ensure_publication(client, &publication_name())?;
            bind_replacement_slot(client, &preparation.startup, &publication, boundary)?;
            if let Some((operation_id, final_state)) = intent {
                finish_slot_operation_intent(client, operation_id, final_state)?;
            }
            let prepared = capture_worker_startup_identity(client, configured_slot)?;
            if prepared.active_slot_is_unbound {
                return Err("active replication slot is unavailable".to_string());
            }
            Ok(prepared)
        })
    })
}

fn bind_replacement_slot(
    client: &mut SpiClient<'_>,
    startup: &WorkerStartupIdentity,
    publication: &PublicationIdentity,
    boundary: &str,
) -> Result<(), String> {
    let slot = startup.runtime.slot_name.as_str();
    let bound = client
        .update(
            "WITH progress AS (
                 SELECT stream_generation
                 FROM synchro.sync_wal_progress
                 WHERE singleton
                   AND stream_generation = $1
                   AND generation_start_lsn IS NULL
                   AND materialized_commit_lsn IS NULL
                   AND materialized_end_lsn IS NULL
                   AND acknowledged_end_lsn IS NULL
                   AND processed_end_lsn IS NULL
                 FOR UPDATE
             ), runtime AS (
                 UPDATE synchro.sync_runtime_state
                 SET active_slot_name = $2,
                     active_publication_name = $3::name,
                     active_publication_oid = $4::oid,
                     updated_at = now()
                 FROM progress
                 WHERE synchro.sync_runtime_state.singleton
                   AND synchro.sync_runtime_state.stream_generation = $1
                   AND synchro.sync_runtime_state.active_slot_name IS NULL
                 RETURNING synchro.sync_runtime_state.stream_generation
             )
             UPDATE synchro.sync_wal_progress progress
             SET generation_start_lsn = $5::pg_lsn,
                 processed_end_lsn = $5::pg_lsn,
                 updated_at = now()
             FROM runtime
             WHERE progress.singleton
               AND progress.stream_generation = runtime.stream_generation",
            None,
            &[
                startup.runtime.stream_generation.as_str().into(),
                slot.into(),
                publication.name.as_str().into(),
                publication.oid.into(),
                boundary.into(),
            ],
        )
        .map_err(|_| "binding fresh replication slot failed".to_string())?
        .len();
    if bound != 1 {
        return Err("unbound stream progress is invalid".to_string());
    }
    Ok(())
}

/// Only a bound runtime row is ownership evidence for an existing slot.
/// An unbound runtime creates the configured slot only when it is missing.
/// An existing slot with the configured name can belong to another consumer,
/// so startup fails and leaves it unchanged for an explicit operator decision.
pub(crate) fn slot_binding_decision(
    runtime_state: &WorkerStartupIdentity,
    slot_exists: bool,
) -> SlotBindingDecision {
    match (runtime_state.active_slot_is_unbound, slot_exists) {
        (false, _) => SlotBindingDecision::Reuse,
        (true, false) => SlotBindingDecision::Create,
        (true, true) => SlotBindingDecision::Fail,
    }
}

fn validate_bound_slot(
    client: &mut SpiClient<'_>,
    runtime: &WorkerRuntimeIdentity,
    connected_database: &str,
    publication: &PublicationIdentity,
    worker_role_oid: pg_sys::Oid,
) -> Result<(), String> {
    let valid = client
        .select(
            concat!(
                "SELECT EXISTS (
                 SELECT 1
                 FROM synchro.sync_runtime_state runtime
                 JOIN synchro.sync_wal_progress progress ON progress.singleton
                 JOIN synchro.sync_registry_generations registry
                   ON registry.generation = progress.registry_generation
                  AND registry.state = 'active'
                  AND registry.validated
                  AND registry.stream_generation = runtime.stream_generation
                 JOIN pg_catalog.pg_replication_slots slot
                   ON slot.slot_name = runtime.active_slot_name
                 JOIN pg_catalog.pg_database database
                   ON database.oid = slot.datoid
                  AND database.datname::text = $3
                 JOIN pg_catalog.pg_publication publication
                   ON publication.oid = runtime.active_publication_oid
                  AND publication.pubname = runtime.active_publication_name
                  AND publication.pubname::text = $4
                  AND NOT publication.puballtables
                 WHERE runtime.singleton
                   AND runtime.stream_generation = $1
                   AND runtime.active_slot_name::text = $2
                   AND runtime.active_publication_name::text = $4
                   AND progress.stream_generation = runtime.stream_generation
                   AND progress.generation_start_lsn IS NOT NULL
                   AND slot.slot_type = 'logical'
                   AND slot.plugin = 'pgoutput'
                   AND NOT slot.temporary
                   AND ",
                crate::slot::invalidation_reason!("slot"),
                " IS NULL
                   AND slot.wal_status IS DISTINCT FROM 'lost'
                   AND slot.restart_lsn IS NOT NULL
                   AND slot.confirmed_flush_lsn IS NOT NULL
             ) AS valid"
            ),
            None,
            &[
                runtime.stream_generation.as_str().into(),
                runtime.slot_name.as_str().into(),
                connected_database.into(),
                publication.name.as_str().into(),
            ],
        )
        .map_err(|_| "validating active replication slot failed".to_string())?
        .first()
        .get_by_name::<bool, &str>("valid")
        .map_err(|_| "validating active replication slot failed".to_string())?
        .unwrap_or(false);
    if !valid {
        return Err("active replication slot is invalid".to_string());
    }
    let row = client
        .update(
            "SELECT slot.confirmed_flush_lsn::text AS actual_lsn,
                    COALESCE(
                        progress.acknowledged_end_lsn,
                        progress.generation_start_lsn
                    )::text AS expected_lsn,
                    progress.generation_start_lsn::text AS generation_start_lsn,
                    progress.processed_end_lsn::text AS processed_end_lsn
             FROM synchro.sync_runtime_state runtime
             JOIN synchro.sync_wal_progress progress
               ON progress.singleton
              AND progress.stream_generation = runtime.stream_generation
             JOIN pg_catalog.pg_replication_slots slot
               ON slot.slot_name = runtime.active_slot_name
             WHERE runtime.singleton
               AND runtime.stream_generation = $1
               AND runtime.active_slot_name::text = $2
             FOR UPDATE OF progress",
            None,
            &[
                runtime.stream_generation.as_str().into(),
                runtime.slot_name.as_str().into(),
            ],
        )
        .map_err(|_| "reading active replication slot boundary failed".to_string())?
        .first();
    let actual = row
        .get_by_name::<String, &str>("actual_lsn")
        .map_err(|_| "reading active replication slot boundary failed".to_string())?
        .and_then(|value| parse_lsn(&value))
        .ok_or_else(|| "active replication slot boundary is invalid".to_string())?;
    let expected = row
        .get_by_name::<String, &str>("expected_lsn")
        .map_err(|_| "reading active replication slot boundary failed".to_string())?
        .and_then(|value| parse_lsn(&value))
        .ok_or_else(|| "active replication acknowledgement is invalid".to_string())?;
    let generation_start = row
        .get_by_name::<String, &str>("generation_start_lsn")
        .map_err(|_| "reading active replication slot boundary failed".to_string())?
        .and_then(|value| parse_lsn(&value))
        .ok_or_else(|| "active replication generation start is invalid".to_string())?;
    let processed_end = row
        .get_by_name::<String, &str>("processed_end_lsn")
        .map_err(|_| "active replication processed boundary is invalid".to_string())?
        .and_then(|value| parse_lsn(&value))
        .ok_or_else(|| "active replication processed boundary is invalid".to_string())?;
    // Validate and reconcile any pending advance_active intent against the
    // observed slot LSN and original durable acknowledgement before adoption.
    reconcile_pending_advance_intents(
        client,
        &runtime.slot_name,
        "advance_active",
        &runtime.stream_generation,
        actual,
        expected,
        processed_end,
    )?;
    match startup_slot_reconciliation(actual, generation_start, expected, processed_end)? {
        SlotReconciliation::Current => {}
        SlotReconciliation::AdoptSlot(reconciled) => {
            let requested = format_lsn(reconciled);
            let expected_str = format_lsn(expected);
            let updated = client
                .update(
                    "UPDATE synchro.sync_wal_progress
                     SET acknowledged_end_lsn = $1::pg_lsn, updated_at = now()
                     WHERE singleton
                       AND stream_generation = $2
                       AND COALESCE(acknowledged_end_lsn, generation_start_lsn) = $3::pg_lsn
                       AND processed_end_lsn >= $1::pg_lsn",
                    None,
                    &[
                        requested.as_str().into(),
                        runtime.stream_generation.as_str().into(),
                        expected_str.as_str().into(),
                    ],
                )
                .map_err(|_| "reconciling active replication slot failed".to_string())?
                .len();
            if updated != 1 {
                return Err("active replication slot boundary changed".to_string());
            }
        }
        SlotReconciliation::RestoreSlot(acknowledged) => {
            let requested = format_lsn(acknowledged);
            // The worker group role has NOREPLICATION. The session login can advance the slot.
            activate_session_login();
            let restored = client
                .select(
                    "SELECT end_lsn::text AS end_lsn
                     FROM pg_catalog.pg_replication_slot_advance($1, $2::pg_lsn)",
                    None,
                    &[runtime.slot_name.as_str().into(), requested.as_str().into()],
                )
                .and_then(|rows| rows.first().get_by_name::<String, &str>("end_lsn"));
            activate_worker_role_in_transaction(client, worker_role_oid)?;
            if restored.ok().flatten().and_then(|value| parse_lsn(&value)) != Some(acknowledged) {
                return Err("active replication slot restore failed".to_string());
            }
        }
    }
    Ok(())
}

fn startup_slot_reconciliation(
    actual: u64,
    generation_start: u64,
    acknowledged: u64,
    processed_end: u64,
) -> Result<SlotReconciliation, String> {
    if actual == acknowledged {
        return Ok(SlotReconciliation::Current);
    }
    if acknowledged < actual && actual <= processed_end {
        return Ok(SlotReconciliation::AdoptSlot(actual));
    }
    if generation_start <= actual && actual < acknowledged {
        return Ok(SlotReconciliation::RestoreSlot(acknowledged));
    }
    Err("active replication slot is invalid".to_string())
}

fn ensure_publication(
    client: &mut SpiClient<'_>,
    publication: &str,
) -> Result<PublicationIdentity, String> {
    let rows = client
        .select(
            "SELECT oid::bigint AS publication_oid, puballtables
             FROM pg_catalog.pg_publication WHERE pubname = $1",
            None,
            &[publication.into()],
        )
        .map_err(|_| "checking publication failed".to_string())?;
    if let Some(row) = rows.into_iter().next() {
        if row
            .get_by_name::<bool, &str>("puballtables")
            .map_err(|_| "checking publication failed".to_string())?
            .unwrap_or(true)
        {
            return Err("configured publication must be explicit".to_string());
        }
        let oid = row
            .get_by_name::<i64, &str>("publication_oid")
            .map_err(|_| "checking publication failed".to_string())?
            .filter(|oid| *oid > 0)
            .ok_or_else(|| "configured publication is unavailable".to_string())?;
        return Ok(PublicationIdentity {
            name: publication.to_string(),
            oid,
        });
    }

    Err("configured publication is unavailable".to_string())
}

/// Startup reads the registry outside the poll gate. An extension update takes
/// the gate exclusively before it alters those tables, so a startup
/// transaction waits for the update, or the update waits for it, before either
/// one holds a table lock that the other needs.
fn lock_worker_gate_for_startup(client: &SpiClient<'_>) -> Result<(), String> {
    client
        .select(
            "SELECT pg_catalog.pg_advisory_xact_lock_shared($1::bigint)",
            None,
            &[crate::WAL_WORKER_GATE_LOCK_KEY.into()],
        )
        .map_err(|_| "locking WAL worker startup failed".to_string())?;
    Ok(())
}

fn fresh_decoder(worker_role_oid: pg_sys::Oid) -> Result<DecoderState, String> {
    let identity = validated_runtime(worker_role_oid)?.identity;
    fresh_decoder_for(identity, worker_role_oid)
}

fn fresh_decoder_for(
    identity: RuntimeCaptureIdentity,
    worker_role_oid: pg_sys::Oid,
) -> Result<DecoderState, String> {
    run_worker_transaction(|| {
        Spi::connect_mut(|client| {
            lock_worker_gate_for_startup(client)?;
            activate_worker_role_in_transaction(client, worker_role_oid)?;
            if load_poll_runtime(client)?.identity != identity {
                return Err("active replication slot is invalid".to_string());
            }
            let registry =
                load_registry_generation_for_worker(client, identity.registry_generation)
                    .map_err(|error| format!("loading active registry failed: {error}"))?;
            let mut decoder = WalDecoder::new();
            decoder.preload_relations(preload_relations(client, &registry)?);
            Ok(DecoderState { identity, decoder })
        })
    })
}

fn poll_candidate_once(
    decoder_state: &mut Option<CandidateDecoderState>,
    worker_role_oid: pg_sys::Oid,
) -> Result<bool, String> {
    let Some(mut bootstrap) = load_candidate_bootstrap()? else {
        *decoder_state = None;
        return Ok(false);
    };
    bootstrap.acknowledged_end_lsn = validate_candidate_slot_boundary(&bootstrap, worker_role_oid)?;
    if decoder_state
        .as_ref()
        .is_none_or(|state| state.identity != bootstrap.identity)
    {
        *decoder_state = Some(fresh_candidate_decoder(&bootstrap)?);
    }
    let state = decoder_state
        .as_mut()
        .ok_or_else(|| "candidate decoder is unavailable".to_string())?;
    poll_candidate_and_process(&mut state.decoder, &bootstrap, worker_role_oid)
}

fn load_candidate_bootstrap() -> Result<Option<CandidateBootstrap>, String> {
    run_worker_transaction(|| {
        Spi::connect(|client| {
            let rows = client
                .select(
                    "SELECT reset.reset_id::text AS bootstrap_id,
                            reset.candidate_slot_name::text AS candidate_slot_name,
                            reset.source_stream_generation,
                            reset.source_registry_generation,
                            reset.target_registry_generation,
                            reset.consistent_point::text AS consistent_point,
                            reset.activation_barrier::text AS activation_barrier,
                            COALESCE(
                                reset.candidate_acknowledged_end_lsn,
                                reset.consistent_point
                            )::text AS acknowledged_end_lsn
                     FROM synchro.sync_stream_resets reset
                     JOIN synchro.sync_runtime_state runtime
                       ON runtime.singleton
                      AND runtime.stream_generation = reset.source_stream_generation
                      AND runtime.active_slot_name::text = reset.old_slot_name::text
                     JOIN synchro.sync_wal_progress progress
                       ON progress.singleton
                      AND progress.stream_generation = reset.source_stream_generation
                      AND progress.registry_generation = reset.source_registry_generation
                      JOIN synchro.sync_registry_generations target
                        ON target.generation = reset.target_registry_generation
                       AND target.stream_generation = reset.source_stream_generation
                      AND target.state = 'pending'
                      AND target.validated
                     JOIN pg_catalog.pg_database database
                       ON database.oid = reset.database_oid
                      AND database.datname::text = reset.database_name::text
                      AND database.datname = pg_catalog.current_database()
                     WHERE reset.operation_kind = 'projection_bootstrap'
                       AND reset.lifecycle = 'catching_up'
                       AND reset.plugin = 'pgoutput'
                       AND reset.consistent_point IS NOT NULL
                       AND reset.activation_barrier IS NOT NULL
                     ORDER BY reset.reset_id
                     LIMIT 2",
                    None,
                    &[],
                )
                .map_err(|_| "loading candidate bootstrap failed".to_string())?;
            if rows.len() > 1 {
                return Err("multiple candidate bootstraps are catching up".to_string());
            }
            let Some(row) = rows.into_iter().next() else {
                return Ok(None);
            };
            let bootstrap_id = row
                .get_by_name::<String, &str>("bootstrap_id")
                .map_err(|_| "reading candidate bootstrap failed".to_string())?
                .filter(|value| !value.is_empty())
                .ok_or_else(|| "candidate bootstrap identity is unavailable".to_string())?;
            let slot_name = row
                .get_by_name::<String, &str>("candidate_slot_name")
                .map_err(|_| "reading candidate bootstrap failed".to_string())?
                .filter(|value| !value.is_empty())
                .ok_or_else(|| "candidate slot identity is unavailable".to_string())?;
            let source_stream_generation = row
                .get_by_name::<String, &str>("source_stream_generation")
                .map_err(|_| "reading candidate bootstrap failed".to_string())?
                .filter(|value| !value.is_empty())
                .ok_or_else(|| "candidate stream identity is unavailable".to_string())?;
            let source_registry_generation = row
                .get_by_name::<i64, &str>("source_registry_generation")
                .map_err(|_| "reading candidate bootstrap failed".to_string())?
                .filter(|value| *value > 0)
                .ok_or_else(|| "candidate source registry is unavailable".to_string())?;
            let registry_generation = row
                .get_by_name::<i64, &str>("target_registry_generation")
                .map_err(|_| "reading candidate bootstrap failed".to_string())?
                .filter(|value| *value > source_registry_generation)
                .ok_or_else(|| "candidate target registry is unavailable".to_string())?;
            let consistent_point = required_lsn(&row, "consistent_point")?;
            let activation_barrier = required_lsn(&row, "activation_barrier")?;
            let acknowledged_end_lsn = required_lsn(&row, "acknowledged_end_lsn")?;
            if acknowledged_end_lsn < consistent_point
                || acknowledged_end_lsn > activation_barrier
                || activation_barrier < consistent_point
            {
                return Err("candidate bootstrap boundary is invalid".to_string());
            }
            Ok(Some(CandidateBootstrap {
                identity: CandidateCaptureIdentity {
                    bootstrap_id,
                    slot_name,
                    registry_generation,
                },
                source_stream_generation,
                source_registry_generation,
                consistent_point,
                activation_barrier,
                acknowledged_end_lsn,
            }))
        })
    })
}

fn required_lsn(row: &impl CandidateRow, name: &str) -> Result<u64, String> {
    row.candidate_text(name)
        .map_err(|_| "reading candidate bootstrap boundary failed".to_string())?
        .and_then(|value| parse_lsn(&value))
        .ok_or_else(|| "candidate bootstrap boundary is unavailable".to_string())
}

fn fresh_candidate_decoder(
    bootstrap: &CandidateBootstrap,
) -> Result<CandidateDecoderState, String> {
    let identity = bootstrap.identity.clone();
    run_worker_transaction(|| {
        Spi::connect_mut(|client| {
            validate_candidate_binding(client, bootstrap, false)?;
            let registry =
                load_registry_generation_from_client(client, identity.registry_generation)
                    .map_err(|_| "loading candidate registry failed".to_string())?;
            let mut decoder = WalDecoder::new();
            decoder.preload_relations(preload_relations(client, &registry)?);
            Ok(CandidateDecoderState { identity, decoder })
        })
    })
}

fn validate_candidate_slot_boundary(
    bootstrap: &CandidateBootstrap,
    worker_role_oid: pg_sys::Oid,
) -> Result<u64, String> {
    run_replication_transaction(worker_role_oid, || {
        Spi::connect_mut(|client| {
            let slot_rows = client
                .select(
                    concat!(
                        "SELECT slot.confirmed_flush_lsn::text AS actual_lsn
                     FROM pg_catalog.pg_replication_slots slot
                     JOIN pg_catalog.pg_database database ON database.oid = slot.datoid
                     WHERE slot.slot_name = $1
                       AND slot.slot_type = 'logical'
                       AND slot.plugin = 'pgoutput'
                       AND database.datname = pg_catalog.current_database()
                       AND NOT slot.temporary
                       AND ",
                        crate::slot::invalidation_reason!("slot"),
                        " IS NULL
                       AND slot.wal_status IS DISTINCT FROM 'lost'
                       AND slot.restart_lsn IS NOT NULL
                       AND slot.restart_lsn <= $2::pg_lsn
                       AND slot.confirmed_flush_lsn IS NOT NULL"
                    ),
                    None,
                    &[
                        bootstrap.identity.slot_name.as_str().into(),
                        format_lsn(bootstrap.consistent_point).as_str().into(),
                    ],
                )
                .map_err(|_| "validating candidate slot failed".to_string())?;
            let actual_lsn = slot_rows
                .into_iter()
                .next()
                .and_then(|row| row.get_by_name::<String, &str>("actual_lsn").ok().flatten())
                .and_then(|value| parse_lsn(&value))
                .ok_or_else(|| "candidate slot boundary is invalid".to_string())?;
            activate_worker_role_in_transaction(client, worker_role_oid)?;
            validate_candidate_binding(client, bootstrap, true)?;
            let materialized_end = client
                .select(
                    "SELECT COALESCE(candidate_materialized_end_lsn, consistent_point)::text AS end_lsn
                     FROM synchro.sync_stream_resets
                     WHERE reset_id = $1::uuid",
                    None,
                    &[bootstrap.identity.bootstrap_id.as_str().into()],
                )
                .map_err(|_| "reading candidate materialized boundary failed".to_string())?
                .first()
                .get_by_name::<String, &str>("end_lsn")
                .map_err(|_| "reading candidate materialized boundary failed".to_string())?
                .and_then(|value| parse_lsn(&value))
                .ok_or_else(|| "candidate materialized boundary is unavailable".to_string())?;

            let original_acknowledged = bootstrap.acknowledged_end_lsn;
            let mut effective_acknowledged = original_acknowledged;
            if actual_lsn > effective_acknowledged
                && actual_lsn <= materialized_end
                && actual_lsn <= bootstrap.activation_barrier
            {
                let has_matching_intent = client
                    .select(
                        "SELECT EXISTS (
                             SELECT 1
                             FROM synchro.sync_slot_operations
                             WHERE slot_name = $1::name
                               AND operation_kind = 'advance_candidate'
                               AND stream_generation = $2
                               AND state = 'pending'
                               AND expected_previous_lsn = $3::pg_lsn
                               AND target_lsn = $4::pg_lsn
                         ) AS matched",
                        None,
                        &[
                            bootstrap.identity.slot_name.as_str().into(),
                            bootstrap.source_stream_generation.as_str().into(),
                            format_lsn(original_acknowledged).as_str().into(),
                            format_lsn(actual_lsn).as_str().into(),
                        ],
                    )
                    .map_err(|_| "checking candidate advance intent failed".to_string())?
                    .first()
                    .get_by_name::<bool, &str>("matched")
                    .map_err(|_| "reading candidate advance intent failed".to_string())?
                    .unwrap_or(false);
                if !has_matching_intent {
                    return Err("candidate slot boundary is invalid".to_string());
                }
                let updated = client
                    .update(
                        "UPDATE synchro.sync_stream_resets
                         SET candidate_acknowledged_end_lsn = $2::pg_lsn,
                             updated_at = now()
                         WHERE reset_id = $1::uuid
                           AND operation_kind = 'projection_bootstrap'
                           AND lifecycle = 'catching_up'
                           AND COALESCE(candidate_acknowledged_end_lsn, consistent_point) = $3::pg_lsn",
                        None,
                        &[
                            bootstrap.identity.bootstrap_id.as_str().into(),
                            format_lsn(actual_lsn).as_str().into(),
                            format_lsn(original_acknowledged).as_str().into(),
                        ],
                    )
                    .map_err(|_| "reconciling candidate slot acknowledgement failed".to_string())?
                    .len();
                if updated != 1 {
                    return Err(
                        "candidate slot acknowledgement changed during reconciliation".to_string(),
                    );
                }
                effective_acknowledged = actual_lsn;
            } else if actual_lsn != effective_acknowledged {
                return Err("candidate slot boundary is invalid".to_string());
            }

            reconcile_pending_advance_intents(
                client,
                &bootstrap.identity.slot_name,
                "advance_candidate",
                &bootstrap.source_stream_generation,
                actual_lsn,
                original_acknowledged,
                materialized_end,
            )?;
            Ok(effective_acknowledged)
        })
    })
}

fn validate_candidate_binding(
    client: &mut SpiClient<'_>,
    bootstrap: &CandidateBootstrap,
    for_update: bool,
) -> Result<(), String> {
    if for_update {
        let locked = client
            .update(
                "SELECT 1 AS locked
                 FROM synchro.sync_stream_resets
                 WHERE reset_id = $1::uuid
                 FOR UPDATE",
                None,
                &[bootstrap.identity.bootstrap_id.as_str().into()],
            )
            .map_err(|_| "locking candidate bootstrap failed".to_string())?
            .len();
        if locked != 1 {
            return Err("candidate bootstrap is unavailable".to_string());
        }
    }
    let query = "SELECT EXISTS (
             SELECT 1
             FROM synchro.sync_stream_resets reset
             JOIN synchro.sync_runtime_state runtime
               ON runtime.singleton
              AND runtime.stream_generation = reset.source_stream_generation
              AND runtime.active_slot_name::text = reset.old_slot_name::text
             JOIN synchro.sync_wal_progress progress
               ON progress.singleton
              AND progress.stream_generation = reset.source_stream_generation
              AND progress.registry_generation = reset.source_registry_generation
              JOIN synchro.sync_registry_generations target
                ON target.generation = reset.target_registry_generation
               AND target.state = 'pending'
              AND target.validated
              AND target.stream_generation = reset.source_stream_generation
             WHERE reset.reset_id = $1::uuid
               AND reset.operation_kind = 'projection_bootstrap'
               AND reset.lifecycle = 'catching_up'
               AND reset.candidate_slot_name::text = $2
               AND reset.source_stream_generation = $3
               AND reset.source_registry_generation = $4
               AND reset.target_registry_generation = $5
               AND reset.consistent_point = $6::pg_lsn
               AND reset.activation_barrier = $7::pg_lsn
               AND COALESCE(
                       reset.candidate_acknowledged_end_lsn,
                       reset.consistent_point
                   ) = $8::pg_lsn
         ) AS valid";
    let valid = client
        .select(
            query,
            None,
            &[
                bootstrap.identity.bootstrap_id.as_str().into(),
                bootstrap.identity.slot_name.as_str().into(),
                bootstrap.source_stream_generation.as_str().into(),
                bootstrap.source_registry_generation.into(),
                bootstrap.identity.registry_generation.into(),
                format_lsn(bootstrap.consistent_point).as_str().into(),
                format_lsn(bootstrap.activation_barrier).as_str().into(),
                format_lsn(bootstrap.acknowledged_end_lsn).as_str().into(),
            ],
        )
        .map_err(|_| "validating candidate bootstrap binding failed".to_string())?
        .first()
        .get_by_name::<bool, &str>("valid")
        .map_err(|_| "validating candidate bootstrap binding failed".to_string())?
        .unwrap_or(false);
    if !valid {
        return Err("candidate bootstrap binding changed".to_string());
    }
    Ok(())
}

fn poll_candidate_and_process(
    decoder: &mut WalDecoder,
    bootstrap: &CandidateBootstrap,
    worker_role_oid: pg_sys::Oid,
) -> Result<bool, String> {
    if bootstrap.acknowledged_end_lsn == bootstrap.activation_barrier {
        finalize_candidate(bootstrap)?;
        return Ok(true);
    }
    let publication = publication_name();
    let batch = peek_and_decode(
        decoder,
        &bootstrap.identity.slot_name,
        &publication,
        worker_role_oid,
    )
    .map_err(|error| match error {
        PeekDecodeError::Read => "peeking candidate WAL failed".to_string(),
        PeekDecodeError::Decode { error, .. } => decode_failure_detail(&error),
        PeekDecodeError::Identity { .. } => {
            "candidate WAL transaction identity is invalid".to_string()
        }
    })?;
    if batch.message_count == 0 {
        return Ok(false);
    }
    let mut previous = None;
    let mut current = clone_candidate_bootstrap(bootstrap);
    let mut progressed = false;
    for transaction in batch.transactions {
        if previous.is_some_and(|commit_lsn| commit_lsn >= transaction.commit_lsn) {
            return Err("candidate WAL transaction order is invalid".to_string());
        }
        previous = Some(transaction.commit_lsn);
        if transaction.end_lsn > bootstrap.activation_barrier {
            return Err("candidate WAL crossed the activation barrier".to_string());
        }
        materialize_candidate(&current, &transaction)?;
        advance_candidate_slot(&current, &transaction, worker_role_oid)?;
        current.acknowledged_end_lsn = transaction.end_lsn;
        progressed = true;
        if transaction.end_lsn == bootstrap.activation_barrier {
            finalize_candidate(&current)?;
            return Ok(true);
        }
    }
    Ok(progressed)
}

fn clone_candidate_bootstrap(bootstrap: &CandidateBootstrap) -> CandidateBootstrap {
    CandidateBootstrap {
        identity: bootstrap.identity.clone(),
        source_stream_generation: bootstrap.source_stream_generation.clone(),
        source_registry_generation: bootstrap.source_registry_generation,
        consistent_point: bootstrap.consistent_point,
        activation_barrier: bootstrap.activation_barrier,
        acknowledged_end_lsn: bootstrap.acknowledged_end_lsn,
    }
}

fn materialize_candidate(
    bootstrap: &CandidateBootstrap,
    transaction: &WalTransaction,
) -> Result<(), String> {
    run_worker_transaction(|| {
        Spi::connect_mut(|client| {
            validate_candidate_binding(client, bootstrap, true)?;
            select_candidate_projection(client, bootstrap)?;
            let loaded = load_registry_generation_entries(
                client,
                bootstrap.identity.registry_generation,
                true,
                true,
            )
            .map_err(|_| "loading candidate registry failed".to_string())?;
            let registry = loaded.registrations;
            let dependencies = loaded.membership_dependencies;
            if !parse_registry_activations(transaction)
                .map_err(candidate_failure)?
                .is_empty()
            {
                return Err("candidate WAL contains an unexpected registry activation".to_string());
            }
            if transaction
                .truncates
                .iter()
                .any(|truncate| find_registration(&registry, &truncate.relation).is_some())
            {
                return Err("candidate WAL contains a registered truncate".to_string());
            }
            let fences = parse_fence_messages(transaction).map_err(candidate_failure)?;
            let applicable = correlate_events(
                client,
                transaction,
                &registry,
                &fences,
                FenceTarget::Candidate {
                    source_stream_generation: &bootstrap.source_stream_generation,
                    source_registry_generation: bootstrap.source_registry_generation,
                    target_registry_generation: bootstrap.identity.registry_generation,
                },
                0..u64::MAX,
            )
            .map_err(candidate_failure)?;
            // A candidate rejects every registry activation, so the message
            // boundary cannot select a generation there.
            let content_hash =
                transaction_content_hash(transaction, LEGACY_TRANSACTION_HASH_FORMAT);
            if existing_candidate_transaction(
                client,
                bootstrap,
                transaction,
                &content_hash,
                &applicable,
            )? {
                return Ok(());
            }
            validate_candidate_progress(client, bootstrap, transaction)?;
            client
                .update(
                    "INSERT INTO synchro.sync_projection_bootstrap_transactions (
                         bootstrap_id, commit_lsn, end_lsn, source_xid,
                         registry_generation, event_count, content_hash,
                         materialized_at, replay_count
                     ) VALUES (
                         $1::uuid, $2::pg_lsn, $3::pg_lsn, $4::xid,
                         $5, $6, $7, now(), 0
                     )",
                    None,
                    &[
                        bootstrap.identity.bootstrap_id.as_str().into(),
                        format_lsn(transaction.commit_lsn).as_str().into(),
                        format_lsn(transaction.end_lsn).as_str().into(),
                        transaction.xid.to_string().as_str().into(),
                        bootstrap.identity.registry_generation.into(),
                        i64::try_from(applicable.len())
                            .map_err(|_| "candidate event count overflowed".to_string())?
                            .into(),
                        content_hash.to_vec().into(),
                    ],
                )
                .map_err(|_| "recording candidate transaction failed".to_string())?;
            let target = ProjectionTarget::Candidate {
                bootstrap_id: &bootstrap.identity.bootstrap_id,
                registry_generation: bootstrap.identity.registry_generation,
            };
            let persisted =
                persist_events_and_projections(client, target, transaction, &registry, &applicable)
                    .map_err(candidate_failure)?;
            let impacts = collect_membership_impacts(
                client,
                target,
                transaction,
                &registry,
                vec![(dependencies.as_slice(), persisted)],
            )
            .map_err(candidate_failure)?;
            materialize_impacts(
                client,
                target,
                transaction,
                &registry,
                impacts,
                &mut HashMap::new(),
            )
            .map_err(candidate_failure)?;
            let updated = client
                .update(
                    "UPDATE synchro.sync_stream_resets
                     SET candidate_materialized_commit_lsn = $2::pg_lsn,
                         candidate_materialized_end_lsn = $3::pg_lsn,
                         candidate_verified = false,
                         updated_at = now()
                     WHERE reset_id = $1::uuid
                       AND operation_kind = 'projection_bootstrap'
                       AND lifecycle = 'catching_up'
                       AND target_registry_generation = $4
                       AND activation_barrier >= $3::pg_lsn",
                    None,
                    &[
                        bootstrap.identity.bootstrap_id.as_str().into(),
                        format_lsn(transaction.commit_lsn).as_str().into(),
                        format_lsn(transaction.end_lsn).as_str().into(),
                        bootstrap.identity.registry_generation.into(),
                    ],
                )
                .map_err(|_| "updating candidate materialization failed".to_string())?
                .len();
            if updated != 1 {
                return Err("candidate bootstrap changed during materialization".to_string());
            }
            Ok(())
        })
    })
}

fn candidate_failure(failure: PoisonFailure) -> String {
    match failure.class {
        "decode_failed" => "candidate WAL decoding failed",
        "fence_correlation_failed" => "candidate fence correlation failed",
        "projection_write_failed" => "candidate projection write failed",
        "scope_evaluation_failed" => "candidate scope evaluation failed",
        "registered_relation_drift" => "candidate registered relation drifted",
        _ => "candidate transaction validation failed",
    }
    .to_string()
}

fn validate_candidate_progress(
    client: &SpiClient<'_>,
    bootstrap: &CandidateBootstrap,
    transaction: &WalTransaction,
) -> Result<(), String> {
    let row = client
        .select(
            "SELECT COALESCE(
                        candidate_materialized_end_lsn,
                        consistent_point
                    )::text AS materialized_end_lsn,
                    activation_barrier::text AS activation_barrier
             FROM synchro.sync_stream_resets
             WHERE reset_id = $1::uuid
               AND operation_kind = 'projection_bootstrap'
               AND lifecycle = 'catching_up'
               AND target_registry_generation = $2",
            None,
            &[
                bootstrap.identity.bootstrap_id.as_str().into(),
                bootstrap.identity.registry_generation.into(),
            ],
        )
        .map_err(|_| "loading candidate progress failed".to_string())?
        .first();
    let prior_end = required_lsn(&row, "materialized_end_lsn")?;
    let barrier = required_lsn(&row, "activation_barrier")?;
    if prior_end != bootstrap.acknowledged_end_lsn
        || transaction.end_lsn <= prior_end
        || transaction.commit_lsn < prior_end
        || transaction.end_lsn > barrier
    {
        return Err("candidate transaction order is invalid".to_string());
    }
    Ok(())
}

fn existing_candidate_transaction(
    client: &mut SpiClient<'_>,
    bootstrap: &CandidateBootstrap,
    transaction: &WalTransaction,
    content_hash: &[u8; 32],
    events: &[ApplicableEvent<'_>],
) -> Result<bool, String> {
    let rows = client
        .select(
            "SELECT end_lsn::text AS end_lsn, source_xid::text AS source_xid,
                    registry_generation, event_count, content_hash
             FROM synchro.sync_projection_bootstrap_transactions
             WHERE bootstrap_id = $1::uuid AND commit_lsn = $2::pg_lsn",
            None,
            &[
                bootstrap.identity.bootstrap_id.as_str().into(),
                format_lsn(transaction.commit_lsn).as_str().into(),
            ],
        )
        .map_err(|_| "loading candidate transaction failed".to_string())?;
    let Some(row) = rows.into_iter().next() else {
        return Ok(false);
    };
    let end_lsn = required_lsn(&row, "end_lsn")?;
    let source_xid = row
        .get_by_name::<String, &str>("source_xid")
        .map_err(|_| "reading candidate transaction failed".to_string())?
        .and_then(|value| value.parse::<u32>().ok());
    let registry_generation = row
        .get_by_name::<i64, &str>("registry_generation")
        .map_err(|_| "reading candidate transaction failed".to_string())?;
    let event_count = row
        .get_by_name::<i64, &str>("event_count")
        .map_err(|_| "reading candidate transaction failed".to_string())?;
    let recorded_hash = row
        .get_by_name::<Vec<u8>, &str>("content_hash")
        .map_err(|_| "reading candidate transaction failed".to_string())?;
    if end_lsn != transaction.end_lsn
        || source_xid != Some(transaction.xid)
        || registry_generation != Some(bootstrap.identity.registry_generation)
        || event_count != i64::try_from(events.len()).ok()
        || recorded_hash.as_deref() != Some(content_hash.as_slice())
    {
        return Err("candidate transaction replay identity differs".to_string());
    }
    verify_candidate_events(client, bootstrap, transaction, events)?;
    let progress_end = client
        .select(
            "SELECT candidate_materialized_end_lsn::text AS end_lsn
             FROM synchro.sync_stream_resets
             WHERE reset_id = $1::uuid
               AND operation_kind = 'projection_bootstrap'
               AND lifecycle = 'catching_up'",
            None,
            &[bootstrap.identity.bootstrap_id.as_str().into()],
        )
        .map_err(|_| "loading candidate replay progress failed".to_string())?
        .first();
    if required_lsn(&progress_end, "end_lsn")? != transaction.end_lsn {
        return Err("candidate replay progress differs".to_string());
    }
    let updated = client
        .update(
            "UPDATE synchro.sync_projection_bootstrap_transactions
             SET replay_count = replay_count + 1
             WHERE bootstrap_id = $1::uuid AND commit_lsn = $2::pg_lsn",
            None,
            &[
                bootstrap.identity.bootstrap_id.as_str().into(),
                format_lsn(transaction.commit_lsn).as_str().into(),
            ],
        )
        .map_err(|_| "updating candidate replay count failed".to_string())?
        .len();
    if updated != 1 {
        return Err("candidate replay transaction changed".to_string());
    }
    Ok(true)
}

fn verify_candidate_events(
    client: &SpiClient<'_>,
    bootstrap: &CandidateBootstrap,
    transaction: &WalTransaction,
    events: &[ApplicableEvent<'_>],
) -> Result<(), String> {
    let rows = client
        .select(
            "SELECT event_ordinal, relation_id::text AS relation_id,
                    registration_kind, physical_schema::text AS physical_schema,
                    physical_relation::text AS physical_relation,
                    physical_relation_oid::bigint AS physical_relation_oid,
                    operation, fence_id::text AS fence_id
             FROM synchro.sync_projection_bootstrap_events
             WHERE bootstrap_id = $1::uuid AND commit_lsn = $2::pg_lsn
             ORDER BY event_ordinal",
            None,
            &[
                bootstrap.identity.bootstrap_id.as_str().into(),
                format_lsn(transaction.commit_lsn).as_str().into(),
            ],
        )
        .map_err(|_| "loading candidate replay events failed".to_string())?;
    if rows.len() != events.len() {
        return Err("candidate replay event count differs".to_string());
    }
    for (row, event) in rows.into_iter().zip(events) {
        let ordinal = row
            .get_by_name::<i64, &str>("event_ordinal")
            .map_err(|_| "reading candidate replay event failed".to_string())?
            .and_then(|value| u64::try_from(value).ok());
        let relation_oid = row
            .get_by_name::<i64, &str>("physical_relation_oid")
            .map_err(|_| "reading candidate replay event failed".to_string())?
            .and_then(|value| u32::try_from(value).ok());
        if ordinal != Some(event.event.event_ordinal)
            || optional_text(&row, "relation_id")?.as_deref()
                != Some(event.registration.relation_id.as_str())
            || optional_text(&row, "registration_kind")?.as_deref()
                != Some(event.registration.registration_kind.as_str())
            || optional_text(&row, "physical_schema")?.as_deref()
                != Some(event.event.relation.namespace.as_str())
            || optional_text(&row, "physical_relation")?.as_deref()
                != Some(event.event.relation.name.as_str())
            || relation_oid != Some(event.event.relation.oid)
            || optional_text(&row, "operation")?.as_deref() != Some(event.operation_name)
            || optional_text(&row, "fence_id")?.as_deref() != Some(event.fence_id.as_str())
        {
            return Err("candidate replay event identity differs".to_string());
        }
    }
    Ok(())
}

fn optional_text(row: &impl CandidateRow, name: &str) -> Result<Option<String>, String> {
    row.candidate_text(name)
        .map_err(|_| "reading candidate replay event failed".to_string())
}

fn advance_candidate_slot(
    bootstrap: &CandidateBootstrap,
    transaction: &WalTransaction,
    worker_role_oid: pg_sys::Oid,
) -> Result<(), String> {
    let requested = format_lsn(transaction.end_lsn);
    let previous = format_lsn(bootstrap.acknowledged_end_lsn);
    let intent_id = record_slot_operation_intent(
        worker_role_oid,
        &bootstrap.identity.slot_name,
        "advance_candidate",
        &bootstrap.source_stream_generation,
        Some(previous.as_str()),
        Some(requested.as_str()),
    )?;
    run_replication_transaction(worker_role_oid, || {
        Spi::connect_mut(|client| {
            let actual = client
                .select(
                    "SELECT end_lsn::text AS end_lsn
                     FROM pg_catalog.pg_replication_slot_advance($1, $2::pg_lsn)",
                    None,
                    &[
                        bootstrap.identity.slot_name.as_str().into(),
                        requested.as_str().into(),
                    ],
                )
                .map_err(|_| "advancing candidate slot failed".to_string())?
                .first()
                .get_by_name::<String, &str>("end_lsn")
                .map_err(|_| "reading candidate slot advancement failed".to_string())?
                .and_then(|value| parse_lsn(&value))
                .ok_or_else(|| "candidate slot advancement is invalid".to_string())?;
            if actual != transaction.end_lsn {
                return Err("candidate slot advanced to an unexpected boundary".to_string());
            }
            activate_worker_role_in_transaction(client, worker_role_oid)?;
            let updated = client
                .update(
                    "UPDATE synchro.sync_stream_resets
                     SET candidate_acknowledged_end_lsn = $2::pg_lsn,
                         updated_at = now()
                     WHERE reset_id = $1::uuid
                       AND operation_kind = 'projection_bootstrap'
                       AND lifecycle = 'catching_up'
                       AND candidate_slot_name::text = $3
                       AND target_registry_generation = $4
                       AND candidate_materialized_commit_lsn = $5::pg_lsn
                       AND candidate_materialized_end_lsn = $2::pg_lsn
                       AND COALESCE(
                               candidate_acknowledged_end_lsn,
                               consistent_point
                           ) = $6::pg_lsn",
                    None,
                    &[
                        bootstrap.identity.bootstrap_id.as_str().into(),
                        requested.as_str().into(),
                        bootstrap.identity.slot_name.as_str().into(),
                        bootstrap.identity.registry_generation.into(),
                        format_lsn(transaction.commit_lsn).as_str().into(),
                        previous.as_str().into(),
                    ],
                )
                .map_err(|_| "acknowledging candidate slot failed".to_string())?
                .len();
            if updated != 1 {
                return Err("candidate slot acknowledgement changed".to_string());
            }
            finish_slot_operation_intent(client, &intent_id, "completed")?;
            Ok(())
        })
    })
}

fn select_candidate_projection(
    client: &mut SpiClient<'_>,
    bootstrap: &CandidateBootstrap,
) -> Result<(), String> {
    client
        .update(
            "SELECT set_config('synchro.stream_reset_staging_id', $1, true)",
            None,
            &[bootstrap.identity.bootstrap_id.as_str().into()],
        )
        .map_err(|_| "selecting candidate projection failed".to_string())?;
    client
        .update(
            "SELECT set_config(
                 'synchro.stream_reset_staging_registry_generation', $1, true
             )",
            None,
            &[bootstrap
                .identity
                .registry_generation
                .to_string()
                .as_str()
                .into()],
        )
        .map_err(|_| "selecting candidate registry failed".to_string())?;
    Ok(())
}

struct CandidateMembershipRecord {
    record_id: String,
    checksum: Vec<u8>,
    row_version: String,
}

fn recompute_candidate_membership(
    client: &mut SpiClient<'_>,
    target: ProjectionTarget<'_>,
    registry: &[TableRegistration],
) -> Result<(), String> {
    let bootstrap_id = target
        .bootstrap_id()
        .ok_or_else(|| "candidate projection target is required".to_string())?;
    let registry_generation = target
        .registry_generation()
        .ok_or_else(|| "candidate registry target is required".to_string())?;
    client
        .update(
            "DELETE FROM synchro.sync_stream_reset_membership_edges
             WHERE reset_id = $1::uuid",
            None,
            &[bootstrap_id.into()],
        )
        .map_err(|_| "clearing candidate membership failed".to_string())?;
    for registration in registry
        .iter()
        .filter(|registration| registration.is_synced())
    {
        if registration.registry_generation != registry_generation {
            return Err("candidate registry generation changed".to_string());
        }
        let mut after = None;
        loop {
            let records = load_candidate_membership_batch(
                client,
                bootstrap_id,
                registry_generation,
                registration,
                after.as_deref(),
            )?;
            if records.is_empty() {
                break;
            }
            after = records.last().map(|record| record.record_id.clone());
            write_candidate_membership_records(client, bootstrap_id, registration, &records)?;
        }
    }
    Ok(())
}

/// Reconcile only the candidate rows that one transaction changed.
pub(crate) fn reconcile_candidate_membership_records(
    client: &mut SpiClient<'_>,
    bootstrap_id: &str,
    registry_generation: i64,
    registry: &[TableRegistration],
    records: &[(String, String)],
) -> Result<(), String> {
    if records.is_empty() {
        return Ok(());
    }
    let mut registrations = HashMap::new();
    for registration in registry
        .iter()
        .filter(|registration| registration.is_synced())
    {
        if registration.registry_generation != registry_generation {
            return Err("candidate registry generation changed".to_string());
        }
        registrations.insert(registration.relation_id.as_str(), registration);
    }
    let mut seen = HashSet::with_capacity(records.len());
    let mut records_by_relation = HashMap::<&str, Vec<String>>::new();
    let mut edge_input = Vec::with_capacity(records.len());
    for (relation_id, record_id) in records {
        let registration = registrations
            .get(relation_id.as_str())
            .ok_or_else(|| "candidate impact relation is unavailable".to_string())?;
        if !seen.insert((relation_id.as_str(), record_id.as_str())) {
            continue;
        }
        records_by_relation
            .entry(registration.relation_id.as_str())
            .or_default()
            .push(record_id.clone());
        edge_input.push(serde_json::json!({
            "relation_id": relation_id,
            "record_id": record_id,
        }));
    }
    for impact_batch in edge_input.chunks(JSONB_BATCH_SIZE) {
        client
            .update(
                "WITH impact AS (
                     SELECT relation_id, record_id
                     FROM jsonb_to_recordset($2::jsonb) AS input(
                         relation_id text, record_id text
                     )
                 )
                 DELETE FROM synchro.sync_stream_reset_membership_edges edge
                 USING impact
                 WHERE edge.reset_id = $1::uuid
                   AND edge.relation_id = impact.relation_id::uuid
                   AND edge.record_id = impact.record_id",
                None,
                &[
                    bootstrap_id.into(),
                    pgrx::JsonB(serde_json::Value::Array(impact_batch.to_vec())).into(),
                ],
            )
            .map_err(|_| "clearing affected candidate membership failed".to_string())?;
    }
    for (relation_id, record_ids) in records_by_relation {
        let registration = registrations
            .get(relation_id)
            .ok_or_else(|| "candidate impact registration is unavailable".to_string())?;
        for record_id_batch in record_ids.chunks(JSONB_BATCH_SIZE) {
            let records = load_candidate_membership_records(
                client,
                bootstrap_id,
                registry_generation,
                registration,
                record_id_batch,
            )?;
            write_candidate_membership_records(client, bootstrap_id, registration, &records)?;
        }
    }
    Ok(())
}

fn load_candidate_membership_batch(
    client: &SpiClient<'_>,
    bootstrap_id: &str,
    registry_generation: i64,
    registration: &TableRegistration,
    after: Option<&str>,
) -> Result<Vec<CandidateMembershipRecord>, String> {
    let (query, values) = match after {
        Some(after) => (
            "SELECT record_id, checksum, row_version::text AS row_version
             FROM synchro.sync_stream_reset_captured_rows
             WHERE reset_id = $1::uuid
               AND relation_id = $2::uuid
               AND registry_generation = $3
               AND NOT deleted
               AND record_id > $4
             ORDER BY record_id
             LIMIT $5",
            vec![
                bootstrap_id.into(),
                registration.relation_id.as_str().into(),
                registry_generation.into(),
                after.into(),
                i64::try_from(JSONB_BATCH_SIZE)
                    .map_err(|_| "candidate membership batch size is invalid".to_string())?
                    .into(),
            ],
        ),
        None => (
            "SELECT record_id, checksum, row_version::text AS row_version
             FROM synchro.sync_stream_reset_captured_rows
             WHERE reset_id = $1::uuid
               AND relation_id = $2::uuid
               AND registry_generation = $3
               AND NOT deleted
             ORDER BY record_id
             LIMIT $4",
            vec![
                bootstrap_id.into(),
                registration.relation_id.as_str().into(),
                registry_generation.into(),
                i64::try_from(JSONB_BATCH_SIZE)
                    .map_err(|_| "candidate membership batch size is invalid".to_string())?
                    .into(),
            ],
        ),
    };
    let rows = client
        .select(query, None, &values)
        .map_err(|_| "loading candidate membership rows failed".to_string())?;
    candidate_membership_records(rows)
}

fn load_candidate_membership_records(
    client: &SpiClient<'_>,
    bootstrap_id: &str,
    registry_generation: i64,
    registration: &TableRegistration,
    record_ids: &[String],
) -> Result<Vec<CandidateMembershipRecord>, String> {
    if record_ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = client
        .select(
            "SELECT record_id, checksum, row_version::text AS row_version
             FROM synchro.sync_stream_reset_captured_rows
             WHERE reset_id = $1::uuid
               AND relation_id = $2::uuid
               AND registry_generation = $3
               AND NOT deleted
               AND record_id = ANY($4)
             ORDER BY record_id",
            None,
            &[
                bootstrap_id.into(),
                registration.relation_id.as_str().into(),
                registry_generation.into(),
                record_ids.to_vec().into(),
            ],
        )
        .map_err(|_| "loading affected candidate membership rows failed".to_string())?;
    candidate_membership_records(rows)
}

fn candidate_membership_records(
    rows: SpiTupleTable<'_>,
) -> Result<Vec<CandidateMembershipRecord>, String> {
    let mut records = Vec::with_capacity(rows.len());
    for row in rows {
        let record_id = required_record_id(&row)?;
        let row_version = optional_text(&row, "row_version")?
            .filter(|value| !value.is_empty())
            .ok_or_else(|| "candidate membership row version is missing".to_string())?;
        let checksum = row
            .get_by_name::<Vec<u8>, &str>("checksum")
            .map_err(|_| "reading candidate membership row failed".to_string())?
            .and_then(|value| <[u8; 32]>::try_from(value.clone()).ok().map(|_| value))
            .ok_or_else(|| "candidate membership row digest is invalid".to_string())?;
        records.push(CandidateMembershipRecord {
            record_id,
            checksum,
            row_version,
        });
    }
    Ok(records)
}

fn write_candidate_membership_records(
    client: &mut SpiClient<'_>,
    bootstrap_id: &str,
    registration: &TableRegistration,
    records: &[CandidateMembershipRecord],
) -> Result<(), String> {
    if records.is_empty() {
        return Ok(());
    }
    let record_ids = records
        .iter()
        .map(|record| record.record_id.clone())
        .collect::<Vec<_>>();
    let memberships =
        crate::materialize::resolve_membership_batch(client, registration, &record_ids)
            .map_err(|_| "resolving candidate membership failed".to_string())?;
    let mut edges = Vec::new();
    for record in records {
        let scopes = memberships
            .get(&record.record_id)
            .ok_or_else(|| "candidate membership result is missing a record".to_string())?;
        for scope_id in scopes {
            edges.push(serde_json::json!({
                "record_id": record.record_id,
                "scope_id": scope_id,
                "checksum_hex": lower_hex(&record.checksum),
                "row_version": record.row_version,
            }));
        }
    }
    if edges.is_empty() {
        return Ok(());
    }
    for edge_batch in edges.chunks(JSONB_BATCH_SIZE) {
        let expected = edge_batch.len();
        let inserted = client
            .update(
                "INSERT INTO synchro.sync_stream_reset_membership_edges (
                     reset_id, relation_id, table_name, record_id, scope_id,
                     checksum, row_version, staged_at
                 )
                 SELECT $2::uuid, $3::uuid, $4, input.record_id, input.scope_id,
                        decode(input.checksum_hex, 'hex'), input.row_version::uuid, now()
                 FROM jsonb_to_recordset($1::jsonb) AS input(
                     record_id text, scope_id text, checksum_hex text, row_version text
                 )
                 RETURNING record_id",
                None,
                &[
                    pgrx::JsonB(serde_json::Value::Array(edge_batch.to_vec())).into(),
                    bootstrap_id.into(),
                    registration.relation_id.as_str().into(),
                    registration.table_name.as_str().into(),
                ],
            )
            .map_err(|_| "recording candidate membership failed".to_string())?
            .len();
        if inserted != expected {
            return Err("candidate membership insert count differs".to_string());
        }
    }
    Ok(())
}

fn lower_hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn finalize_candidate(bootstrap: &CandidateBootstrap) -> Result<(), String> {
    run_worker_transaction(|| {
        Spi::connect_mut(|client| {
            validate_candidate_binding(client, bootstrap, true)?;
            select_candidate_projection(client, bootstrap)?;
            let boundary_valid = client
                .select(
                    "SELECT candidate_materialized_end_lsn = activation_barrier
                            AND COALESCE(
                                    candidate_acknowledged_end_lsn,
                                    consistent_point
                                ) = activation_barrier
                            AND activation_barrier = $2::pg_lsn AS valid
                     FROM synchro.sync_stream_resets
                     WHERE reset_id = $1::uuid
                       AND operation_kind = 'projection_bootstrap'
                       AND lifecycle = 'catching_up'",
                    None,
                    &[
                        bootstrap.identity.bootstrap_id.as_str().into(),
                        format_lsn(bootstrap.activation_barrier).as_str().into(),
                    ],
                )
                .map_err(|_| "checking candidate barrier failed".to_string())?
                .first()
                .get_by_name::<bool, &str>("valid")
                .map_err(|_| "checking candidate barrier failed".to_string())?
                .unwrap_or(false);
            if !boundary_valid {
                return Err("candidate has not reached the activation barrier".to_string());
            }
            let registry = load_registry_generation_from_client(
                client,
                bootstrap.identity.registry_generation,
            )
            .map_err(|_| "loading candidate verification registry failed".to_string())?;
            let target = ProjectionTarget::Candidate {
                bootstrap_id: &bootstrap.identity.bootstrap_id,
                registry_generation: bootstrap.identity.registry_generation,
            };
            recompute_candidate_membership(client, target, &registry)?;
            verify_candidate_stage_integrity(client, bootstrap)?;
            replace_candidate_scope_digests(client, bootstrap, &registry)?;
            verify_candidate_scope_digests(client, bootstrap, &registry)?;
            update_candidate_staged_counts(client, bootstrap)?;
            let updated = client
                .update(
                    "UPDATE synchro.sync_stream_resets
                     SET candidate_acknowledged_end_lsn = activation_barrier,
                         candidate_verified = true, updated_at = now()
                     WHERE reset_id = $1::uuid
                       AND operation_kind = 'projection_bootstrap'
                       AND lifecycle = 'catching_up'
                       AND target_registry_generation = $2
                       AND candidate_materialized_end_lsn = activation_barrier
                       AND COALESCE(
                               candidate_acknowledged_end_lsn,
                               consistent_point
                           ) = activation_barrier
                       AND activation_barrier = $3::pg_lsn",
                    None,
                    &[
                        bootstrap.identity.bootstrap_id.as_str().into(),
                        bootstrap.identity.registry_generation.into(),
                        format_lsn(bootstrap.activation_barrier).as_str().into(),
                    ],
                )
                .map_err(|_| "verifying candidate bootstrap failed".to_string())?
                .len();
            if updated != 1 {
                return Err("candidate verification state changed".to_string());
            }
            Ok(())
        })
    })
}

fn verify_candidate_stage_integrity(
    client: &SpiClient<'_>,
    bootstrap: &CandidateBootstrap,
) -> Result<(), String> {
    let valid = client
        .select(
            "SELECT
                 NOT EXISTS (
                     SELECT 1
                     FROM synchro.sync_stream_reset_row_versions version
                     LEFT JOIN synchro.sync_stream_reset_captured_rows captured
                       ON captured.reset_id = version.reset_id
                      AND captured.relation_id = version.relation_id
                      AND captured.record_id = version.record_id
                      AND captured.row_version = version.row_version
                     WHERE version.reset_id = $1::uuid
                       AND NOT version.deleted
                       AND captured.record_id IS NULL
                 )
                 AND NOT EXISTS (
                     SELECT 1
                     FROM synchro.sync_stream_reset_captured_rows captured
                     LEFT JOIN synchro.sync_stream_reset_row_versions version
                       ON version.reset_id = captured.reset_id
                      AND version.relation_id = captured.relation_id
                      AND version.record_id = captured.record_id
                      AND version.row_version = captured.row_version
                     WHERE captured.reset_id = $1::uuid
                       AND (version.record_id IS NULL
                            OR captured.registry_generation <> $2)
                 )
                 AND NOT EXISTS (
                     SELECT 1
                     FROM synchro.sync_stream_reset_membership_edges edge
                     LEFT JOIN synchro.sync_stream_reset_captured_rows captured
                       ON captured.reset_id = edge.reset_id
                      AND captured.relation_id = edge.relation_id
                      AND captured.record_id = edge.record_id
                     WHERE edge.reset_id = $1::uuid
                       AND (captured.record_id IS NULL
                            OR captured.deleted
                            OR captured.row_version <> edge.row_version
                            OR captured.checksum <> edge.checksum)
                 ) AS valid",
            None,
            &[
                bootstrap.identity.bootstrap_id.as_str().into(),
                bootstrap.identity.registry_generation.into(),
            ],
        )
        .map_err(|_| "verifying candidate projection integrity failed".to_string())?
        .first()
        .get_by_name::<bool, &str>("valid")
        .map_err(|_| "verifying candidate projection integrity failed".to_string())?
        .unwrap_or(false);
    if !valid {
        return Err("candidate projection integrity is invalid".to_string());
    }
    Ok(())
}

fn replace_candidate_scope_digests(
    client: &mut SpiClient<'_>,
    bootstrap: &CandidateBootstrap,
    registry: &[TableRegistration],
) -> Result<(), String> {
    let expected = compute_candidate_scope_digests(client, bootstrap, registry)?;
    client
        .update(
            "DELETE FROM synchro.sync_stream_reset_scope_digests
             WHERE reset_id = $1::uuid",
            None,
            &[bootstrap.identity.bootstrap_id.as_str().into()],
        )
        .map_err(|_| "clearing candidate scope digests failed".to_string())?;
    for (scope_id, digest, row_count, schema_hash) in expected {
        client
            .update(
                "INSERT INTO synchro.sync_stream_reset_scope_digests (
                     reset_id, scope_id, schema_hash, digest, row_count, staged_at
                 ) VALUES ($1::uuid, $2, $3, $4, $5, now())",
                None,
                &[
                    bootstrap.identity.bootstrap_id.as_str().into(),
                    scope_id.as_str().into(),
                    schema_hash.as_str().into(),
                    digest.as_bytes().to_vec().into(),
                    row_count.into(),
                ],
            )
            .map_err(|_| "recording candidate scope digest failed".to_string())?;
    }
    Ok(())
}

fn verify_candidate_scope_digests(
    client: &SpiClient<'_>,
    bootstrap: &CandidateBootstrap,
    registry: &[TableRegistration],
) -> Result<(), String> {
    let expected = compute_candidate_scope_digests(client, bootstrap, registry)?;
    let rows = client
        .select(
            "SELECT scope_id, schema_hash, digest, row_count
             FROM synchro.sync_stream_reset_scope_digests
             WHERE reset_id = $1::uuid
             ORDER BY scope_id",
            None,
            &[bootstrap.identity.bootstrap_id.as_str().into()],
        )
        .map_err(|_| "loading candidate scope digests failed".to_string())?;
    if rows.len() != expected.len() {
        return Err("candidate scope digest set is incomplete".to_string());
    }
    for (row, (scope_id, digest, row_count, schema_hash)) in rows.into_iter().zip(expected) {
        let actual_digest = row
            .get_by_name::<Vec<u8>, &str>("digest")
            .map_err(|_| "reading candidate scope digest failed".to_string())?
            .and_then(|value| <[u8; 32]>::try_from(value).ok())
            .map(Sha256Digest::from_bytes);
        let actual_count = row
            .get_by_name::<i64, &str>("row_count")
            .map_err(|_| "reading candidate scope digest failed".to_string())?;
        if optional_text(&row, "scope_id")?.as_deref() != Some(scope_id.as_str())
            || optional_text(&row, "schema_hash")?.as_deref() != Some(schema_hash.as_str())
            || actual_digest != Some(digest)
            || actual_count != Some(row_count)
        {
            return Err("candidate scope digest differs from candidate edges".to_string());
        }
    }
    Ok(())
}

fn compute_candidate_scope_digests(
    client: &SpiClient<'_>,
    bootstrap: &CandidateBootstrap,
    registry: &[TableRegistration],
) -> Result<Vec<(String, Sha256Digest, i64, String)>, String> {
    crate::scope_digest::compute_reset_scope_digests(
        client,
        &bootstrap.identity.bootstrap_id,
        bootstrap.identity.registry_generation,
        registry,
    )
}

fn update_candidate_staged_counts(
    client: &mut SpiClient<'_>,
    bootstrap: &CandidateBootstrap,
) -> Result<(), String> {
    let updated = client
        .update(
            "UPDATE synchro.sync_stream_resets reset
             SET staged_row_count = counts.rows,
                 staged_version_count = counts.versions,
                 staged_edge_count = counts.edges,
                 staged_scope_count = counts.scopes,
                 updated_at = now()
             FROM (
                 SELECT
                     ((SELECT count(*)
                       FROM synchro.sync_stream_reset_captured_rows
                       WHERE reset_id = $1::uuid)
                      +
                      (SELECT count(*)
                       FROM synchro.sync_stream_reset_capture_dependency_rows
                       WHERE reset_id = $1::uuid)) AS rows,
                     (SELECT count(*)
                      FROM synchro.sync_stream_reset_row_versions
                      WHERE reset_id = $1::uuid) AS versions,
                     (SELECT count(*)
                      FROM synchro.sync_stream_reset_membership_edges
                      WHERE reset_id = $1::uuid) AS edges,
                     (SELECT count(*)
                      FROM synchro.sync_stream_reset_scope_digests
                      WHERE reset_id = $1::uuid) AS scopes
             ) counts
             WHERE reset.reset_id = $1::uuid
               AND reset.operation_kind = 'projection_bootstrap'
               AND reset.lifecycle = 'catching_up'",
            None,
            &[bootstrap.identity.bootstrap_id.as_str().into()],
        )
        .map_err(|_| "updating candidate staging counts failed".to_string())?
        .len();
    if updated != 1 {
        return Err("candidate staging counts changed".to_string());
    }
    Ok(())
}

fn preload_relations(
    client: &SpiClient<'_>,
    registry: &[TableRegistration],
) -> Result<Vec<(RelationKey, Vec<ColumnInfo>)>, String> {
    let mut relations = Vec::with_capacity(registry.len());
    for registration in registry {
        let relation_columns_sql = format!(
            "SELECT a.attname::text AS name,
                    (a.attnum = ANY((i.indkey::int2[])[0:i.indnkeyatts - 1])) AS is_key
             FROM pg_catalog.pg_attribute a
             JOIN pg_catalog.pg_index i
               ON i.indrelid = a.attrelid AND i.indisprimary
             JOIN synchro.sync_runtime_state runtime ON runtime.singleton
             JOIN pg_catalog.pg_publication publication
               ON publication.pubname = runtime.active_publication_name
             WHERE a.attrelid = $1::oid
               AND a.attnum > 0
               AND NOT a.attisdropped
               AND (
                   a.attgenerated = ''
                   OR (a.attgenerated = 's' AND {} = 's')
               )
             ORDER BY a.attnum",
            crate::PUBLICATION_PUBGENCOLS_EXPR
        );
        let rows = client
            .select(
                &relation_columns_sql,
                None,
                &[i64::from(registration.physical_relation_oid).into()],
            )
            .map_err(|_| "loading relation metadata failed".to_string())?;
        let mut columns = Vec::new();
        for row in rows {
            let name = row
                .get_by_name::<String, &str>("name")
                .map_err(|_| "loading relation metadata failed".to_string())?
                .ok_or_else(|| "relation metadata is incomplete".to_string())?;
            let is_key = row
                .get_by_name::<bool, &str>("is_key")
                .map_err(|_| "loading relation metadata failed".to_string())?
                .unwrap_or(false);
            columns.push(ColumnInfo { name, is_key });
        }
        if columns.is_empty() {
            return Err("relation metadata is incomplete".to_string());
        }
        relations.push((
            RelationKey::new(
                &registration.physical_schema,
                &registration.physical_relation,
                registration.physical_relation_oid,
            ),
            columns,
        ));
    }
    Ok(relations)
}

fn poll_and_process(
    decoder: &mut WalDecoder,
    slot: &str,
    worker_role_oid: pg_sys::Oid,
) -> Result<bool, PollFailure> {
    let started = std::time::Instant::now();
    validate_slot_boundary(slot, worker_role_oid)?;
    wal_debug!(
        "synchro WAL boundary elapsed_us={}",
        started.elapsed().as_micros()
    );
    let publication = publication_name();
    let batch =
        peek_and_decode(decoder, slot, &publication, worker_role_oid).map_err(
            |error| match error {
                PeekDecodeError::Read => PollFailure::Transient("peek"),
                PeekDecodeError::Decode {
                    error: DecodeError::SpillIo(_),
                    ..
                } => PollFailure::Transient("spill_io"),
                PeekDecodeError::Decode {
                    lsn,
                    pending_final_lsn,
                    pending_commit_timestamp,
                    error,
                } => PollFailure::Poison(PoisonFailure {
                    class: "decode_failed",
                    detail: decode_failure_detail(&error),
                    commit_lsn: pending_final_lsn.unwrap_or(lsn),
                    relation_id: None,
                    commit_timestamp: pending_commit_timestamp,
                }),
                PeekDecodeError::Identity { transaction } => PollFailure::Poison(PoisonFailure {
                    class: "validation_failed",
                    detail: "WAL transaction identifier did not match the decoded transaction"
                        .to_string(),
                    commit_lsn: transaction.commit_lsn,
                    relation_id: infer_transaction_relation_id(&transaction),
                    commit_timestamp: Some(transaction.commit_timestamp),
                }),
            },
        )?;
    if batch.transactions.is_empty() {
        record_oldest_unmaterialized_commit(decoder.pending_commit_timestamp(), worker_role_oid)
            .map_err(|_| PollFailure::Transient("lag_record"))?;
        if decoder.pending_commit_timestamp().is_none() {
            if let Some((target, row_limited)) =
                idle_acknowledgement_target(batch.message_count, batch.upto_lsn, batch.last_row_lsn)
            {
                acknowledge_idle_progress(slot, target, row_limited, worker_role_oid)?;
            }
        }
        return Ok(!batch.exhausted);
    }

    let backlog = !batch.exhausted;
    let transactions = batch.transactions;

    record_oldest_unmaterialized_commit(
        transactions
            .first()
            .map(|transaction| transaction.commit_timestamp)
            .or_else(|| decoder.pending_commit_timestamp()),
        worker_role_oid,
    )
    .map_err(|_| PollFailure::Transient("lag_record"))?;

    let acknowledged_boundary = batch::process(
        &transactions,
        &batch.transaction_bytes,
        batch::attempt,
        materialize_one,
        |next, materialized| {
            if !materialized.wakeup_payloads.is_empty() {
                let started = std::time::Instant::now();
                let _ = emit_wakeup_detached(&materialized.wakeup_payloads, worker_role_oid);
                wal_debug!(
                    "synchro WAL notification elapsed_us={}",
                    started.elapsed().as_micros()
                );
            }
            record_oldest_unmaterialized_commit(
                transactions
                    .get(next)
                    .map(|tx| tx.commit_timestamp)
                    .or_else(|| decoder.pending_commit_timestamp()),
                worker_role_oid,
            )
            .map_err(|_| PollFailure::Transient("lag_record"))
        },
    )?;
    if let Some((commit_lsn, end_lsn)) = acknowledged_boundary {
        let started = std::time::Instant::now();
        advance_slot(slot, commit_lsn, end_lsn, worker_role_oid)
            .map_err(|_| PollFailure::Transient("slot_advance"))?;
        wal_debug!(
            "synchro WAL advance elapsed_us={}",
            started.elapsed().as_micros()
        );
    }

    Ok(backlog)
}

fn validate_slot_boundary(slot: &str, worker_role_oid: pg_sys::Oid) -> Result<(), PollFailure> {
    run_replication_transaction(worker_role_oid, || {
        Spi::connect_mut(|client| {
            let actual = client
                .select(
                    "SELECT confirmed_flush_lsn::text AS actual_lsn
                     FROM pg_catalog.pg_replication_slots WHERE slot_name = $1",
                    None,
                    &[slot.into()],
                )
                .map_err(|_| PollFailure::Transient("slot_boundary"))?
                .first()
                .get_by_name::<String, &str>("actual_lsn")
                .map_err(|_| PollFailure::Transient("slot_boundary"))?
                .and_then(|value| parse_lsn(&value))
                .ok_or(PollFailure::Transient("slot_boundary"))?;
            activate_worker_role_in_transaction(client, worker_role_oid)
                .map_err(|_| PollFailure::Transient("slot_boundary"))?;
            let expected = client
                .select(
                    "SELECT COALESCE(acknowledged_end_lsn, generation_start_lsn)::text
                            AS expected_lsn
                     FROM synchro.sync_wal_progress WHERE singleton",
                    None,
                    &[],
                )
                .map_err(|_| PollFailure::Transient("slot_boundary"))?
                .first()
                .get_by_name::<String, &str>("expected_lsn")
                .map_err(|_| PollFailure::Transient("slot_boundary"))?
                .and_then(|value| parse_lsn(&value))
                .ok_or(PollFailure::Transient("slot_boundary"))?;
            if actual != expected {
                return Err(PollFailure::Poison(PoisonFailure {
                    class: "transaction_commit_failed",
                    detail: "logical slot acknowledgement did not match durable progress"
                        .to_string(),
                    commit_lsn: actual,
                    relation_id: None,
                    commit_timestamp: None,
                }));
            }
            Ok(())
        })
    })
}

struct PeekedTransactions {
    // Only an empty fetch below both limits with no partial transaction proves exhaustion.
    exhausted: bool,
    transaction_bytes: Vec<usize>,
    message_count: usize,
    transactions: Vec<WalTransaction>,
    upto_lsn: u64,
    last_row_lsn: Option<u64>,
}

/// Returns the idle acknowledgement target and whether the row limit stopped the peek.
fn idle_acknowledgement_target(
    message_count: usize,
    upto_lsn: u64,
    last_row_lsn: Option<u64>,
) -> Option<(u64, bool)> {
    if message_count < BATCH_SIZE as usize {
        return Some((upto_lsn, false));
    }
    last_row_lsn.map(|lsn| (lsn, true))
}

fn decode_failure_detail(error: &DecodeError) -> String {
    match error {
        DecodeError::UnexpectedEof => {
            "WAL decoder found a truncated replication message".to_string()
        }
        DecodeError::InvalidMessage(_) => {
            "WAL decoder rejected a malformed replication message".to_string()
        }
        DecodeError::TransactionTooLarge {
            max_bytes,
            max_records,
        } => format!(
            "WAL source transaction exceeds the decode limit of {max_bytes} bytes or {max_records} payload records"
        ),
        DecodeError::SpillIo(_) => {
            "WAL decoder temporary spill storage operation failed".to_string()
        }
    }
}

enum PeekDecodeError {
    Read,
    Decode {
        lsn: u64,
        pending_final_lsn: Option<u64>,
        pending_commit_timestamp: Option<i64>,
        error: DecodeError,
    },
    Identity {
        transaction: Box<WalTransaction>,
    },
}

fn peek_and_decode(
    decoder: &mut WalDecoder,
    slot: &str,
    publication: &str,
    worker_role_oid: pg_sys::Oid,
) -> Result<PeekedTransactions, PeekDecodeError> {
    let staged_decoder = decoder
        .try_clone()
        .map_err(|error| PeekDecodeError::Decode {
            lsn: 0,
            pending_final_lsn: None,
            pending_commit_timestamp: None,
            error,
        })?;
    let (staged_decoder, batch) = run_replication_transaction(worker_role_oid, move || {
        let mut staged_decoder = staged_decoder;
        Spi::connect(|client| {
            let upto_lsn = client
                .select(
                    "SELECT pg_catalog.pg_current_wal_flush_lsn()::text AS flush_lsn",
                    None,
                    &[],
                )
                .map_err(|_| PeekDecodeError::Read)?
                .first()
                .get_by_name::<String, &str>("flush_lsn")
                .map_err(|_| PeekDecodeError::Read)?
                .and_then(|value| parse_lsn(&value))
                .ok_or(PeekDecodeError::Read)?;
            let mut cursor = client
                .try_open_cursor(
                    "SELECT lsn::text AS lsn, xid::text AS xid, data
                     FROM pg_catalog.pg_logical_slot_peek_binary_changes(
                         $1, $4::pg_lsn, $2,
                         'proto_version', '1',
                         'publication_names', $3,
                         'messages', 'true'
                     )",
                    &[
                        slot.into(),
                        BATCH_SIZE.into(),
                        publication.into(),
                        format_lsn(upto_lsn).as_str().into(),
                    ],
                )
                .map_err(|_| PeekDecodeError::Read)?;
            let mut batch = PeekedTransactions {
                exhausted: false,
                transaction_bytes: Vec::new(),
                message_count: 0,
                transactions: Vec::new(),
                upto_lsn,
                last_row_lsn: None,
            };
            let started = std::time::Instant::now();
            let mut batch_bytes = 0usize;
            let mut last_boundary = 0;
            // A transaction carried over from a prior peek lacks a complete
            // byte measurement and must go through the single-source path.
            let mut partial = staged_decoder.pending_failure_context().is_some();

            loop {
                let fetch_result: Result<
                    (Option<*mut pg_sys::SPITupleTable>, bool),
                    PeekDecodeError,
                > = {
                    let rows = cursor
                        .fetch(PEEK_CURSOR_FETCH_SIZE)
                        .map_err(|_| PeekDecodeError::Read)?;
                    if batch.message_count == 0 {
                        wal_debug!(
                            "synchro WAL peek first_fetch_us={}",
                            started.elapsed().as_micros()
                        );
                    }
                    if rows.is_empty() {
                        Ok((None, false))
                    } else {
                        let tuple_table = unsafe {
                            // SAFETY: cursor.fetch created the active tuple table. No SPI call occurs
                            // before this fetch-owned table is released after consuming or breaking out of rows.
                            pg_sys::SPI_tuptable
                        };
                        if tuple_table.is_null() {
                            return Err(PeekDecodeError::Read);
                        }
                        let mut chunk_complete_batch = false;
                        let mut row_error: Option<PeekDecodeError> = None;
                        for row in rows {
                            let lsn = match row
                                .get_by_name::<String, &str>("lsn")
                                .map_err(|_| PeekDecodeError::Read)
                                .and_then(|v| {
                                    v.and_then(|value| parse_lsn(&value))
                                        .ok_or(PeekDecodeError::Read)
                                }) {
                                Ok(v) => v,
                                Err(e) => {
                                    row_error = Some(e);
                                    break;
                                }
                            };
                            let sql_xid = match row
                                .get_by_name::<String, &str>("xid")
                                .map_err(|_| PeekDecodeError::Read)
                            {
                                Ok(v) => v.and_then(|value| value.parse::<u32>().ok()),
                                Err(e) => {
                                    row_error = Some(e);
                                    break;
                                }
                            };
                            let data = match row
                                .get_by_name::<&[u8], &str>("data")
                                .map_err(|_| PeekDecodeError::Read)
                                .and_then(|v| v.ok_or(PeekDecodeError::Read))
                            {
                                Ok(v) => v,
                                Err(e) => {
                                    row_error = Some(e);
                                    break;
                                }
                            };
                            let failure_context = if data.first() == Some(&BEGIN_MSG)
                                && data.len() >= 17
                            {
                                Some((
                                    u64::from_be_bytes(data[1..9].try_into().unwrap_or([0; 8])),
                                    i64::from_be_bytes(data[9..17].try_into().unwrap_or([0; 8])),
                                ))
                            } else {
                                staged_decoder.pending_failure_context()
                            };
                            let data_len = data.len();
                            let spill = if data.first() == Some(&crate::wal_decoder::COMMIT_MSG) {
                                staged_decoder
                                    .pending_spill()
                                    .map(|stats| (stats, std::time::Instant::now()))
                            } else {
                                None
                            };
                            let completed = match staged_decoder.feed(data) {
                                Ok(v) => v,
                                Err(error) => {
                                    row_error = Some(PeekDecodeError::Decode {
                                        lsn,
                                        pending_final_lsn: failure_context.map(|context| context.0),
                                        pending_commit_timestamp: failure_context
                                            .map(|context| context.1),
                                        error,
                                    });
                                    break;
                                }
                            };
                            if let Some(((records, bytes, write_us), read)) = spill {
                                wal_debug!("synchro WAL spill records={records} bytes={bytes} write_us={write_us} read_us={}", read.elapsed().as_micros());
                            }
                            batch.message_count += 1;
                            batch.last_row_lsn = Some(lsn);
                            batch_bytes = batch_bytes.saturating_add(data_len);
                            let transaction_completed = !completed.is_empty();
                            for transaction in completed {
                                if sql_xid.is_some_and(|xid| xid != transaction.xid) {
                                    row_error = Some(PeekDecodeError::Identity {
                                        transaction: Box::new(transaction),
                                    });
                                    break;
                                }
                                batch.transaction_bytes.push(if partial {
                                    usize::MAX
                                } else {
                                    batch_bytes - last_boundary
                                });
                                last_boundary = batch_bytes;
                                partial = false;
                                batch.transactions.push(transaction);
                            }
                            if row_error.is_some() {
                                break;
                            }
                            // Stop decoding immediately on the first transaction boundary that
                            // satisfies the byte budget so subsequent fetched rows (belonging to
                            // the next unacknowledged transaction) are never fed into staged_decoder.
                            if transaction_completed && batch_bytes >= MAX_PEEK_BATCH_BYTES {
                                chunk_complete_batch = true;
                                break;
                            }
                        }
                        match row_error {
                            Some(err) => Err(err),
                            None => Ok((Some(tuple_table), chunk_complete_batch)),
                        }
                    }
                };
                match fetch_result {
                    Ok((None, _)) => {
                        batch.exhausted = batch.message_count < BATCH_SIZE as usize
                            && staged_decoder.pending_failure_context().is_none();
                        break;
                    }
                    Ok((Some(tuple_table), complete_batch)) => {
                        unsafe {
                            // SAFETY: The lexical scope dropped the fetch-owned SpiTupleTable and all
                            // views into its bytea. No SPI call changed this table pointer. PostgreSQL
                            // SPI_freetuptable releases only this fetch table before the next fetch.
                            pg_sys::SPI_freetuptable(tuple_table);
                        }
                        if complete_batch {
                            if staged_decoder.pending_failure_context().is_some() {
                                return Err(PeekDecodeError::Read);
                            }
                            break;
                        }
                    }
                    Err(err) => {
                        unsafe {
                            if !pg_sys::SPI_tuptable.is_null() {
                                pg_sys::SPI_freetuptable(pg_sys::SPI_tuptable);
                            }
                        }
                        return Err(err);
                    }
                }
            }
            wal_debug!("synchro WAL peek messages={} bytes={batch_bytes} sources={} exhausted={} elapsed_us={}", batch.message_count, batch.transactions.len(), batch.exhausted, started.elapsed().as_micros());
            Ok((staged_decoder, batch))
        })
    })?;
    *decoder = staged_decoder;
    Ok(batch)
}

fn materialize_one(transaction: &WalTransaction) -> Result<MaterializedTransaction, PollFailure> {
    let commit_lsn = transaction.commit_lsn;
    let result = recover_worker_error(
        || {
            run_worker_transaction(|| {
                Spi::connect_mut(|client| materialize_transaction(client, transaction))
            })
            .map_err(PollFailure::Poison)
        },
        |code| match code {
            Some(
                PgSqlErrorCode::ERRCODE_RAISE_EXCEPTION
                | PgSqlErrorCode::ERRCODE_UNIQUE_VIOLATION
                | PgSqlErrorCode::ERRCODE_CHECK_VIOLATION
                | PgSqlErrorCode::ERRCODE_NOT_NULL_VIOLATION
                | PgSqlErrorCode::ERRCODE_FOREIGN_KEY_VIOLATION
                | PgSqlErrorCode::ERRCODE_INVALID_TEXT_REPRESENTATION,
            ) => PollFailure::Poison(failure("materialization_failed", commit_lsn)),
            _ => PollFailure::Transient("materialization"),
        },
    );
    result.map_err(|error| {
        let PollFailure::Poison(mut failure) = error else {
            return error;
        };
        if failure.class == "activation_barrier" {
            return PollFailure::ActivationBarrier;
        }
        if failure.commit_lsn == 0 {
            failure.commit_lsn = commit_lsn;
        }
        failure.commit_timestamp = Some(transaction.commit_timestamp);
        if failure.relation_id.is_none() {
            failure.relation_id = infer_transaction_relation_id(transaction);
        }
        PollFailure::Poison(failure)
    })
}

fn materialize_transaction(
    client: &mut SpiClient<'_>,
    transaction: &WalTransaction,
) -> Result<MaterializedTransaction, PoisonFailure> {
    let stream_generation = active_stream_generation(client)
        .map_err(|_| failure("validation_failed", transaction.commit_lsn))?;
    let generation = active_registry_generation(client)
        .map_err(|_| failure("validation_failed", transaction.commit_lsn))?;

    if existing_transaction(client, &stream_generation, transaction)? {
        reconcile_replay_counts(client, &stream_generation, transaction)?;
        repair_same_position_poison(client, &stream_generation, transaction.commit_lsn)?;
        return Ok(MaterializedTransaction {
            end_lsn: transaction.end_lsn,
            wakeup_payloads: Vec::new(),
        });
    }

    validate_progress_order(client, &stream_generation, transaction)?;
    let content_hash = transaction_content_hash(transaction, TRANSACTION_HASH_FORMAT);
    let markers = parse_registry_activations(transaction)?;
    let activations: Vec<i64> = markers.iter().map(|marker| marker.0).collect();
    let groups = if activation_requires_bootstrap(
        client,
        &stream_generation,
        generation,
        &activations,
        transaction,
    )? {
        log!("synchro WAL deferred a registry activation that requires projection bootstrap");
        Vec::new()
    } else {
        let new_activations = validate_activation_chain(
            client,
            &stream_generation,
            generation,
            &activations,
            transaction,
        )?;
        // A queued ancestor activates at the position of the child that follows it.
        let mut boundary = 0;
        let mut new_markers: Vec<(i64, u64)> = new_activations
            .iter()
            .rev()
            .map(|generation| {
                if let Some(marker) = markers.iter().find(|marker| marker.0 == *generation) {
                    boundary = marker.1;
                }
                (*generation, boundary)
            })
            .collect();
        new_markers.reverse();
        activation_groups(&new_markers)
    };
    // Segment 0 precedes the first activation group. Segment k follows group k
    // and uses the registry of that group's last generation.
    let final_generation = groups
        .last()
        .and_then(|group| group.generations.last().copied());
    let segment_generations: Vec<i64> = std::iter::once(generation)
        .chain(
            groups
                .iter()
                .filter_map(|group| group.generations.last().copied()),
        )
        .collect();
    let (registries, membership_dependencies) = if activations.is_empty() {
        let loaded_generations = segment_generations
            .iter()
            .map(|segment_generation| {
                load_registry_generation_entries(client, *segment_generation, true, true)
            })
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| failure("registered_relation_drift", transaction.commit_lsn))?;
        loaded_generations
            .into_iter()
            .map(|loaded| (loaded.registrations, loaded.membership_dependencies))
            .unzip()
    } else {
        let registries = segment_generations
            .iter()
            .map(|segment_generation| match final_generation {
                Some(final_generation) => load_registry_generation_for_activation(
                    client,
                    *segment_generation,
                    final_generation,
                ),
                None => load_registry_generation_from_client(client, *segment_generation),
            })
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| failure("registered_relation_drift", transaction.commit_lsn))?;
        let membership_dependencies = segment_generations
            .iter()
            .zip(&registries)
            .map(|(segment_generation, registry)| {
                load_membership_dependencies_from_client(client, *segment_generation, registry)
            })
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| failure("registered_relation_drift", transaction.commit_lsn))?;
        (registries, membership_dependencies)
    };
    let projection_target = ProjectionTarget::Active {
        stream_generation: &stream_generation,
    };

    if transaction.truncates.iter().any(|truncate| {
        registries
            .iter()
            .any(|registry| find_registration(registry, &truncate.relation).is_some())
    }) {
        return Err(failure("truncate_unsupported", transaction.commit_lsn));
    }

    let mut segment_fences: Vec<Vec<FenceMessage>> =
        registries.iter().map(|_| Vec::new()).collect();
    for (fence, segment) in parse_fence_messages(transaction)?
        .into_iter()
        .zip(fence_segments(transaction, &groups))
    {
        segment_fences[segment].push(fence);
    }
    let mut applicable_segments = Vec::with_capacity(registries.len());
    for (segment, registry) in registries.iter().enumerate() {
        let start = segment
            .checked_sub(1)
            .map_or(0, |group| groups[group].event_boundary);
        let end = groups
            .get(segment)
            .map_or(u64::MAX, |group| group.event_boundary);
        applicable_segments.push(correlate_events(
            client,
            transaction,
            registry,
            &segment_fences[segment],
            FenceTarget::Active,
            start..end,
        )?);
    }
    let event_count = applicable_segments.iter().map(Vec::len).sum::<usize>();

    client
        .update(
            "INSERT INTO synchro.sync_wal_transactions (
                 stream_generation, commit_lsn, end_lsn, source_xid,
                 registry_generation, event_count, effect_count, content_hash,
                 content_hash_format, commit_timestamp
             ) VALUES (
                 $1, $2::pg_lsn, $3::pg_lsn, $4::xid,
                 $5, $6, 0, $7, $9,
                 '2000-01-01 00:00:00+00'::timestamptz + ($8::bigint * interval '1 microsecond')
             )",
            None,
            &[
                stream_generation.as_str().into(),
                format_lsn(transaction.commit_lsn).as_str().into(),
                format_lsn(transaction.end_lsn).as_str().into(),
                transaction.xid.to_string().as_str().into(),
                generation.into(),
                i64::try_from(event_count)
                    .map_err(|_| failure("validation_failed", transaction.commit_lsn))?
                    .into(),
                content_hash.to_vec().into(),
                transaction.commit_timestamp.into(),
                TRANSACTION_HASH_FORMAT.into(),
            ],
        )
        .map_err(|_| failure("materialization_failed", transaction.commit_lsn))?;

    // Each segment applies its row images under its own generation. Membership
    // and effects wait for the final projection of the whole source transaction
    // and use the final registry.
    let evaluation_registry = &registries[registries.len() - 1];
    let evaluation_indexes = registration_indexes(evaluation_registry);
    let segment_dependencies: Vec<Vec<MembershipDependency>> = membership_dependencies
        .iter()
        .map(|dependencies| {
            dependencies
                .iter()
                .filter(|dependency| {
                    evaluation_indexes.contains_key(dependency.target_relation_id.as_str())
                })
                .cloned()
                .collect()
        })
        .collect();
    let mut active_generation = generation;
    let mut effect_bases = HashMap::new();
    let mut existed_before = HashMap::new();
    let mut segments = Vec::with_capacity(applicable_segments.len());
    let mut membership_transitions = Vec::with_capacity(activations.len());
    for (segment, applicable) in applicable_segments.iter().enumerate() {
        let registry = &registries[segment];
        if let Some(group) = segment.checked_sub(1).map(|group| &groups[group]) {
            let mut source_generation = active_generation;
            for target_generation in &group.generations {
                membership_transitions.push((source_generation, *target_generation));
                source_generation = *target_generation;
            }
            active_generation = activate_generations(
                client,
                active_generation,
                &group.generations,
                transaction.commit_lsn,
                transaction.end_lsn,
            )?;
        }
        let mut persisted = persist_events_and_projections(
            client,
            projection_target,
            transaction,
            registry,
            applicable,
        )?;
        // The first touch of a row in the transaction tells whether it existed
        // before the transaction.
        for ((index, record_id), present) in &persisted.initial_presence {
            existed_before
                .entry((registry[*index].relation_id.clone(), record_id.clone()))
                .or_insert(*present);
        }
        if segment + 1 < registries.len() {
            align_edges_before_activation(
                client,
                transaction,
                registry,
                &persisted.direct_impacts,
                &mut effect_bases,
            )?;
        }
        // A relation that a later generation removes has no final projection.
        persisted.direct_impacts.retain_mut(|impact| {
            let relation_id = registry[impact.registration_index].relation_id.as_str();
            match evaluation_indexes.get(relation_id) {
                Some(index) => {
                    impact.registration_index = *index;
                    true
                }
                None => false,
            }
        });
        segments.push((segment_dependencies[segment].as_slice(), persisted));
    }
    let impacts = collect_membership_impacts(
        client,
        projection_target,
        transaction,
        evaluation_registry,
        segments,
    )?;
    let effect_count = materialize_impacts(
        client,
        projection_target,
        transaction,
        evaluation_registry,
        impacts,
        &mut effect_bases,
    )?;
    // A membership rule stage replaces the edges of rows that no source event
    // changed. It waits for the final projection like every other membership
    // evaluation of the transaction. It compares with the membership before the
    // transaction, and effect_bases holds that membership for every changed row.
    // A row that the transaction inserted had no earlier membership that a
    // client can hold, and its insert effect carries the final membership. It
    // keeps no baseline, so the stage compares it with its final edges.
    effect_bases.retain(|key, _| existed_before.get(key).copied().unwrap_or(true));
    crate::materialize::activate_membership_stages(
        client,
        &membership_transitions,
        active_generation,
        &effect_bases,
        &stream_generation,
        &format_lsn(transaction.commit_lsn),
        &format_lsn(transaction.end_lsn),
    )
    .map_err(|_| failure("scope_evaluation_failed", transaction.commit_lsn))?;

    let wakeup_row = client
        .update(
            "WITH updated_tx AS (
                 UPDATE synchro.sync_wal_transactions
                 SET effect_count = $5
                 WHERE stream_generation = $1 AND commit_lsn = $2::pg_lsn
                 RETURNING 1
             ), updated_progress AS (
                 UPDATE synchro.sync_wal_progress
                 SET stream_generation = $1,
                     materialized_commit_lsn = $2::pg_lsn,
                     materialized_end_lsn = $3::pg_lsn,
                     processed_end_lsn = $3::pg_lsn,
                     registry_generation = $4,
                     updated_at = now()
                 WHERE singleton = true
                 RETURNING 1
             )
             SELECT r.cursor_secret,
                    CASE WHEN $5 > 0 THEN
                        ARRAY(
                            SELECT DISTINCT c.bucket_id
                            FROM synchro.sync_changelog c
                            WHERE c.stream_generation = $1
                              AND c.commit_lsn = $2::pg_lsn
                            ORDER BY c.bucket_id
                            LIMIT 65
                        )
                    ELSE ARRAY[]::text[]
                    END AS affected_scopes
             FROM synchro.sync_runtime_state r
             CROSS JOIN updated_tx
             CROSS JOIN updated_progress
             WHERE r.singleton = true",
            None,
            &[
                stream_generation.as_str().into(),
                format_lsn(transaction.commit_lsn).as_str().into(),
                format_lsn(transaction.end_lsn).as_str().into(),
                active_generation.into(),
                effect_count.into(),
            ],
        )
        .map_err(|_| failure("transaction_commit_failed", transaction.commit_lsn))?;
    let wakeup_payload = if effect_count > 0 {
        wakeup_row.into_iter().next().and_then(|row| {
            let cursor_secret = row
                .get_by_name::<String, &str>("cursor_secret")
                .ok()
                .flatten()
                .filter(|s| !s.is_empty())?;
            let affected_scopes = row
                .get_by_name::<Vec<String>, &str>("affected_scopes")
                .ok()
                .flatten()
                .unwrap_or_default();
            crate::wakeup::build_wakeup_payload(&cursor_secret, &affected_scopes)
        })
    } else {
        None
    };
    repair_same_position_poison(client, &stream_generation, transaction.commit_lsn)?;

    Ok(MaterializedTransaction {
        end_lsn: transaction.end_lsn,
        wakeup_payloads: wakeup_payload.into_iter().collect(),
    })
}

// Catch outside the entire transaction, including COMMIT (which can fail
// for a full NOTIFY queue). PostgreSQL must clean up snapshots and resources
// before the caller may open another SPI connection.
fn recover_worker_error<R, E>(
    attempt: impl FnOnce() -> Result<R, E> + UnwindSafe + RefUnwindSafe,
    failed: impl Fn(Option<PgSqlErrorCode>) -> E + UnwindSafe + RefUnwindSafe,
) -> Result<R, E> {
    PgTryBuilder::new(attempt)
        .catch_others(|error| {
            use pg_sys::panic::CaughtError;
            let code = match error {
                CaughtError::PostgresError(report) | CaughtError::ErrorReport(report) => {
                    Some(report.sql_error_code())
                }
                CaughtError::RustPanic { .. } => None,
            };
            unsafe {
                pg_sys::MemoryContextSwitchTo(pg_sys::TopMemoryContext);
                pg_sys::AbortCurrentTransaction();
            }
            Err(failed(code))
        })
        .execute()
}

fn emit_wakeup_detached(payloads: &[String], worker_role_oid: pg_sys::Oid) -> Result<(), String> {
    recover_worker_error(
        || {
            run_worker_transaction(|| {
                Spi::connect_mut(|client| {
                    activate_worker_role_in_transaction(client, worker_role_oid)?;
                    for payload in payloads {
                        crate::wakeup::emit_wakeup_payload(client, payload)
                            .map_err(|_| "emitting wakeup notify failed".to_string())?;
                    }
                    Ok(())
                })
            })
        },
        |_| "committing wakeup notify failed".to_string(),
    )
}

#[cfg(any(test, feature = "pg_test"))]
pub(super) fn materialize_batch_for_test(
    sources: &[WalTransaction],
) -> Result<Vec<String>, String> {
    Spi::connect_mut(|client| batch::materialize(client, sources))
        .map(|result| result.wakeup_payloads)
        .map_err(|failure| failure.class.to_string())
}

#[cfg(any(test, feature = "pg_test"))]
pub(super) fn retry_batch_for_test(sources: &[WalTransaction]) -> (Vec<usize>, Option<u64>) {
    // A pg_test already owns the top-level transaction. Isolate each attempt
    // in a real subtransaction so aborted ledger and fence writes are visible to the test.
    let mut committed = Vec::new();
    let result = batch::process(
        sources,
        &vec![1; sources.len()],
        |group| {
            crate::push::run_in_subtransaction(|| {
                let result = Spi::connect_mut(|client| batch::materialize(client, group));
                let keep = result.is_ok();
                (result, keep)
            })
        },
        |tx| {
            crate::push::run_in_subtransaction(|| {
                let result = Spi::connect_mut(|client| materialize_transaction(client, tx));
                let keep = result.is_ok();
                (result.map_err(PollFailure::Poison), keep)
            })
        },
        |next, _| {
            committed.push(next);
            Ok(())
        },
    );
    match result {
        Err(PollFailure::Poison(failure)) => (committed, Some(failure.commit_lsn)),
        Ok(_) => (committed, None),
        _ => panic!("unexpected transient or activation barrier"),
    }
}

#[cfg(any(test, feature = "pg_test"))]
pub(super) fn materialize_transaction_for_test(
    client: &mut SpiClient<'_>,
    transaction: &WalTransaction,
) -> Result<(), String> {
    materialize_transaction(client, transaction)
        .map(|_| ())
        .map_err(|failure| failure.class.to_string())
}

#[cfg(any(test, feature = "pg_test"))]
pub(super) fn legacy_transaction_content_hash_for_test(transaction: &WalTransaction) -> Vec<u8> {
    transaction_content_hash(transaction, LEGACY_TRANSACTION_HASH_FORMAT).to_vec()
}

fn existing_transaction(
    client: &SpiClient<'_>,
    stream_generation: &str,
    transaction: &WalTransaction,
) -> Result<bool, PoisonFailure> {
    let rows = client
        .select(
            "SELECT end_lsn::text AS end_lsn, source_xid::text AS source_xid,
                    event_count, content_hash, content_hash_format
             FROM synchro.sync_wal_transactions
             WHERE stream_generation = $1 AND commit_lsn = $2::pg_lsn",
            None,
            &[
                stream_generation.into(),
                format_lsn(transaction.commit_lsn).as_str().into(),
            ],
        )
        .map_err(|_| failure("validation_failed", transaction.commit_lsn))?;
    let Some(row) = rows.into_iter().next() else {
        return Ok(false);
    };
    let end_lsn = row
        .get_by_name::<String, &str>("end_lsn")
        .map_err(|_| failure("validation_failed", transaction.commit_lsn))?
        .and_then(|value| parse_lsn(&value));
    let source_xid = row
        .get_by_name::<String, &str>("source_xid")
        .map_err(|_| failure("validation_failed", transaction.commit_lsn))?
        .and_then(|value| value.parse::<u32>().ok());
    let event_count = row
        .get_by_name::<i64, &str>("event_count")
        .map_err(|_| failure("validation_failed", transaction.commit_lsn))?
        .unwrap_or(-1);
    let recorded_hash = row
        .get_by_name::<Vec<u8>, &str>("content_hash")
        .map_err(|_| failure("validation_failed", transaction.commit_lsn))?
        .unwrap_or_default();
    let content_hash = match row
        .get_by_name::<i16, &str>("content_hash_format")
        .map_err(|_| failure("validation_failed", transaction.commit_lsn))?
    {
        Some(format @ (LEGACY_TRANSACTION_HASH_FORMAT | TRANSACTION_HASH_FORMAT)) => {
            transaction_content_hash(transaction, format)
        }
        _ => return Err(failure("validation_failed", transaction.commit_lsn)),
    };
    if end_lsn != Some(transaction.end_lsn)
        || source_xid != Some(transaction.xid)
        || event_count < 0
        || recorded_hash != content_hash
    {
        return Err(failure("validation_failed", transaction.commit_lsn));
    }
    Ok(true)
}

fn reconcile_replay_counts(
    client: &mut SpiClient<'_>,
    stream_generation: &str,
    transaction: &WalTransaction,
) -> Result<(), PoisonFailure> {
    let event_count = client
        .select(
            "SELECT count(*)::bigint AS count
             FROM synchro.sync_wal_events
             WHERE stream_generation = $1 AND commit_lsn = $2::pg_lsn",
            None,
            &[
                stream_generation.into(),
                format_lsn(transaction.commit_lsn).as_str().into(),
            ],
        )
        .map_err(|_| failure("validation_failed", transaction.commit_lsn))?
        .first()
        .get_by_name::<i64, &str>("count")
        .map_err(|_| failure("validation_failed", transaction.commit_lsn))?
        .unwrap_or(-1);
    let recorded = client
        .select(
            "SELECT event_count
             FROM synchro.sync_wal_transactions
             WHERE stream_generation = $1 AND commit_lsn = $2::pg_lsn",
            None,
            &[
                stream_generation.into(),
                format_lsn(transaction.commit_lsn).as_str().into(),
            ],
        )
        .map_err(|_| failure("validation_failed", transaction.commit_lsn))?
        .first()
        .get_by_name::<i64, &str>("event_count")
        .map_err(|_| failure("validation_failed", transaction.commit_lsn))?
        .unwrap_or(-2);
    if event_count != recorded {
        return Err(failure("validation_failed", transaction.commit_lsn));
    }
    client
        .update(
            "UPDATE synchro.sync_wal_transactions
             SET replay_count = replay_count + 1
             WHERE stream_generation = $1 AND commit_lsn = $2::pg_lsn",
            None,
            &[
                stream_generation.into(),
                format_lsn(transaction.commit_lsn).as_str().into(),
            ],
        )
        .map_err(|_| failure("materialization_failed", transaction.commit_lsn))?;
    Ok(())
}

fn validate_progress_order(
    client: &mut SpiClient<'_>,
    stream_generation: &str,
    transaction: &WalTransaction,
) -> Result<(), PoisonFailure> {
    let rows = client
        .update(
            "SELECT stream_generation::text AS stream_generation,
                    processed_end_lsn::text AS processed_end_lsn
             FROM synchro.sync_wal_progress WHERE singleton = true FOR UPDATE",
            None,
            &[],
        )
        .map_err(|_| failure("validation_failed", transaction.commit_lsn))?;
    let row = rows.first();
    let progress_stream = row
        .get_by_name::<String, &str>("stream_generation")
        .map_err(|_| failure("validation_failed", transaction.commit_lsn))?
        .unwrap_or_default();
    let processed_end = row
        .get_by_name::<String, &str>("processed_end_lsn")
        .map_err(|_| failure("validation_failed", transaction.commit_lsn))?
        .and_then(|value| parse_lsn(&value));
    let blocked_by_barrier = client
        .select(
            "SELECT EXISTS (
                 SELECT 1
                 FROM synchro.sync_stream_resets reset
                 WHERE reset.operation_kind = 'projection_bootstrap'
                   AND reset.lifecycle = 'catching_up'
                   AND reset.source_stream_generation = $1
                   AND reset.activation_barrier IS NOT NULL
                   AND $2::pg_lsn > reset.activation_barrier
             ) AS blocked",
            None,
            &[
                stream_generation.into(),
                format_lsn(transaction.end_lsn).as_str().into(),
            ],
        )
        .map_err(|_| failure("validation_failed", transaction.commit_lsn))?
        .first()
        .get_by_name::<bool, &str>("blocked")
        .map_err(|_| failure("validation_failed", transaction.commit_lsn))?
        .unwrap_or(true);
    if blocked_by_barrier {
        return Err(failure("activation_barrier", transaction.commit_lsn));
    }
    if progress_stream != stream_generation
        || processed_end.is_some_and(|value| transaction.commit_lsn < value)
    {
        return Err(failure("validation_failed", transaction.commit_lsn));
    }
    Ok(())
}

/// Return each registry activation with its source cutover point.
fn parse_registry_activations(
    transaction: &WalTransaction,
) -> Result<Vec<(i64, u64)>, PoisonFailure> {
    let mut activations = Vec::new();
    for message in transaction
        .messages
        .iter()
        .filter(|message| message.prefix == REGISTRY_PREFIX)
    {
        if message.content.len() > MAX_CONTROL_MESSAGE_BYTES {
            return Err(failure("validation_failed", transaction.commit_lsn));
        }
        let activation: RegistryActivation = serde_json::from_slice(&message.content)
            .map_err(|_| failure("validation_failed", transaction.commit_lsn))?;
        if activation.action != "activate" || activation.generation <= 0 {
            return Err(failure("validation_failed", transaction.commit_lsn));
        }
        activations.push((activation.generation, message.event_boundary));
    }
    Ok(activations)
}

/// Registry activations that take effect at one source position.
struct ActivationGroup {
    event_boundary: u64,
    generations: Vec<i64>,
}

/// Group adjacent activation markers that no row event separates. Each group
/// activates before the row events that follow it in the source transaction.
fn activation_groups(markers: &[(i64, u64)]) -> Vec<ActivationGroup> {
    let mut groups: Vec<ActivationGroup> = Vec::new();
    for (generation, event_boundary) in markers {
        match groups.last_mut() {
            Some(group) if group.event_boundary == *event_boundary => {
                group.generations.push(*generation)
            }
            _ => groups.push(ActivationGroup {
                event_boundary: *event_boundary,
                generations: vec![*generation],
            }),
        }
    }
    groups
}

/// Return the segment of each fence message. Segment k follows the k-th
/// activation group in message order.
fn fence_segments(transaction: &WalTransaction, groups: &[ActivationGroup]) -> Vec<usize> {
    let mut segment = 0;
    let mut segments = Vec::new();
    for message in &transaction.messages {
        if message.prefix == REGISTRY_PREFIX {
            if groups
                .get(segment)
                .is_some_and(|group| group.event_boundary == message.event_boundary)
            {
                segment += 1;
            }
        } else if message.prefix == FENCE_PREFIX {
            segments.push(segment);
        }
    }
    segments
}

/// A valid pending activation path with a recorded or unknown bootstrap
/// requirement stays pending for the operator bootstrap. Its transaction still
/// materializes under the active registry.
fn activation_requires_bootstrap(
    client: &SpiClient<'_>,
    stream_generation: &str,
    active_generation: i64,
    activations: &[i64],
    transaction: &WalTransaction,
) -> Result<bool, PoisonFailure> {
    let Some((first, last)) = activations.first().zip(activations.last()) else {
        return Ok(false);
    };
    let mut path_start = client
        .select(
            "SELECT parent_generation FROM synchro.sync_registry_generations WHERE generation = $1",
            None,
            &[(*first).into()],
        )
        .map_err(|_| failure("validation_failed", transaction.commit_lsn))?
        .first()
        .get_by_name::<i64, &str>("parent_generation")
        .map_err(|_| failure("validation_failed", transaction.commit_lsn))?;
    let first_parent = path_start;
    for _ in 0..10_000 {
        let Some(current) = path_start else {
            return Ok(false);
        };
        if current == active_generation {
            break;
        }
        let row = client
            .select(
                "SELECT parent_generation
                 FROM synchro.sync_registry_generations
                 WHERE generation = $1 AND state = 'pending' AND validated
                   AND stream_generation = $2",
                None,
                &[current.into(), stream_generation.into()],
            )
            .map_err(|_| failure("validation_failed", transaction.commit_lsn))?;
        let Some(row) = row.into_iter().next() else {
            return Ok(false);
        };
        path_start = row
            .get_by_name::<i64, &str>("parent_generation")
            .map_err(|_| failure("validation_failed", transaction.commit_lsn))?;
    }
    if path_start != Some(active_generation) {
        return Ok(false);
    }
    let Some(first_parent) = first_parent else {
        return Ok(false);
    };
    validate_activation_chain(
        client,
        stream_generation,
        first_parent,
        activations,
        transaction,
    )?;
    crate::schema::generation_requires_projection_bootstrap(client, *last)
        .map_err(|_| failure("validation_failed", transaction.commit_lsn))
}

/// Return the activations that are new. A registration that commits while no
/// slot is bound emits its own activation and is also replayed when the slot
/// binds, so a slot can contain the activation of one generation twice. An
/// activation of a generation that the active chain of this stream already
/// contains is that duplicate and is ignored.
///
/// A registration that commits before the new slot starts is not decoded, so
/// its generation waits for the replay. A later decoded child of it then
/// activates its queued pending ancestors first, in chain order. Every other
/// invalid activation fails validation.
fn validate_activation_chain(
    client: &SpiClient<'_>,
    stream_generation: &str,
    active_generation: i64,
    activations: &[i64],
    transaction: &WalTransaction,
) -> Result<Vec<i64>, PoisonFailure> {
    let mut parent = active_generation;
    let mut seen = HashSet::new();
    let mut new_activations = Vec::new();
    for generation in activations {
        if !seen.insert(*generation) {
            return Err(failure_with_detail(
                "validation_failed",
                transaction.commit_lsn,
                "registry activation contained a duplicate generation",
            ));
        }
        let rows = client
            .select(
                "SELECT parent_generation, validated, state,
                        stream_generation::text AS stream_generation
                 FROM synchro.sync_registry_generations
                 WHERE generation = $1",
                None,
                &[(*generation).into()],
            )
            .map_err(|_| {
                failure_with_detail(
                    "validation_failed",
                    transaction.commit_lsn,
                    "loading registry activation state failed",
                )
            })?;
        let Some(row) = rows.into_iter().next() else {
            return Err(failure_with_detail(
                "validation_failed",
                transaction.commit_lsn,
                "registry activation generation is missing",
            ));
        };
        let actual_parent = row
            .get_by_name::<i64, &str>("parent_generation")
            .map_err(|_| {
                failure_with_detail(
                    "validation_failed",
                    transaction.commit_lsn,
                    "reading registry activation parent failed",
                )
            })?;
        let validated = row
            .get_by_name::<bool, &str>("validated")
            .map_err(|_| {
                failure_with_detail(
                    "validation_failed",
                    transaction.commit_lsn,
                    "reading registry activation validation state failed",
                )
            })?
            .unwrap_or(false);
        let state = row
            .get_by_name::<String, &str>("state")
            .map_err(|_| {
                failure_with_detail(
                    "validation_failed",
                    transaction.commit_lsn,
                    "reading registry activation lifecycle state failed",
                )
            })?
            .unwrap_or_default();
        let stream = row
            .get_by_name::<String, &str>("stream_generation")
            .map_err(|_| {
                failure_with_detail(
                    "validation_failed",
                    transaction.commit_lsn,
                    "reading registry activation stream generation failed",
                )
            })?
            .unwrap_or_default();
        if state != "pending" && stream == stream_generation {
            let activated = client
                .select(
                    "WITH RECURSIVE chain(generation, parent_generation) AS (
                         SELECT generation, parent_generation
                         FROM synchro.sync_registry_generations
                         WHERE state = 'active' AND stream_generation = $2
                         UNION ALL
                         SELECT prior.generation, prior.parent_generation
                         FROM synchro.sync_registry_generations prior
                         JOIN chain ON prior.generation = chain.parent_generation
                         WHERE prior.state = 'superseded' AND prior.stream_generation = $2
                     )
                     SELECT EXISTS (SELECT 1 FROM chain WHERE generation = $1) AS activated",
                    None,
                    &[(*generation).into(), stream_generation.into()],
                )
                .map_err(|_| {
                    failure_with_detail(
                        "validation_failed",
                        transaction.commit_lsn,
                        "loading the active registry chain failed",
                    )
                })?
                .first()
                .get_by_name::<bool, &str>("activated")
                .map_err(|_| {
                    failure_with_detail(
                        "validation_failed",
                        transaction.commit_lsn,
                        "reading the active registry chain failed",
                    )
                })?
                .unwrap_or(false);
            if activated {
                continue;
            }
        }
        if state == "pending" && actual_parent.is_some_and(|actual| actual != parent) {
            let ancestors = client
                .select(
                    "WITH RECURSIVE ancestors(generation, parent_generation, depth) AS (
                         SELECT pending.generation, pending.parent_generation, 1
                         FROM synchro.sync_registry_generations pending
                         JOIN synchro.sync_registry_activation_requests request
                           ON request.registry_generation = pending.generation
                         WHERE pending.generation = $1
                         UNION ALL
                         SELECT pending.generation, pending.parent_generation, ancestors.depth + 1
                         FROM ancestors
                         JOIN synchro.sync_registry_generations pending
                           ON pending.generation = ancestors.parent_generation
                         JOIN synchro.sync_registry_activation_requests request
                           ON request.registry_generation = pending.generation
                         WHERE ancestors.parent_generation <> $3
                     )
                     SELECT ancestors.generation, ancestors.parent_generation,
                            generation.state = 'pending' AND generation.validated
                                AND generation.stream_generation = $2 AS queued_pending
                     FROM ancestors
                     JOIN synchro.sync_registry_generations generation
                       ON generation.generation = ancestors.generation
                     ORDER BY ancestors.depth DESC",
                    None,
                    &[
                        actual_parent.into(),
                        stream_generation.into(),
                        parent.into(),
                    ],
                )
                .map_err(|_| {
                    failure_with_detail(
                        "validation_failed",
                        transaction.commit_lsn,
                        "loading queued registry ancestors failed",
                    )
                })?;
            let mut chain = Vec::new();
            let mut chain_parent = parent;
            for row in ancestors {
                let ancestor = row.get_by_name::<i64, &str>("generation").ok().flatten();
                let ancestor_parent = row
                    .get_by_name::<i64, &str>("parent_generation")
                    .ok()
                    .flatten();
                let queued_pending = row
                    .get_by_name::<bool, &str>("queued_pending")
                    .ok()
                    .flatten();
                match (ancestor, queued_pending) {
                    (Some(ancestor), Some(true)) if ancestor_parent == Some(chain_parent) => {
                        chain.push(ancestor);
                        chain_parent = ancestor;
                    }
                    _ => {
                        chain.clear();
                        break;
                    }
                }
            }
            if chain.last().copied() == actual_parent
                && chain.iter().all(|ancestor| seen.insert(*ancestor))
            {
                new_activations.extend(chain);
                parent = chain_parent;
            }
        }
        if actual_parent != Some(parent)
            || !validated
            || state != "pending"
            || stream != stream_generation
        {
            return Err(failure_with_detail(
                "validation_failed",
                transaction.commit_lsn,
                "registry activation is not a validated pending generation",
            ));
        }
        parent = *generation;
        new_activations.push(*generation);
    }
    Ok(new_activations)
}

fn parse_fence_messages(transaction: &WalTransaction) -> Result<Vec<FenceMessage>, PoisonFailure> {
    let mut fences = Vec::new();
    let mut ids = HashSet::new();
    let mut ordinals = HashSet::new();
    for message in transaction
        .messages
        .iter()
        .filter(|message| message.prefix == FENCE_PREFIX)
    {
        if message.content.len() > MAX_CONTROL_MESSAGE_BYTES {
            log!("synchro WAL fence message exceeded the bounded size");
            return Err(failure("fence_correlation_failed", transaction.commit_lsn));
        }
        let fence: FenceMessage = serde_json::from_slice(&message.content).map_err(|error| {
            log!(
                "synchro WAL fence message did not match the required shape: {}",
                error
            );
            failure("fence_correlation_failed", transaction.commit_lsn)
        })?;
        let expected_ordinal = u64::try_from(fences.len())
            .ok()
            .and_then(|value| value.checked_add(1))
            .ok_or_else(|| failure("fence_correlation_failed", transaction.commit_lsn))?;
        let shape_valid = match fence.registration_kind.as_str() {
            "synced" => {
                fence.table_id.is_some()
                    && fence.old_capture_key.is_none()
                    && fence.new_capture_key.is_none()
            }
            "capture_dependency" => {
                fence.table_id.is_none()
                    && fence.old_record_id.is_none()
                    && fence.new_record_id.is_none()
            }
            _ => false,
        };
        if fence.dml_ordinal != expected_ordinal
            || !shape_valid
            || !ids.insert(fence.fence_id.clone())
            || !ordinals.insert(fence.dml_ordinal)
        {
            log!("synchro WAL fence source ordering was invalid");
            return Err(failure("fence_correlation_failed", transaction.commit_lsn));
        }
        fences.push(fence);
    }
    Ok(fences)
}

fn fence_names_relation(fence: &FenceMessage, relation: &RelationKey) -> bool {
    fence.physical_schema == relation.namespace
        && fence.physical_relation == relation.name
        && fence.physical_relation_oid == relation.oid
}

/// With publish_via_partition_root, pgoutput publishes a partition row change
/// under the partitioned table, but the capture fence runs on the partition.
/// This returns each (partition, partitioned table) pair in which the fence
/// names a current partition of the published relation.
fn partition_fence_relations<'a>(
    client: &SpiClient<'_>,
    pairs: impl Iterator<Item = (&'a FenceMessage, &'a RelationKey)>,
) -> Result<HashSet<(u32, u32)>, String> {
    let input = pairs
        .filter(|(fence, relation)| !fence_names_relation(fence, relation))
        .map(|(fence, relation)| {
            serde_json::json!({
                "fence_oid": i64::from(fence.physical_relation_oid),
                "fence_schema": fence.physical_schema,
                "fence_relation": fence.physical_relation,
                "event_oid": i64::from(relation.oid),
            })
        })
        .collect::<Vec<_>>();
    if input.is_empty() {
        return Ok(HashSet::new());
    }
    let rows = client
        .select(
            "SELECT input.fence_oid, input.event_oid
             FROM jsonb_to_recordset($1::jsonb) AS input(
                 fence_oid bigint, fence_schema text, fence_relation text, event_oid bigint
             )
             JOIN pg_catalog.pg_class partition ON partition.oid = input.fence_oid::oid
             JOIN pg_catalog.pg_namespace namespace ON namespace.oid = partition.relnamespace
             WHERE partition.relispartition
               AND namespace.nspname::text = input.fence_schema
               AND partition.relname::text = input.fence_relation
               AND input.event_oid::oid IN (
                   SELECT ancestor.relid
                   FROM pg_catalog.pg_partition_ancestors(partition.oid) AS ancestor
                   WHERE ancestor.relid <> partition.oid
               )",
            None,
            &[pgrx::JsonB(serde_json::Value::Array(input)).into()],
        )
        .map_err(|_| "loading partition fence relations failed".to_string())?;
    let mut partitions = HashSet::new();
    for row in rows {
        let oid = |name: &str| {
            row.get_by_name::<i64, &str>(name)
                .ok()
                .flatten()
                .and_then(|value| u32::try_from(value).ok())
                .ok_or_else(|| "partition fence relation is invalid".to_string())
        };
        partitions.insert((oid("fence_oid")?, oid("event_oid")?));
    }
    Ok(partitions)
}

fn correlate_events<'a>(
    client: &SpiClient<'_>,
    transaction: &'a WalTransaction,
    registry: &'a [TableRegistration],
    fences: &[FenceMessage],
    fence_target: FenceTarget<'_>,
    event_ordinals: std::ops::Range<u64>,
) -> Result<Vec<ApplicableEvent<'a>>, PoisonFailure> {
    let mut fence_validation_rows = Vec::new();
    let applicable = correlate_event_rows(
        client,
        transaction,
        registry,
        &registration_indexes(registry),
        fences,
        &mut fence_validation_rows,
        event_ordinals,
    )?;
    validate_fence_rows(client, transaction, fence_target, &fence_validation_rows).map_err(
        |_| {
            log!("synchro WAL durable fence correlation failed");
            failure("fence_correlation_failed", transaction.commit_lsn)
        },
    )?;

    Ok(applicable)
}

fn correlate_event_rows<'a>(
    client: &SpiClient<'_>,
    transaction: &'a WalTransaction,
    registry: &'a [TableRegistration],
    relation_indexes: &HashMap<&str, usize>,
    fences: &[FenceMessage],
    fence_validation_rows: &mut Vec<serde_json::Value>,
    event_ordinals: std::ops::Range<u64>,
) -> Result<Vec<ApplicableEvent<'a>>, PoisonFailure> {
    let mut applicable = Vec::new();
    let mut applicable_events = Vec::new();
    for event in transaction
        .events
        .iter()
        .filter(|event| event_ordinals.contains(&event.event_ordinal))
    {
        if let Some(registration) = find_registration(registry, &event.relation) {
            applicable_events.push((event, registration));
        }
    }
    let applicable_fences: Vec<&FenceMessage> = fences
        .iter()
        .filter(|fence| relation_indexes.contains_key(fence.relation_id.as_str()))
        .collect();
    if applicable_events.len() != applicable_fences.len() {
        log!(
            "synchro WAL fence count did not match registered source events: events={}, fences={}",
            applicable_events.len(),
            applicable_fences.len()
        );
        return Err(failure("fence_correlation_failed", transaction.commit_lsn));
    }

    let mut pending_capture_keys = Vec::new();
    for (event, registration) in &applicable_events {
        if !registration.is_capture_dependency() {
            continue;
        }
        let registration_index = relation_indexes
            .get(registration.relation_id.as_str())
            .copied()
            .ok_or_else(|| failure("validation_failed", transaction.commit_lsn))?;
        if let Some(image) = event.before.as_ref() {
            pending_capture_keys.push(PendingCaptureKey {
                event_ordinal: event.event_ordinal,
                before: true,
                registration_index,
                raw: capture_dependency_key_raw(registration, image)
                    .map_err(|_| failure("validation_failed", transaction.commit_lsn))?,
            });
        }
        if let Some(image) = event.after.as_ref() {
            pending_capture_keys.push(PendingCaptureKey {
                event_ordinal: event.event_ordinal,
                before: false,
                registration_index,
                raw: capture_dependency_key_raw(registration, image)
                    .map_err(|_| failure("validation_failed", transaction.commit_lsn))?,
            });
        }
    }
    let capture_keys =
        convert_capture_dependency_key_batches(client, registry, &pending_capture_keys)
            .map_err(|_| failure("validation_failed", transaction.commit_lsn))?;

    let mut event_keys = Vec::with_capacity(applicable_events.len());
    let mut event_identities = Vec::with_capacity(applicable_events.len());
    for &(event, registration) in &applicable_events {
        let (old_record_id, new_record_id, old_capture_key, new_capture_key) =
            if registration.is_synced() {
                let old_record_id = event
                    .before
                    .as_ref()
                    .map(|image| registered_id(image, &registration.pk_column))
                    .transpose()
                    .map_err(|_| failure("validation_failed", transaction.commit_lsn))?;
                let new_record_id = event
                    .after
                    .as_ref()
                    .map(|image| registered_id(image, &registration.pk_column))
                    .transpose()
                    .map_err(|_| failure("validation_failed", transaction.commit_lsn))?;
                let old_record_id =
                    if event.operation == ChangeOperation::Update && old_record_id.is_none() {
                        new_record_id.clone()
                    } else {
                        old_record_id
                    };
                (old_record_id, new_record_id, None, None)
            } else {
                let old_capture_key = event
                    .before
                    .as_ref()
                    .map(|_| {
                        capture_keys
                            .get(&(event.event_ordinal, true))
                            .cloned()
                            .ok_or_else(|| "capture dependency key is missing".to_string())
                    })
                    .transpose()
                    .map_err(|_| failure("validation_failed", transaction.commit_lsn))?;
                let new_capture_key = event
                    .after
                    .as_ref()
                    .map(|_| {
                        capture_keys
                            .get(&(event.event_ordinal, false))
                            .cloned()
                            .ok_or_else(|| "capture dependency key is missing".to_string())
                    })
                    .transpose()
                    .map_err(|_| failure("validation_failed", transaction.commit_lsn))?;
                let old_capture_key =
                    if event.operation == ChangeOperation::Update && old_capture_key.is_none() {
                        new_capture_key.clone()
                    } else {
                        old_capture_key
                    };
                (None, None, old_capture_key, new_capture_key)
            };
        let identity_key = if registration.is_synced() {
            new_record_id.clone().or_else(|| old_record_id.clone())
        } else {
            new_capture_key
                .as_ref()
                .or(old_capture_key.as_ref())
                .map(capture_key_identity)
                .transpose()
                .map_err(|_| failure("validation_failed", transaction.commit_lsn))?
        };
        let identity_key =
            identity_key.ok_or_else(|| failure("validation_failed", transaction.commit_lsn))?;
        event_identities.push((registration.relation_id.as_str(), identity_key));
        event_keys.push((
            old_record_id,
            new_record_id,
            old_capture_key,
            new_capture_key,
        ));
    }
    let fence_identities = applicable_fences
        .iter()
        .map(|fence| {
            let identity_key = match fence.registration_kind.as_str() {
                "synced" => fence
                    .new_record_id
                    .clone()
                    .or_else(|| fence.old_record_id.clone()),
                "capture_dependency" => fence
                    .new_capture_key
                    .as_ref()
                    .or(fence.old_capture_key.as_ref())
                    .map(capture_key_identity)
                    .transpose()
                    .map_err(|_| failure("fence_correlation_failed", transaction.commit_lsn))?,
                _ => None,
            };
            identity_key
                .map(|identity_key| (fence.relation_id.as_str(), identity_key))
                .ok_or_else(|| failure("fence_correlation_failed", transaction.commit_lsn))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let Some(fence_indexes) = pair_fences_by_row_identity(&event_identities, &fence_identities)
    else {
        log!("synchro WAL fence row identity correlation failed");
        return Err(failure("fence_correlation_failed", transaction.commit_lsn));
    };
    let partition_fences = partition_fence_relations(
        client,
        applicable_events
            .iter()
            .zip(&fence_indexes)
            .map(|((event, _), fence_index)| (applicable_fences[*fence_index], &event.relation)),
    )
    .map_err(|_| failure("fence_correlation_failed", transaction.commit_lsn))?;

    for (((event, registration), keys), fence_index) in applicable_events
        .into_iter()
        .zip(event_keys)
        .zip(fence_indexes)
    {
        let (old_record_id, new_record_id, old_capture_key, new_capture_key) = keys;
        let fence = applicable_fences[fence_index];
        let operation_name = operation_name(event.operation);
        if fence.relation_id != registration.relation_id
            || fence.registration_kind != registration.registration_kind.as_str()
            || fence.table_id.as_deref()
                != registration
                    .is_synced()
                    .then_some(registration.table_id.as_str())
            || !(fence_names_relation(fence, &event.relation)
                || partition_fences.contains(&(fence.physical_relation_oid, event.relation.oid)))
            || fence.operation != operation_name
            || fence.old_record_id != old_record_id
            || fence.new_record_id != new_record_id
            || fence.old_capture_key != old_capture_key
            || fence.new_capture_key != new_capture_key
        {
            log!(
                "synchro WAL fence metadata correlation failed at source ordinal {}",
                event.event_ordinal
            );
            return Err(failure("fence_correlation_failed", transaction.commit_lsn));
        }
        fence_validation_rows.push(serde_json::json!({
            "fence_id": fence.fence_id,
            "source_xid": transaction.xid,
            "dml_ordinal": fence.dml_ordinal,
            "relation_id": fence.relation_id,
            "registration_kind": fence.registration_kind,
            "table_id": fence.table_id,
            "physical_schema": fence.physical_schema,
            "physical_relation": fence.physical_relation,
            "physical_relation_oid": i64::from(fence.physical_relation_oid),
            "operation": fence.operation,
            "old_record_id": fence.old_record_id,
            "new_record_id": fence.new_record_id,
            "old_capture_key": fence.old_capture_key,
            "new_capture_key": fence.new_capture_key,
            "row_version": fence.row_version,
            "event_ordinal": i64::try_from(event.event_ordinal)
                .map_err(|_| failure("fence_correlation_failed", transaction.commit_lsn))?,
        }));

        let mut operation = event.operation;
        let mut record_id = if registration.is_synced() {
            new_record_id
                .clone()
                .or_else(|| old_record_id.clone())
                .ok_or_else(|| failure("validation_failed", transaction.commit_lsn))?
        } else {
            serde_json::to_string(
                new_capture_key
                    .as_ref()
                    .or(old_capture_key.as_ref())
                    .ok_or_else(|| failure("validation_failed", transaction.commit_lsn))?,
            )
            .map_err(|_| failure("validation_failed", transaction.commit_lsn))?
        };
        if registration.is_synced()
            && event.operation == ChangeOperation::Update
            && registration.has_deleted_at
        {
            let after_deleted = event
                .after
                .as_ref()
                .and_then(|image| image.get(&registration.deleted_at_col))
                .is_some_and(|value| !matches!(value, TupleValue::Null));
            if after_deleted {
                operation = ChangeOperation::Delete;
                record_id = old_record_id
                    .clone()
                    .or_else(|| new_record_id.clone())
                    .ok_or_else(|| failure("validation_failed", transaction.commit_lsn))?;
            }
        }
        applicable.push(ApplicableEvent {
            commit_lsn: transaction.commit_lsn,
            event,
            registration,
            operation,
            operation_name,
            record_id,
            old_capture_key,
            new_capture_key,
            row_version: fence.row_version.clone(),
            fence_id: fence.fence_id.clone(),
        });
    }

    Ok(applicable)
}

/// Pairs the k-th registered row event of a row identity with the k-th fence of
/// the same identity in `dml_ordinal` order. Returns the fence index of each event.
fn pair_fences_by_row_identity(
    event_identities: &[(&str, String)],
    fence_identities: &[(&str, String)],
) -> Option<Vec<usize>> {
    let mut unpaired = HashMap::<&(&str, String), Vec<usize>>::new();
    // Reverse insertion makes `pop` return the lowest unpaired fence index.
    for (index, identity) in fence_identities.iter().enumerate().rev() {
        unpaired.entry(identity).or_default().push(index);
    }
    let pairs = event_identities
        .iter()
        .map(|identity| unpaired.get_mut(identity)?.pop())
        .collect::<Option<Vec<_>>>()?;
    unpaired.values().all(Vec::is_empty).then_some(pairs)
}

fn validate_fence_rows(
    client: &SpiClient<'_>,
    transaction: &WalTransaction,
    target: FenceTarget<'_>,
    rows: &[serde_json::Value],
) -> Result<(), String> {
    if rows.is_empty() {
        return Ok(());
    }
    let coverage_predicate = match target {
        FenceTarget::Active => "fence.coverage = 'pending'",
        FenceTarget::Candidate { .. } => {
            "(
                    (fence.coverage = 'materialized'
                     AND fence.stream_generation = $2
                     AND fence.commit_lsn = $3::pg_lsn
                     AND fence.event_ordinal = input.event_ordinal)
                    OR
                    (fence.coverage = 'pending'
                     AND EXISTS (
                         SELECT 1 FROM synchro.sync_registry target_registry
                         WHERE target_registry.registry_generation = $5
                            AND target_registry.relation_id = fence.relation_id
                     )
                     AND NOT EXISTS (
                         SELECT 1 FROM synchro.sync_registry source_registry
                         WHERE source_registry.registry_generation = $4
                            AND source_registry.relation_id = fence.relation_id
                     ))
                  )"
        }
    };
    let query = format!(
        "WITH input AS (
             SELECT fence_id, dml_ordinal, relation_id, registration_kind, table_id,
                    physical_schema, physical_relation, physical_relation_oid, operation,
                    old_record_id, new_record_id, old_capture_key, new_capture_key,
                    row_version, event_ordinal, source_xid
             FROM jsonb_to_recordset($1::jsonb) AS input(
                 fence_id text, dml_ordinal bigint, relation_id text,
                 registration_kind text, table_id text, physical_schema text,
                 physical_relation text, physical_relation_oid bigint, operation text,
                 old_record_id text, new_record_id text, old_capture_key jsonb,
                 new_capture_key jsonb, row_version text, event_ordinal bigint, source_xid bigint
             )
         )
         SELECT count(*)::bigint AS count
         FROM input
         JOIN synchro.sync_write_fences fence
           ON fence.fence_id = input.fence_id::uuid
          AND fence.dml_ordinal = input.dml_ordinal
          AND fence.relation_id = input.relation_id::uuid
          AND fence.registration_kind = input.registration_kind
          AND fence.table_id::text IS NOT DISTINCT FROM input.table_id
          AND fence.physical_schema = input.physical_schema
          AND fence.physical_relation = input.physical_relation
          AND fence.physical_relation_oid = input.physical_relation_oid::oid
          AND fence.operation = input.operation
          AND fence.old_record_id IS NOT DISTINCT FROM input.old_record_id
          AND fence.new_record_id IS NOT DISTINCT FROM input.new_record_id
          AND fence.old_capture_key IS NOT DISTINCT FROM input.old_capture_key
          AND fence.new_capture_key IS NOT DISTINCT FROM input.new_capture_key
          AND fence.row_version = input.row_version::uuid
          AND (fence.transaction_xid::text::numeric % 4294967296) = input.source_xid
          AND {coverage_predicate}"
    );
    let commit_lsn = format_lsn(transaction.commit_lsn);
    for batch in rows.chunks(JSONB_BATCH_SIZE) {
        let mut values = vec![pgrx::JsonB(serde_json::Value::Array(batch.to_vec())).into()];
        if let FenceTarget::Candidate {
            source_stream_generation,
            source_registry_generation,
            target_registry_generation,
        } = target
        {
            values.extend([
                source_stream_generation.into(),
                commit_lsn.as_str().into(),
                source_registry_generation.into(),
                target_registry_generation.into(),
            ]);
        }
        let count = client
            .select(&query, None, &values)
            .map_err(|_| "loading fence failed".to_string())?
            .first()
            .get_by_name::<i64, &str>("count")
            .map_err(|_| "loading fence failed".to_string())?
            .unwrap_or(0);
        if count != i64::try_from(batch.len()).map_err(|_| "fence batch is invalid".to_string())? {
            return Err("fence correlation failed".to_string());
        }
    }
    Ok(())
}

fn registration_indexes(registry: &[TableRegistration]) -> HashMap<&str, usize> {
    registry
        .iter()
        .enumerate()
        .map(|(index, registration)| (registration.relation_id.as_str(), index))
        .collect()
}

fn captured_row_from_spi(row: &SpiHeapTupleData<'_>) -> Result<CapturedRow, String> {
    let row_data = row
        .get_by_name::<pgrx::JsonB, &str>("row_data")
        .map_err(|_| "reading captured row failed".to_string())?
        .ok_or_else(|| "captured row data is missing".to_string())?
        .0;
    let row_version = row
        .get_by_name::<String, &str>("row_version")
        .map_err(|_| "reading captured row failed".to_string())?
        .ok_or_else(|| "captured row version is missing".to_string())?;
    let digest = row
        .get_by_name::<Vec<u8>, &str>("checksum")
        .map_err(|_| "reading captured row failed".to_string())?
        .ok_or_else(|| "captured row digest is missing".to_string())?
        .try_into()
        .map(synchro_core::checksum::Sha256Digest::from_bytes)
        .map_err(|_| "captured row digest must contain exactly 32 octets".to_string())?;
    let deleted = row
        .get_by_name::<bool, &str>("deleted")
        .map_err(|_| "reading captured row failed".to_string())?
        .ok_or_else(|| "captured row deletion state is missing".to_string())?;
    let registry_generation = row
        .get_by_name::<i64, &str>("registry_generation")
        .map_err(|_| "reading captured row registry generation failed".to_string())?
        .ok_or_else(|| "captured row registry generation is missing".to_string())?;
    if registry_generation <= 0 {
        return Err("captured row registry generation is invalid".to_string());
    }
    Ok(CapturedRow {
        row_data,
        row_version,
        digest,
        deleted,
        registry_generation,
    })
}

fn load_captured_rows_batch(
    client: &SpiClient<'_>,
    target: ProjectionTarget<'_>,
    inputs: &[(usize, String)],
    registry: &[TableRegistration],
) -> Result<HashMap<(usize, String), CapturedRow>, String> {
    let mut loaded = HashMap::new();
    if inputs.is_empty() {
        return Ok(loaded);
    }
    let relation_indexes = registration_indexes(registry);
    for batch in inputs.chunks(JSONB_BATCH_SIZE) {
        let input = batch
            .iter()
            .map(|(index, record_id)| {
                serde_json::json!({
                    "relation_id": registry[*index].relation_id.as_str(),
                    "record_id": record_id,
                })
            })
            .collect::<Vec<_>>();
        let rows = match target {
            ProjectionTarget::Active { .. } => client.select(
                "WITH input AS (
                     SELECT relation_id, record_id
                     FROM jsonb_to_recordset($1::jsonb) AS input(
                         relation_id text, record_id text
                     )
                 )
                 SELECT input.relation_id, input.record_id, captured.row_data,
                        captured.row_version::text AS row_version, captured.checksum,
                        captured.deleted, captured.registry_generation
                 FROM input
                 JOIN synchro.sync_captured_rows captured
                   ON captured.relation_id = input.relation_id::uuid
                  AND captured.record_id = input.record_id",
                None,
                &[pgrx::JsonB(serde_json::Value::Array(input)).into()],
            ),
            ProjectionTarget::Candidate { bootstrap_id, .. } => client.select(
                "WITH input AS (
                     SELECT relation_id, record_id
                     FROM jsonb_to_recordset($1::jsonb) AS input(
                         relation_id text, record_id text
                     )
                 )
                 SELECT input.relation_id, input.record_id, captured.row_data,
                        captured.row_version::text AS row_version, captured.checksum,
                        captured.deleted, captured.registry_generation
                 FROM input
                 JOIN synchro.sync_stream_reset_captured_rows captured
                   ON captured.reset_id = $2::uuid
                  AND captured.relation_id = input.relation_id::uuid
                  AND captured.record_id = input.record_id",
                None,
                &[
                    pgrx::JsonB(serde_json::Value::Array(input)).into(),
                    bootstrap_id.into(),
                ],
            ),
        }
        .map_err(|_| "loading captured row batch failed".to_string())?;
        for row in rows {
            let relation_id = optional_text(&row, "relation_id")?
                .ok_or_else(|| "captured row relation identity is missing".to_string())?;
            let record_id = optional_text(&row, "record_id")?
                .ok_or_else(|| "captured row identity is missing".to_string())?;
            let registration_index = relation_indexes
                .get(relation_id.as_str())
                .copied()
                .ok_or_else(|| "captured row relation is unavailable".to_string())?;
            if loaded
                .insert(
                    (registration_index, record_id),
                    captured_row_from_spi(&row)?,
                )
                .is_some()
            {
                return Err("duplicate captured row identity".to_string());
            }
        }
    }
    Ok(loaded)
}

fn capture_key_identity(value: &serde_json::Value) -> Result<String, String> {
    serde_json::to_string(value).map_err(|_| "encoding capture dependency key failed".to_string())
}

fn load_capture_dependency_rows_batch(
    client: &SpiClient<'_>,
    target: ProjectionTarget<'_>,
    inputs: &[(usize, serde_json::Value)],
    registry: &[TableRegistration],
) -> Result<HashMap<(usize, String), CaptureDependencyRow>, String> {
    let mut loaded = HashMap::new();
    if inputs.is_empty() {
        return Ok(loaded);
    }
    let relation_indexes = registration_indexes(registry);
    for batch in inputs.chunks(JSONB_BATCH_SIZE) {
        let input = batch
            .iter()
            .map(|(index, capture_key)| {
                serde_json::json!({
                    "relation_id": registry[*index].relation_id.as_str(),
                    "capture_key": capture_key,
                })
            })
            .collect::<Vec<_>>();
        let rows = match target {
            ProjectionTarget::Active { .. } => client.select(
                "WITH input AS (
                     SELECT relation_id, capture_key
                     FROM jsonb_to_recordset($1::jsonb) AS input(
                         relation_id text, capture_key jsonb
                     )
                 )
                 SELECT input.relation_id, captured.capture_key, captured.row_data
                 FROM input
                 JOIN synchro.sync_capture_dependency_rows captured
                   ON captured.relation_id = input.relation_id::uuid
                  AND captured.capture_key = input.capture_key
                  AND NOT captured.deleted",
                None,
                &[pgrx::JsonB(serde_json::Value::Array(input)).into()],
            ),
            ProjectionTarget::Candidate { bootstrap_id, .. } => client.select(
                "WITH input AS (
                     SELECT relation_id, capture_key
                     FROM jsonb_to_recordset($1::jsonb) AS input(
                         relation_id text, capture_key jsonb
                     )
                 )
                 SELECT input.relation_id, captured.capture_key, captured.row_data
                 FROM input
                 JOIN synchro.sync_stream_reset_capture_dependency_rows captured
                   ON captured.reset_id = $2::uuid
                  AND captured.relation_id = input.relation_id::uuid
                  AND captured.capture_key = input.capture_key
                  AND NOT captured.deleted",
                None,
                &[
                    pgrx::JsonB(serde_json::Value::Array(input)).into(),
                    bootstrap_id.into(),
                ],
            ),
        }
        .map_err(|_| "loading capture dependency row batch failed".to_string())?;
        for row in rows {
            let relation_id = optional_text(&row, "relation_id")?
                .ok_or_else(|| "capture dependency relation identity is missing".to_string())?;
            let registration_index = relation_indexes
                .get(relation_id.as_str())
                .copied()
                .ok_or_else(|| "capture dependency relation is unavailable".to_string())?;
            let capture_key = row
                .get_by_name::<pgrx::JsonB, &str>("capture_key")
                .map_err(|_| "reading capture dependency key failed".to_string())?
                .ok_or_else(|| "capture dependency key is missing".to_string())?
                .0;
            let row_data = row
                .get_by_name::<pgrx::JsonB, &str>("row_data")
                .map_err(|_| "reading capture dependency row failed".to_string())?
                .ok_or_else(|| "capture dependency row is missing".to_string())?
                .0;
            loaded.insert(
                (registration_index, capture_key_identity(&capture_key)?),
                CaptureDependencyRow {
                    capture_key,
                    row_data,
                },
            );
        }
    }
    Ok(loaded)
}

fn synced_canonical_state(
    registration: &TableRegistration,
    captured: &CapturedRow,
) -> Result<serde_json::Map<String, serde_json::Value>, String> {
    let row_data = captured
        .row_data
        .as_object()
        .ok_or_else(|| "captured row data is not an object".to_string())?;
    let mut canonical = serde_json::Map::new();
    for field in &registration.fields {
        let value = row_data
            .get(&field.field_id)
            .cloned()
            .ok_or_else(|| format!("captured row omits synced field {}", field.field_id))?;
        canonical.insert(field.field_id.clone(), value);
    }
    Ok(canonical)
}

fn capture_dependency_raw_state(
    registration: &TableRegistration,
    captured: &CaptureDependencyRow,
) -> Result<serde_json::Map<String, serde_json::Value>, String> {
    let row_data = captured
        .row_data
        .as_object()
        .ok_or_else(|| "capture dependency row is not an object".to_string())?;
    let mut raw = serde_json::Map::new();
    for field in &registration.capture_fields {
        let value = row_data
            .get(&field.physical_column)
            .cloned()
            .ok_or_else(|| {
                format!(
                    "captured capture dependency row omits column {}",
                    field.physical_column
                )
            })?;
        raw.insert(field.physical_column.clone(), value);
    }
    Ok(raw)
}

struct SyncedAfterState {
    raw_by_column: serde_json::Map<String, serde_json::Value>,
    canonical_by_field: serde_json::Map<String, serde_json::Value>,
}

fn synced_after_state(
    registration: &TableRegistration,
    image: &TupleImage,
    prior: Option<&SyncedFoldState>,
) -> Result<SyncedAfterState, String> {
    let mut raw_by_column = serde_json::Map::new();
    let mut canonical_by_field = serde_json::Map::new();
    for field in &registration.fields {
        let column = &field.physical_column;
        let value = image
            .get(column)
            .ok_or_else(|| format!("source after image omits synced column {column}"))?;
        match value {
            TupleValue::Null => {
                if field.native_json {
                    canonical_by_field.insert(field.field_id.clone(), serde_json::Value::Null);
                } else {
                    raw_by_column.insert(column.clone(), serde_json::Value::Null);
                }
            }
            TupleValue::Text(bytes) => {
                let text = std::str::from_utf8(bytes)
                    .map_err(|_| format!("synced column {column} has invalid text"))?
                    .to_string();
                if field.native_json {
                    canonical_by_field
                        .insert(field.field_id.clone(), serde_json::Value::String(text));
                } else {
                    raw_by_column.insert(column.clone(), serde_json::Value::String(text));
                }
            }
            TupleValue::Binary(_) => {
                return Err(format!(
                    "synced column {column} uses unsupported binary output"
                ));
            }
            TupleValue::Unchanged => {
                if let Some(raw_value) = prior.and_then(|state| state.raw_by_column.get(column)) {
                    raw_by_column.insert(column.clone(), raw_value.clone());
                } else if let Some(canonical_value) =
                    prior.and_then(|state| state.canonical_by_field.get(&field.field_id))
                {
                    canonical_by_field.insert(field.field_id.clone(), canonical_value.clone());
                } else {
                    return Err(format!(
                        "unchanged synced column {column} has no prior value"
                    ));
                }
            }
        }
    }
    Ok(SyncedAfterState {
        raw_by_column,
        canonical_by_field,
    })
}

fn capture_dependency_after_raw(
    registration: &TableRegistration,
    image: &TupleImage,
    prior: Option<&serde_json::Map<String, serde_json::Value>>,
) -> Result<serde_json::Value, String> {
    let mut raw = serde_json::Map::new();
    for field in &registration.capture_fields {
        let column = &field.physical_column;
        let value = image
            .get(column)
            .ok_or_else(|| format!("capture dependency image omits column {column}"))?;
        let value = match value {
            TupleValue::Null => serde_json::Value::Null,
            TupleValue::Text(bytes) => serde_json::Value::String(
                std::str::from_utf8(bytes)
                    .map_err(|_| format!("capture dependency column {column} has invalid text"))?
                    .to_string(),
            ),
            TupleValue::Binary(_) => {
                return Err(format!(
                    "capture dependency column {column} uses unsupported binary output"
                ));
            }
            TupleValue::Unchanged => prior
                .and_then(|prior| prior.get(column))
                .cloned()
                .ok_or_else(|| {
                    format!("unchanged capture dependency column {column} has no prior value")
                })?,
        };
        raw.insert(column.clone(), value);
    }
    Ok(serde_json::Value::Object(raw))
}

fn capture_dependency_key_raw(
    registration: &TableRegistration,
    image: &TupleImage,
) -> Result<serde_json::Value, String> {
    let mut raw = serde_json::Map::new();
    for column in &registration.capture_key_columns {
        let value = image
            .get(column)
            .ok_or_else(|| format!("capture dependency image omits column {column}"))?;
        let value = match value {
            TupleValue::Null => serde_json::Value::Null,
            TupleValue::Text(bytes) => serde_json::Value::String(
                std::str::from_utf8(bytes)
                    .map_err(|_| format!("capture dependency column {column} has invalid text"))?
                    .to_string(),
            ),
            TupleValue::Binary(_) => {
                return Err(format!(
                    "capture dependency column {column} uses unsupported binary output"
                ));
            }
            TupleValue::Unchanged => {
                return Err(format!(
                    "unchanged capture dependency column {column} has no prior value"
                ));
            }
        };
        raw.insert(column.clone(), value);
    }
    Ok(serde_json::Value::Object(raw))
}

struct PendingCaptureKey {
    event_ordinal: u64,
    before: bool,
    registration_index: usize,
    raw: serde_json::Value,
}

fn convert_capture_dependency_key_batches(
    client: &SpiClient<'_>,
    registry: &[TableRegistration],
    pending: &[PendingCaptureKey],
) -> Result<HashMap<(u64, bool), serde_json::Value>, String> {
    let mut by_registration = HashMap::<usize, Vec<usize>>::new();
    for (index, item) in pending.iter().enumerate() {
        by_registration
            .entry(item.registration_index)
            .or_default()
            .push(index);
    }
    let mut keys = HashMap::new();
    for (registration_index, indexes) in by_registration {
        let registration = &registry[registration_index];
        let relation = crate::registry::qualified_relation_name(
            &registration.physical_schema,
            &registration.physical_relation,
        );
        let query = format!(
            "SELECT input.item_index, to_jsonb(projected) AS row_data
             FROM unnest($1::bigint[], $2::jsonb[]) AS input(item_index, raw)
             CROSS JOIN LATERAL jsonb_populate_record(NULL::{relation}, input.raw) AS projected
             ORDER BY input.item_index"
        );
        for batch in jsonb_batches(&indexes, JSONB_BATCH_SIZE, |index| &pending[*index].raw)? {
            let item_indexes = batch
                .iter()
                .map(|index| {
                    i64::try_from(*index).map_err(|_| "capture key index is invalid".to_string())
                })
                .collect::<Result<Vec<_>, _>>()?;
            let payloads = batch
                .iter()
                .map(|index| pgrx::JsonB(pending[*index].raw.clone()))
                .collect::<Vec<_>>();
            let rows = client
                .select(&query, None, &[item_indexes.into(), payloads.into()])
                .map_err(|_| "canonicalizing capture dependency key batch failed".to_string())?;
            if rows.len() != batch.len() {
                return Err("canonical capture dependency key batch count differs".to_string());
            }
            for row in rows {
                let index = row
                    .get_by_name::<i64, &str>("item_index")
                    .map_err(|_| "reading canonical capture dependency key failed".to_string())?
                    .and_then(|value| usize::try_from(value).ok())
                    .ok_or_else(|| {
                        "canonical capture dependency key index is invalid".to_string()
                    })?;
                let item = pending.get(index).ok_or_else(|| {
                    "canonical capture dependency key index is unavailable".to_string()
                })?;
                let mut key = row
                    .get_by_name::<pgrx::JsonB, &str>("row_data")
                    .map_err(|_| "reading canonical capture dependency key failed".to_string())?
                    .ok_or_else(|| "canonical capture dependency key is missing".to_string())?
                    .0;
                let object = key
                    .as_object_mut()
                    .ok_or_else(|| "canonical capture dependency key is invalid".to_string())?;
                object.retain(|column, _| {
                    registration
                        .capture_key_columns
                        .iter()
                        .any(|candidate| candidate == column)
                });
                if object.len() != registration.capture_key_columns.len() || object.is_empty() {
                    return Err("capture dependency key is invalid".to_string());
                }
                if keys
                    .insert((item.event_ordinal, item.before), key)
                    .is_some()
                {
                    return Err("canonical capture dependency key is duplicated".to_string());
                }
            }
        }
    }
    if keys.len() != pending.len() {
        return Err("canonical capture dependency key batch is incomplete".to_string());
    }
    Ok(keys)
}

fn load_schema_hashes(
    client: &SpiClient<'_>,
    events: &[ApplicableEvent<'_>],
) -> Result<HashMap<i64, SchemaHash>, String> {
    let mut hashes = HashMap::new();
    for event in events.iter().filter(|event| event.registration.is_synced()) {
        let generation = event.registration.registry_generation;
        if let std::collections::hash_map::Entry::Vacant(entry) = hashes.entry(generation) {
            entry.insert(schema_hash_for_generation(client, generation)?);
        }
    }
    Ok(hashes)
}

fn convert_synced_after_batches(
    client: &SpiClient<'_>,
    registry: &[TableRegistration],
    events: &[ApplicableEvent<'_>],
    pending: &[PendingSyncedAfter],
    schema_hashes: &HashMap<i64, SchemaHash>,
) -> Result<Vec<CapturedRow>, String> {
    let mut by_registration = HashMap::<usize, Vec<usize>>::new();
    for (index, item) in pending.iter().enumerate() {
        by_registration
            .entry(item.registration_index)
            .or_default()
            .push(index);
    }
    let mut result = (0..pending.len())
        .map(|_| None)
        .collect::<Vec<Option<CapturedRow>>>();
    for (registration_index, indexes) in by_registration {
        let registration = &registry[registration_index];
        let relation = crate::registry::qualified_relation_name(
            &registration.physical_schema,
            &registration.physical_relation,
        );
        let query = format!(
            "SELECT input.item_index, {} AS row_data
             FROM unnest($1::bigint[], $2::jsonb[]) AS input(item_index, raw)
             CROSS JOIN LATERAL jsonb_populate_record(NULL::{relation}, input.raw) AS projected
             ORDER BY input.item_index",
            crate::pull::synced_row_projection_sql(registration, "projected"),
        );
        for batch in jsonb_batches(&indexes, JSONB_BATCH_SIZE, |index| &pending[*index].raw)? {
            let item_indexes = batch
                .iter()
                .map(|index| {
                    i64::try_from(*index).map_err(|_| "captured row index is invalid".to_string())
                })
                .collect::<Result<Vec<_>, _>>()?;
            let payloads = batch
                .iter()
                .map(|index| pgrx::JsonB(pending[*index].raw.clone()))
                .collect::<Vec<_>>();
            let rows = client
                .select(&query, None, &[item_indexes.into(), payloads.into()])
                .map_err(|_| "canonicalizing captured row batch failed".to_string())?;
            if rows.len() != batch.len() {
                return Err("canonical captured row batch count differs".to_string());
            }
            for row in rows {
                let index = row
                    .get_by_name::<i64, &str>("item_index")
                    .map_err(|_| "reading canonical captured row batch failed".to_string())?
                    .and_then(|value| usize::try_from(value).ok())
                    .ok_or_else(|| "canonical captured row batch index is invalid".to_string())?;
                let pending_item = pending.get(index).ok_or_else(|| {
                    "canonical captured row batch index is unavailable".to_string()
                })?;
                let mut row_data = row
                    .get_by_name::<pgrx::JsonB, &str>("row_data")
                    .map_err(|_| "reading canonical captured row failed".to_string())?
                    .ok_or_else(|| "canonical captured row is missing".to_string())?
                    .0;
                let row_object = row_data
                    .as_object_mut()
                    .ok_or_else(|| "canonical captured row is not an object".to_string())?;
                row_object.extend(pending_item.canonical_overlay.clone());
                crate::pull::canonicalize_synced_row_data(registration, &mut row_data)?;
                let event = events
                    .get(pending_item.event_index)
                    .ok_or_else(|| "canonical captured row event is unavailable".to_string())?;
                let deleted = if registration.has_deleted_at {
                    captured_row_deleted(
                        &registration.fields,
                        &registration.deleted_at_col,
                        &row_data,
                    )?
                } else {
                    false
                };
                let schema_hash = schema_hashes
                    .get(&registration.registry_generation)
                    .cloned()
                    .ok_or_else(|| "immutable schema hash is missing".to_string())?;
                let digest = synced_row_digest_with_schema_hash(
                    registration,
                    &row_data,
                    &event.record_id,
                    &event.row_version,
                    schema_hash,
                )?;
                if result[index].is_some() {
                    return Err(
                        "canonical captured row batch contains a duplicate index".to_string()
                    );
                }
                result[index] = Some(CapturedRow {
                    row_data,
                    row_version: event.row_version.clone(),
                    digest,
                    deleted,
                    registry_generation: registration.registry_generation,
                });
            }
        }
    }
    result
        .into_iter()
        .collect::<Option<Vec<_>>>()
        .ok_or_else(|| "canonical captured row batch is incomplete".to_string())
}

fn convert_capture_after_batches(
    client: &SpiClient<'_>,
    registry: &[TableRegistration],
    pending: &[PendingCaptureAfter],
) -> Result<Vec<CaptureDependencyRow>, String> {
    let mut by_registration = HashMap::<usize, Vec<usize>>::new();
    for (index, item) in pending.iter().enumerate() {
        by_registration
            .entry(item.registration_index)
            .or_default()
            .push(index);
    }
    let mut result = (0..pending.len())
        .map(|_| None)
        .collect::<Vec<Option<CaptureDependencyRow>>>();
    for (registration_index, indexes) in by_registration {
        let registration = &registry[registration_index];
        let relation = crate::registry::qualified_relation_name(
            &registration.physical_schema,
            &registration.physical_relation,
        );
        let query = format!(
            "SELECT input.item_index, to_jsonb(projected) AS row_data
             FROM unnest($1::bigint[], $2::jsonb[]) AS input(item_index, raw)
             CROSS JOIN LATERAL jsonb_populate_record(NULL::{relation}, input.raw) AS projected
             ORDER BY input.item_index"
        );
        for batch in jsonb_batches(&indexes, JSONB_BATCH_SIZE, |index| &pending[*index].raw)? {
            let item_indexes = batch
                .iter()
                .map(|index| {
                    i64::try_from(*index).map_err(|_| "capture row index is invalid".to_string())
                })
                .collect::<Result<Vec<_>, _>>()?;
            let payloads = batch
                .iter()
                .map(|index| pgrx::JsonB(pending[*index].raw.clone()))
                .collect::<Vec<_>>();
            let rows = client
                .select(&query, None, &[item_indexes.into(), payloads.into()])
                .map_err(|_| "canonicalizing capture dependency row batch failed".to_string())?;
            if rows.len() != batch.len() {
                return Err("canonical capture dependency row batch count differs".to_string());
            }
            for row in rows {
                let index = row
                    .get_by_name::<i64, &str>("item_index")
                    .map_err(|_| "reading canonical capture dependency batch failed".to_string())?
                    .and_then(|value| usize::try_from(value).ok())
                    .ok_or_else(|| {
                        "canonical capture dependency batch index is invalid".to_string()
                    })?;
                let mut row_data = row
                    .get_by_name::<pgrx::JsonB, &str>("row_data")
                    .map_err(|_| "reading canonical capture dependency row failed".to_string())?
                    .ok_or_else(|| "canonical capture dependency row is missing".to_string())?
                    .0;
                let object = row_data
                    .as_object_mut()
                    .ok_or_else(|| "canonical capture dependency row is invalid".to_string())?;
                object.retain(|column, _| {
                    registration
                        .capture_fields
                        .iter()
                        .any(|field| field.physical_column.as_str() == column)
                });
                if object.len() != registration.capture_fields.len() {
                    return Err("canonical capture dependency projection is incomplete".to_string());
                }
                if result[index].is_some() {
                    return Err(
                        "canonical capture dependency batch contains a duplicate index".to_string(),
                    );
                }
                result[index] = Some(CaptureDependencyRow {
                    capture_key: pending
                        .get(index)
                        .ok_or_else(|| {
                            "canonical capture dependency batch index is unavailable".to_string()
                        })?
                        .capture_key
                        .clone(),
                    row_data,
                });
            }
        }
    }
    result
        .into_iter()
        .collect::<Option<Vec<_>>>()
        .ok_or_else(|| "canonical capture dependency batch is incomplete".to_string())
}

fn resolved_synced_row(row: &SyncedRowRef, pending: &[CapturedRow]) -> Result<CapturedRow, String> {
    match row {
        SyncedRowRef::Existing(row) => Ok(row.clone()),
        SyncedRowRef::Pending(index) => pending
            .get(*index)
            .cloned()
            .ok_or_else(|| "pending captured row is unavailable".to_string()),
    }
}

fn resolved_capture_row(
    row: &CaptureRowRef,
    pending: &[CaptureDependencyRow],
) -> Result<CaptureDependencyRow, String> {
    match row {
        CaptureRowRef::Existing(row) => Ok(row.clone()),
        CaptureRowRef::Pending(index) => pending
            .get(*index)
            .cloned()
            .ok_or_else(|| "pending capture dependency row is unavailable".to_string()),
    }
}

fn write_synced_projection_batches(
    client: &mut SpiClient<'_>,
    target: ProjectionTarget<'_>,
    transaction: &WalTransaction,
    rows: &[serde_json::Value],
) -> Result<(), PoisonFailure> {
    let ProjectionTarget::Active { stream_generation } = target else {
        return Ok(());
    };
    for batch in jsonb_batches(rows, JSONB_BATCH_SIZE, |row| row)
        .map_err(|_| failure("projection_write_failed", transaction.commit_lsn))?
    {
        let (metadata, payloads) = jsonb_payload_parameters(batch, "row_data")
            .map_err(|_| failure("projection_write_failed", transaction.commit_lsn))?;
        let inserted = client
            .update(
                "INSERT INTO synchro.sync_captured_projections (
                     stream_generation, commit_lsn, event_ordinal, relation_id,
                     image_kind, registry_generation, record_id, row_data,
                     row_version, checksum, deleted
                 )
                 SELECT $2, input.commit_lsn, input.event_ordinal, input.relation_id::uuid,
                        input.image_kind, input.registry_generation, input.record_id,
                        ($3::jsonb[])[input.payload_index], input.row_version::uuid,
                        decode(input.checksum_hex, 'hex'), input.deleted
                 FROM jsonb_to_recordset($1::jsonb) AS input(
                     commit_lsn pg_lsn, event_ordinal bigint, relation_id text, image_kind text,
                     registry_generation bigint, record_id text, payload_index integer,
                     row_version text, checksum_hex text, deleted boolean
                 )
                 ORDER BY input.commit_lsn, input.event_ordinal,
                          CASE input.image_kind WHEN 'before' THEN 0 ELSE 1 END
                 RETURNING record_id",
                None,
                &[metadata.into(), stream_generation.into(), payloads.into()],
            )
            .map_err(|_| failure("projection_write_failed", transaction.commit_lsn))?
            .len();
        if inserted != batch.len() {
            return Err(failure("projection_write_failed", transaction.commit_lsn));
        }
    }
    Ok(())
}

fn write_capture_projection_batches(
    client: &mut SpiClient<'_>,
    target: ProjectionTarget<'_>,
    transaction: &WalTransaction,
    rows: &[serde_json::Value],
) -> Result<(), PoisonFailure> {
    let ProjectionTarget::Active { stream_generation } = target else {
        return Ok(());
    };
    for batch in jsonb_batches(rows, JSONB_BATCH_SIZE, |row| row)
        .map_err(|_| failure("projection_write_failed", transaction.commit_lsn))?
    {
        let (metadata, payloads) = jsonb_payload_parameters(batch, "row_data")
            .map_err(|_| failure("projection_write_failed", transaction.commit_lsn))?;
        let inserted = client
            .update(
                "INSERT INTO synchro.sync_capture_dependency_projections (
                     stream_generation, commit_lsn, event_ordinal, relation_id,
                     image_kind, registry_generation, capture_key, row_data, deleted
                 )
                 SELECT $2, $3::pg_lsn, input.event_ordinal, input.relation_id::uuid,
                        input.image_kind, input.registry_generation, input.capture_key,
                        ($4::jsonb[])[input.payload_index], input.deleted
                 FROM jsonb_to_recordset($1::jsonb) AS input(
                     event_ordinal bigint, relation_id text, image_kind text,
                     registry_generation bigint, capture_key jsonb, payload_index integer,
                     deleted boolean
                 )
                 ORDER BY input.event_ordinal,
                          CASE input.image_kind WHEN 'before' THEN 0 ELSE 1 END
                 RETURNING relation_id",
                None,
                &[
                    metadata.into(),
                    stream_generation.into(),
                    format_lsn(transaction.commit_lsn).as_str().into(),
                    payloads.into(),
                ],
            )
            .map_err(|_| failure("projection_write_failed", transaction.commit_lsn))?
            .len();
        if inserted != batch.len() {
            return Err(failure("projection_write_failed", transaction.commit_lsn));
        }
    }
    Ok(())
}

#[derive(Default)]
struct CurrentPlans<'conn> {
    upsert: Option<pgrx::spi::PreparedStatement<'conn>>,
    delete: Option<pgrx::spi::PreparedStatement<'conn>>,
}

const UPSERT_CURRENT_ROW: &str = "INSERT INTO synchro.sync_captured_rows (
        relation_id, record_id, row_data, row_version, checksum, deleted,
        source_stream_generation, source_commit_lsn, source_event_ordinal,
        registry_generation, updated_at
    )
    SELECT input.relation_id::uuid, input.record_id, ($4::jsonb[])[input.payload_index],
           input.row_version::uuid, decode(input.checksum_hex, 'hex'), input.deleted,
           $2, $3::pg_lsn, input.event_ordinal, input.registry_generation, now()
    FROM jsonb_to_recordset($1::jsonb) AS input(
        relation_id text, record_id text, payload_index integer, row_version text,
        checksum_hex text, deleted boolean, event_ordinal bigint,
        registry_generation bigint
    )
    ON CONFLICT (relation_id, record_id) DO UPDATE SET
        row_data = EXCLUDED.row_data,
        row_version = EXCLUDED.row_version,
        checksum = EXCLUDED.checksum,
        deleted = EXCLUDED.deleted,
        source_stream_generation = EXCLUDED.source_stream_generation,
        source_commit_lsn = EXCLUDED.source_commit_lsn,
        source_event_ordinal = EXCLUDED.source_event_ordinal,
        source_reset_id = NULL,
        registry_generation = EXCLUDED.registry_generation,
        updated_at = now()
    RETURNING record_id";

const DELETE_CURRENT_ROW: &str = "WITH input AS (
        SELECT relation_id, record_id
        FROM jsonb_to_recordset($1::jsonb) AS input(
            relation_id text, record_id text
        )
    )
    DELETE FROM synchro.sync_captured_rows captured
    USING input
    WHERE captured.relation_id = input.relation_id::uuid
      AND captured.record_id = input.record_id
    RETURNING captured.record_id";

fn write_synced_current_batches<'conn>(
    client: &mut SpiClient<'conn>,
    target: ProjectionTarget<'_>,
    transaction: &WalTransaction,
    writes: &CurrentWrites,
    plans: &mut CurrentPlans<'conn>,
) -> Result<(), PoisonFailure> {
    for batch in jsonb_batches(&writes.upserts, JSONB_BATCH_SIZE, |row| row)
        .map_err(|_| failure("projection_write_failed", transaction.commit_lsn))?
    {
        let (metadata, payloads) = jsonb_payload_parameters(batch, "row_data")
            .map_err(|_| failure("projection_write_failed", transaction.commit_lsn))?;
        let inserted = match target {
            ProjectionTarget::Active { stream_generation } => {
                let plan = match &plans.upsert {
                    Some(plan) => plan,
                    None => plans.upsert.insert(
                        client
                            .prepare_mut(
                                UPSERT_CURRENT_ROW,
                                &[
                                    pg_sys::JSONBOID.into(),
                                    pg_sys::TEXTOID.into(),
                                    pg_sys::TEXTOID.into(),
                                    pg_sys::JSONBARRAYOID.into(),
                                ],
                            )
                            .map_err(|_| {
                                failure("projection_write_failed", transaction.commit_lsn)
                            })?,
                    ),
                };
                client.update(
                    plan,
                    None,
                    &[
                        metadata.into(),
                        stream_generation.into(),
                        format_lsn(transaction.commit_lsn).as_str().into(),
                        payloads.into(),
                    ],
                )
            },
            ProjectionTarget::Candidate {
                bootstrap_id,
                registry_generation,
            } => client.update(
                "INSERT INTO synchro.sync_stream_reset_captured_rows (
                     reset_id, relation_id, record_id, row_data, row_version,
                     checksum, deleted, registry_generation, staged_at
                 )
                 SELECT $2::uuid, input.relation_id::uuid, input.record_id, ($4::jsonb[])[input.payload_index],
                        input.row_version::uuid, decode(input.checksum_hex, 'hex'),
                        input.deleted, $3, now()
                 FROM jsonb_to_recordset($1::jsonb) AS input(
                     relation_id text, record_id text, payload_index integer, row_version text,
                     checksum_hex text, deleted boolean, event_ordinal bigint,
                     registry_generation bigint
                 )
                 ON CONFLICT (reset_id, relation_id, record_id) DO UPDATE SET
                     row_data = EXCLUDED.row_data,
                     row_version = EXCLUDED.row_version,
                     checksum = EXCLUDED.checksum,
                     deleted = EXCLUDED.deleted,
                     registry_generation = EXCLUDED.registry_generation,
                     staged_at = now()
                 RETURNING record_id",
                None,
                &[
                    metadata.into(),
                    bootstrap_id.into(),
                    registry_generation.into(),
                    payloads.into(),
                ],
            ),
        }
        .map_err(|_| failure("projection_write_failed", transaction.commit_lsn))?
        .len();
        if inserted != batch.len() {
            return Err(failure("projection_write_failed", transaction.commit_lsn));
        }
    }
    for batch in writes.deletes.chunks(JSONB_BATCH_SIZE) {
        let deleted = match target {
            ProjectionTarget::Active { .. } => {
                let plan = match &plans.delete {
                    Some(plan) => plan,
                    None => plans.delete.insert(
                        client
                            .prepare_mut(DELETE_CURRENT_ROW, &[pg_sys::JSONBOID.into()])
                            .map_err(|_| {
                                failure("projection_write_failed", transaction.commit_lsn)
                            })?,
                    ),
                };
                client.update(
                    plan,
                    None,
                    &[pgrx::JsonB(serde_json::Value::Array(batch.to_vec())).into()],
                )
            }
            ProjectionTarget::Candidate { bootstrap_id, .. } => client.update(
                "WITH input AS (
                     SELECT relation_id, record_id
                     FROM jsonb_to_recordset($1::jsonb) AS input(
                         relation_id text, record_id text
                     )
                 )
                 DELETE FROM synchro.sync_stream_reset_captured_rows captured
                 USING input
                 WHERE captured.reset_id = $2::uuid
                   AND captured.relation_id = input.relation_id::uuid
                   AND captured.record_id = input.record_id
                 RETURNING captured.record_id",
                None,
                &[
                    pgrx::JsonB(serde_json::Value::Array(batch.to_vec())).into(),
                    bootstrap_id.into(),
                ],
            ),
        }
        .map_err(|_| failure("projection_write_failed", transaction.commit_lsn))?
        .len();
        if deleted != batch.len() {
            return Err(failure("projection_write_failed", transaction.commit_lsn));
        }
    }
    Ok(())
}

fn write_capture_current_batches(
    client: &mut SpiClient<'_>,
    target: ProjectionTarget<'_>,
    transaction: &WalTransaction,
    upserts: &[serde_json::Value],
    deletes: &[serde_json::Value],
) -> Result<(), PoisonFailure> {
    for batch in jsonb_batches(upserts, JSONB_BATCH_SIZE, |row| row)
        .map_err(|_| failure("projection_write_failed", transaction.commit_lsn))?
    {
        let (metadata, payloads) = jsonb_payload_parameters(batch, "row_data")
            .map_err(|_| failure("projection_write_failed", transaction.commit_lsn))?;
        let inserted = match target {
            ProjectionTarget::Active { stream_generation } => client.update(
                "INSERT INTO synchro.sync_capture_dependency_rows (
                     relation_id, capture_key, row_data, deleted,
                     source_stream_generation, source_commit_lsn, source_event_ordinal,
                     source_reset_id, registry_generation, updated_at
                 )
                 SELECT input.relation_id::uuid, input.capture_key, ($4::jsonb[])[input.payload_index], false,
                        $2, $3::pg_lsn, input.event_ordinal, NULL,
                        input.registry_generation, now()
                 FROM jsonb_to_recordset($1::jsonb) AS input(
                     relation_id text, capture_key jsonb, payload_index integer,
                     event_ordinal bigint, registry_generation bigint
                 )
                 ON CONFLICT (relation_id, capture_key) DO UPDATE SET
                     row_data = EXCLUDED.row_data,
                     deleted = false,
                     source_stream_generation = EXCLUDED.source_stream_generation,
                     source_commit_lsn = EXCLUDED.source_commit_lsn,
                     source_event_ordinal = EXCLUDED.source_event_ordinal,
                     source_reset_id = NULL,
                     registry_generation = EXCLUDED.registry_generation,
                     updated_at = now()
                 RETURNING relation_id",
                None,
                &[
                    metadata.into(),
                    stream_generation.into(),
                    format_lsn(transaction.commit_lsn).as_str().into(),
                    payloads.into(),
                ],
            ),
            ProjectionTarget::Candidate {
                bootstrap_id,
                registry_generation,
            } => client.update(
                "INSERT INTO synchro.sync_stream_reset_capture_dependency_rows (
                     reset_id, relation_id, capture_key, row_data, deleted,
                     registry_generation, staged_at
                 )
                 SELECT $2::uuid, input.relation_id::uuid, input.capture_key,
                        ($4::jsonb[])[input.payload_index], false, $3, now()
                 FROM jsonb_to_recordset($1::jsonb) AS input(
                     relation_id text, capture_key jsonb, payload_index integer,
                     event_ordinal bigint, registry_generation bigint
                 )
                 ON CONFLICT (reset_id, relation_id, capture_key) DO UPDATE SET
                     row_data = EXCLUDED.row_data,
                     deleted = false,
                     registry_generation = EXCLUDED.registry_generation,
                     staged_at = now()
                 RETURNING relation_id",
                None,
                &[
                    metadata.into(),
                    bootstrap_id.into(),
                    registry_generation.into(),
                    payloads.into(),
                ],
            ),
        }
        .map_err(|_| failure("projection_write_failed", transaction.commit_lsn))?
        .len();
        if inserted != batch.len() {
            return Err(failure("projection_write_failed", transaction.commit_lsn));
        }
    }
    for batch in deletes.chunks(JSONB_BATCH_SIZE) {
        let deleted = match target {
            ProjectionTarget::Active { .. } => client.update(
                "WITH input AS (
                     SELECT relation_id, capture_key
                     FROM jsonb_to_recordset($1::jsonb) AS input(
                         relation_id text, capture_key jsonb
                     )
                 )
                 DELETE FROM synchro.sync_capture_dependency_rows captured
                 USING input
                 WHERE captured.relation_id = input.relation_id::uuid
                   AND captured.capture_key = input.capture_key
                 RETURNING captured.relation_id",
                None,
                &[pgrx::JsonB(serde_json::Value::Array(batch.to_vec())).into()],
            ),
            ProjectionTarget::Candidate { bootstrap_id, .. } => client.update(
                "WITH input AS (
                     SELECT relation_id, capture_key
                     FROM jsonb_to_recordset($1::jsonb) AS input(
                         relation_id text, capture_key jsonb
                     )
                 )
                 DELETE FROM synchro.sync_stream_reset_capture_dependency_rows captured
                 USING input
                 WHERE captured.reset_id = $2::uuid
                   AND captured.relation_id = input.relation_id::uuid
                   AND captured.capture_key = input.capture_key
                 RETURNING captured.relation_id",
                None,
                &[
                    pgrx::JsonB(serde_json::Value::Array(batch.to_vec())).into(),
                    bootstrap_id.into(),
                ],
            ),
        }
        .map_err(|_| failure("projection_write_failed", transaction.commit_lsn))?
        .len();
        if deleted != batch.len() {
            return Err(failure("projection_write_failed", transaction.commit_lsn));
        }
    }
    Ok(())
}

fn write_candidate_row_version_batches(
    client: &mut SpiClient<'_>,
    target: ProjectionTarget<'_>,
    transaction: &WalTransaction,
    rows: &[serde_json::Value],
) -> Result<(), PoisonFailure> {
    let ProjectionTarget::Candidate { bootstrap_id, .. } = target else {
        return Ok(());
    };
    for batch in rows.chunks(JSONB_BATCH_SIZE) {
        let inserted = client
            .update(
                "INSERT INTO synchro.sync_stream_reset_row_versions (
                     reset_id, relation_id, record_id, row_version, fence_id,
                     source_reset_id, deleted, baseline_generated, staged_at
                 )
                 SELECT $2::uuid, input.relation_id::uuid, input.record_id,
                        input.row_version::uuid, input.fence_id::uuid, NULL,
                        input.deleted, false, now()
                 FROM jsonb_to_recordset($1::jsonb) AS input(
                     relation_id text, record_id text, row_version text,
                     fence_id text, deleted boolean
                 )
                 ON CONFLICT (reset_id, relation_id, record_id) DO UPDATE SET
                     row_version = EXCLUDED.row_version,
                     fence_id = EXCLUDED.fence_id,
                     source_reset_id = NULL,
                     deleted = EXCLUDED.deleted,
                     baseline_generated = false,
                     staged_at = now()
                 RETURNING record_id",
                None,
                &[
                    pgrx::JsonB(serde_json::Value::Array(batch.to_vec())).into(),
                    bootstrap_id.into(),
                ],
            )
            .map_err(|_| failure("projection_write_failed", transaction.commit_lsn))?
            .len();
        if inserted != batch.len() {
            return Err(failure("projection_write_failed", transaction.commit_lsn));
        }
    }
    Ok(())
}

fn persist_event_rows(
    client: &mut SpiClient<'_>,
    target: ProjectionTarget<'_>,
    transaction: &WalTransaction,
    events: &[ApplicableEvent<'_>],
) -> Result<(), PoisonFailure> {
    for event_chunk_input in events.chunks(JSONB_BATCH_SIZE) {
        let mut event_rows = Vec::with_capacity(event_chunk_input.len());
        let mut fence_rows = Vec::with_capacity(event_chunk_input.len());
        for event in event_chunk_input {
            let event_ordinal = i64::try_from(event.event.event_ordinal)
                .map_err(|_| failure("validation_failed", transaction.commit_lsn))?;
            event_rows.push(serde_json::json!({
                "write_ordinal": event_ordinal,
                "event_ordinal": event_ordinal,
                "bootstrap_id": target.bootstrap_id(),
                "relation_id": event.registration.relation_id,
                "registration_kind": event.registration.registration_kind.as_str(),
                "physical_schema": event.event.relation.namespace,
                "physical_relation": event.event.relation.name,
                "physical_relation_oid": i64::from(event.event.relation.oid),
                "operation": event.operation_name,
                "fence_id": event.fence_id,
                "commit_lsn": format_lsn(event.commit_lsn),
            }));
            fence_rows.push(serde_json::json!({
                "fence_id": event.fence_id,
                "commit_lsn": format_lsn(event.commit_lsn),
                "event_ordinal": event_ordinal,
            }));
        }

        match target {
            ProjectionTarget::Active { stream_generation } => {
                let event_count = event_rows.len();
                let inserted = client
                    .update(
                        "INSERT INTO synchro.sync_wal_events (
                             stream_generation, commit_lsn, event_ordinal, relation_id,
                             registration_kind, physical_schema, physical_relation,
                             physical_relation_oid, operation, fence_id
                         )
                         SELECT $2, input.commit_lsn, input.event_ordinal,
                                input.relation_id::uuid, input.registration_kind,
                                input.physical_schema, input.physical_relation,
                                input.physical_relation_oid::oid, input.operation,
                                input.fence_id::uuid
                         FROM jsonb_to_recordset($1::jsonb) AS input(
                             commit_lsn pg_lsn, write_ordinal bigint,
                             event_ordinal bigint,
                             bootstrap_id text,
                             relation_id text,
                             registration_kind text,
                             physical_schema text,
                             physical_relation text,
                             physical_relation_oid bigint,
                             operation text,
                             fence_id text
                         )
                         ORDER BY input.commit_lsn, input.write_ordinal
                         RETURNING event_ordinal",
                        None,
                        &[
                            pgrx::JsonB(serde_json::Value::Array(event_rows)).into(),
                            stream_generation.into(),
                        ],
                    )
                    .map_err(|_| failure("materialization_failed", transaction.commit_lsn))?;
                if inserted.len() != event_count {
                    return Err(failure("materialization_failed", transaction.commit_lsn));
                }
                let fence_count = fence_rows.len();
                let covered = client
                    .update(
                        "UPDATE synchro.sync_write_fences fence
                         SET coverage = 'materialized', stream_generation = $2,
                             commit_lsn = input.commit_lsn, event_ordinal = input.event_ordinal,
                             materialized_at = now()
                         FROM jsonb_to_recordset($1::jsonb) AS input(
                             fence_id text, event_ordinal bigint, commit_lsn pg_lsn
                         )
                         WHERE fence.fence_id = input.fence_id::uuid
                           AND fence.coverage = 'pending'
                         RETURNING fence.fence_id",
                        None,
                        &[
                            pgrx::JsonB(serde_json::Value::Array(fence_rows)).into(),
                            stream_generation.into(),
                        ],
                    )
                    .map_err(|_| failure("fence_correlation_failed", transaction.commit_lsn))?
                    .len();
                if covered != fence_count {
                    return Err(failure("fence_correlation_failed", transaction.commit_lsn));
                }
            }
            ProjectionTarget::Candidate { .. } => {
                let event_count = event_rows.len();
                let inserted = client
                    .update(
                        "INSERT INTO synchro.sync_projection_bootstrap_events (
                             bootstrap_id, commit_lsn, event_ordinal, relation_id,
                             registration_kind, physical_schema, physical_relation,
                             physical_relation_oid, operation, fence_id
                         )
                         SELECT input.bootstrap_id::uuid, $2::pg_lsn, input.event_ordinal,
                                input.relation_id::uuid, input.registration_kind,
                                input.physical_schema, input.physical_relation,
                                input.physical_relation_oid::oid, input.operation,
                                input.fence_id::uuid
                         FROM jsonb_to_recordset($1::jsonb) AS input(
                             write_ordinal bigint,
                             event_ordinal bigint,
                             bootstrap_id text,
                             relation_id text,
                             registration_kind text,
                             physical_schema text,
                             physical_relation text,
                             physical_relation_oid bigint,
                             operation text,
                             fence_id text
                         )
                         ORDER BY input.write_ordinal
                         RETURNING event_ordinal",
                        None,
                        &[
                            pgrx::JsonB(serde_json::Value::Array(event_rows)).into(),
                            format_lsn(transaction.commit_lsn).as_str().into(),
                        ],
                    )
                    .map_err(|_| failure("materialization_failed", transaction.commit_lsn))?;
                if inserted.len() != event_count {
                    return Err(failure("materialization_failed", transaction.commit_lsn));
                }
            }
        }
    }

    Ok(())
}

fn persist_events_and_projections(
    client: &mut SpiClient<'_>,
    target: ProjectionTarget<'_>,
    transaction: &WalTransaction,
    registry: &[TableRegistration],
    events: &[ApplicableEvent<'_>],
) -> Result<PersistedEvents, PoisonFailure> {
    persist_event_rows(client, target, transaction, events)?;
    let schema_hashes = load_schema_hashes(client, events)
        .map_err(|_| failure("projection_write_failed", transaction.commit_lsn))?;
    let mut persisted = PersistedEvents {
        direct_impacts: Vec::with_capacity(events.len()),
        dependency_events: Vec::with_capacity(events.len()),
        initial_presence: Vec::with_capacity(events.len()),
    };
    // Pages share the source transaction. Membership reads only the final projection.
    for batch in events.chunks(JSONB_BATCH_SIZE) {
        let mut page =
            fold_projection_page(client, target, transaction, registry, batch, &schema_hashes)?;
        if let Some(writes) = page.current.remove(&transaction.commit_lsn) {
            write_synced_current_batches(
                client,
                target,
                transaction,
                &writes,
                &mut CurrentPlans::default(),
            )?;
        }
        let batch = page.persisted;
        persisted.direct_impacts.extend(batch.direct_impacts);
        persisted.dependency_events.extend(batch.dependency_events);
        persisted.initial_presence.extend(batch.initial_presence);
    }
    Ok(persisted)
}

#[derive(Default)]
struct CurrentWrites {
    upserts: Vec<serde_json::Value>,
    deletes: Vec<serde_json::Value>,
}

struct ProjectionPage {
    persisted: PersistedEvents,
    current: HashMap<u64, CurrentWrites>,
}

fn fold_projection_page(
    client: &mut SpiClient<'_>,
    target: ProjectionTarget<'_>,
    transaction: &WalTransaction,
    registry: &[TableRegistration],
    events: &[ApplicableEvent<'_>],
    schema_hashes: &HashMap<i64, SchemaHash>,
) -> Result<ProjectionPage, PoisonFailure> {
    let relation_indexes = registration_indexes(registry);
    let mut synced_inputs = Vec::new();
    let mut capture_inputs = Vec::new();
    let mut seen_synced = HashSet::new();
    let mut seen_capture = HashSet::new();
    for event in events {
        let registration_index = relation_indexes
            .get(event.registration.relation_id.as_str())
            .copied()
            .ok_or_else(|| failure("validation_failed", transaction.commit_lsn))?;
        if event.registration.is_synced() {
            let key = (registration_index, event.record_id.clone());
            if seen_synced.insert(key.clone()) {
                synced_inputs.push(key);
            }
        } else {
            let capture_key = event
                .new_capture_key
                .as_ref()
                .or(event.old_capture_key.as_ref())
                .ok_or_else(|| failure("validation_failed", transaction.commit_lsn))?
                .clone();
            let key = (
                registration_index,
                capture_key_identity(&capture_key)
                    .map_err(|_| failure("validation_failed", transaction.commit_lsn))?,
            );
            if seen_capture.insert(key) {
                capture_inputs.push((registration_index, capture_key));
            }
        }
    }

    let loaded_synced = load_captured_rows_batch(client, target, &synced_inputs, registry)
        .map_err(|_| failure("projection_write_failed", transaction.commit_lsn))?;
    let loaded_capture =
        load_capture_dependency_rows_batch(client, target, &capture_inputs, registry)
            .map_err(|_| failure("projection_write_failed", transaction.commit_lsn))?;
    let initially_present_synced = loaded_synced.keys().cloned().collect::<HashSet<_>>();
    let initially_present_capture = loaded_capture.keys().cloned().collect::<HashSet<_>>();

    let mut synced_states = HashMap::<(usize, String), Option<SyncedFoldState>>::new();
    for (key, row) in loaded_synced {
        let canonical_by_field = synced_canonical_state(&registry[key.0], &row)
            .map_err(|_| failure("projection_write_failed", transaction.commit_lsn))?;
        synced_states.insert(
            key,
            Some(SyncedFoldState {
                row: SyncedRowRef::Existing(row),
                raw_by_column: serde_json::Map::new(),
                canonical_by_field,
            }),
        );
    }
    let mut capture_states = HashMap::<(usize, String), Option<CaptureFoldState>>::new();
    for (key, row) in loaded_capture {
        let raw = capture_dependency_raw_state(&registry[key.0], &row)
            .map_err(|_| failure("projection_write_failed", transaction.commit_lsn))?;
        capture_states.insert(
            key,
            Some(CaptureFoldState {
                row: CaptureRowRef::Existing(row),
                raw,
            }),
        );
    }

    let mut pending_synced = Vec::new();
    let mut folded_synced = Vec::new();
    let mut pending_capture = Vec::new();
    let mut folded_capture = Vec::new();
    for (event_index, event) in events.iter().enumerate() {
        let registration_index = relation_indexes
            .get(event.registration.relation_id.as_str())
            .copied()
            .ok_or_else(|| failure("validation_failed", transaction.commit_lsn))?;
        if event.registration.is_synced() {
            let key = (registration_index, event.record_id.clone());
            let prior = synced_states.remove(&key).flatten();
            match event.event.operation {
                ChangeOperation::Insert if prior.is_some() => {
                    return Err(failure("projection_write_failed", transaction.commit_lsn));
                }
                ChangeOperation::Update | ChangeOperation::Delete if prior.is_none() => {
                    return Err(failure("projection_write_failed", transaction.commit_lsn));
                }
                _ => {}
            }
            let prior_ref = prior.as_ref().map(|state| state.row.clone());
            let after = match event.event.operation {
                ChangeOperation::Insert | ChangeOperation::Update => {
                    let image = event
                        .event
                        .after
                        .as_ref()
                        .ok_or_else(|| failure("validation_failed", transaction.commit_lsn))?;
                    let SyncedAfterState {
                        raw_by_column,
                        canonical_by_field,
                    } = synced_after_state(event.registration, image, prior.as_ref())
                        .map_err(|_| failure("projection_write_failed", transaction.commit_lsn))?;
                    let index = pending_synced.len();
                    pending_synced.push(PendingSyncedAfter {
                        registration_index,
                        event_index,
                        raw: serde_json::Value::Object(raw_by_column.clone()),
                        canonical_overlay: canonical_by_field.clone(),
                    });
                    synced_states.insert(
                        key,
                        Some(SyncedFoldState {
                            row: SyncedRowRef::Pending(index),
                            raw_by_column,
                            canonical_by_field,
                        }),
                    );
                    Some(index)
                }
                ChangeOperation::Delete => {
                    synced_states.insert(key, None);
                    None
                }
            };
            folded_synced.push(FoldedSyncedEvent {
                event_index,
                prior: prior_ref,
                after,
            });
            continue;
        }

        let capture_key = event
            .new_capture_key
            .as_ref()
            .or(event.old_capture_key.as_ref())
            .ok_or_else(|| failure("validation_failed", transaction.commit_lsn))?
            .clone();
        let key = (
            registration_index,
            capture_key_identity(&capture_key)
                .map_err(|_| failure("validation_failed", transaction.commit_lsn))?,
        );
        let prior = capture_states.remove(&key).flatten();
        match event.event.operation {
            ChangeOperation::Insert if prior.is_some() => {
                return Err(failure("projection_write_failed", transaction.commit_lsn));
            }
            ChangeOperation::Update | ChangeOperation::Delete if prior.is_none() => {
                return Err(failure("projection_write_failed", transaction.commit_lsn));
            }
            _ => {}
        }
        let prior_ref = prior.as_ref().map(|state| state.row.clone());
        let after = match event.event.operation {
            ChangeOperation::Insert | ChangeOperation::Update => {
                let image = event
                    .event
                    .after
                    .as_ref()
                    .ok_or_else(|| failure("validation_failed", transaction.commit_lsn))?;
                let raw = capture_dependency_after_raw(
                    event.registration,
                    image,
                    prior.as_ref().map(|state| &state.raw),
                )
                .map_err(|_| failure("projection_write_failed", transaction.commit_lsn))?;
                let index = pending_capture.len();
                let state_raw = raw
                    .as_object()
                    .cloned()
                    .ok_or_else(|| failure("projection_write_failed", transaction.commit_lsn))?;
                pending_capture.push(PendingCaptureAfter {
                    registration_index,
                    capture_key: capture_key.clone(),
                    raw,
                });
                capture_states.insert(
                    key,
                    Some(CaptureFoldState {
                        row: CaptureRowRef::Pending(index),
                        raw: state_raw,
                    }),
                );
                Some(index)
            }
            ChangeOperation::Delete => {
                capture_states.insert(key, None);
                None
            }
        };
        folded_capture.push(FoldedCaptureEvent {
            event_index,
            prior: prior_ref,
            after,
        });
    }

    let converted_synced =
        convert_synced_after_batches(client, registry, events, &pending_synced, schema_hashes)
            .map_err(|_| failure("projection_write_failed", transaction.commit_lsn))?;
    let converted_capture = convert_capture_after_batches(client, registry, &pending_capture)
        .map_err(|_| failure("projection_write_failed", transaction.commit_lsn))?;

    let mut synced_projections = Vec::new();
    let mut capture_projections = Vec::new();
    let mut synced_current = HashMap::new();
    let mut capture_current = HashMap::<(usize, String), serde_json::Value>::new();
    let mut candidate_versions = HashMap::<(usize, String), serde_json::Value>::new();
    let mut impacts = Vec::with_capacity(folded_synced.len());
    let mut dependency_events = (0..events.len())
        .map(|_| None)
        .collect::<Vec<Option<DependencyEvent>>>();

    for folded in folded_synced {
        let event = &events[folded.event_index];
        let registration_index = relation_indexes
            .get(event.registration.relation_id.as_str())
            .copied()
            .ok_or_else(|| failure("validation_failed", transaction.commit_lsn))?;
        let prior = folded
            .prior
            .as_ref()
            .map(|row| resolved_synced_row(row, &converted_synced))
            .transpose()
            .map_err(|_| failure("projection_write_failed", transaction.commit_lsn))?;
        let after = folded
            .after
            .and_then(|index| converted_synced.get(index).cloned());
        let event_ordinal = i64::try_from(event.event.event_ordinal)
            .map_err(|_| failure("validation_failed", transaction.commit_lsn))?;
        let projection = |image_kind: &str, row: &CapturedRow| {
            serde_json::json!({
                "commit_lsn": format_lsn(event.commit_lsn),
                "event_ordinal": event_ordinal,
                "relation_id": event.registration.relation_id,
                "image_kind": image_kind,
                "registry_generation": event.registration.registry_generation,
                "record_id": event.record_id,
                "row_data": row.row_data,
                "row_version": row.row_version,
                "checksum_hex": row.digest.to_lower_hex(),
                "deleted": row.deleted,
            })
        };
        let (digest, delete_projection_image, old_row, new_row) = match event.event.operation {
            ChangeOperation::Insert => {
                let after = after
                    .ok_or_else(|| failure("projection_write_failed", transaction.commit_lsn))?;
                synced_projections.push(projection("after", &after));
                synced_current.insert(
                    (
                        event.commit_lsn,
                        (registration_index, event.record_id.clone()),
                    ),
                    serde_json::json!({
                        "relation_id": event.registration.relation_id,
                        "record_id": event.record_id,
                        "row_data": after.row_data,
                        "row_version": after.row_version,
                        "checksum_hex": after.digest.to_lower_hex(),
                        "deleted": after.deleted,
                        "event_ordinal": event_ordinal,
                        "registry_generation": after.registry_generation,
                    }),
                );
                (
                    Some(after.digest),
                    None,
                    None,
                    (!after.deleted).then_some(after.row_data),
                )
            }
            ChangeOperation::Update => {
                let prior = prior
                    .ok_or_else(|| failure("projection_write_failed", transaction.commit_lsn))?;
                let after = after
                    .ok_or_else(|| failure("projection_write_failed", transaction.commit_lsn))?;
                synced_projections.push(projection("before", &prior));
                synced_projections.push(projection("after", &after));
                synced_current.insert(
                    (
                        event.commit_lsn,
                        (registration_index, event.record_id.clone()),
                    ),
                    serde_json::json!({
                        "relation_id": event.registration.relation_id,
                        "record_id": event.record_id,
                        "row_data": after.row_data,
                        "row_version": after.row_version,
                        "checksum_hex": after.digest.to_lower_hex(),
                        "deleted": after.deleted,
                        "event_ordinal": event_ordinal,
                        "registry_generation": after.registry_generation,
                    }),
                );
                (
                    Some(after.digest),
                    (event.operation == ChangeOperation::Delete).then_some("after"),
                    Some(prior.row_data),
                    (!after.deleted).then_some(after.row_data),
                )
            }
            ChangeOperation::Delete => {
                let prior = prior
                    .ok_or_else(|| failure("projection_write_failed", transaction.commit_lsn))?;
                synced_projections.push(projection("before", &prior));
                synced_current.insert(
                    (
                        event.commit_lsn,
                        (registration_index, event.record_id.clone()),
                    ),
                    serde_json::json!({
                        "relation_id": event.registration.relation_id,
                        "record_id": event.record_id,
                        "delete": true,
                    }),
                );
                (None, None, Some(prior.row_data), None)
            }
        };
        if matches!(target, ProjectionTarget::Candidate { .. }) {
            candidate_versions.insert(
                (registration_index, event.record_id.clone()),
                serde_json::json!({
                    "relation_id": event.registration.relation_id,
                    "record_id": event.record_id,
                    "row_version": event.row_version,
                    "fence_id": event.fence_id,
                    "deleted": event.operation == ChangeOperation::Delete,
                }),
            );
        }
        impacts.push(ImpactedRow {
            commit_lsn: event.commit_lsn,
            registration_index,
            record_id: event.record_id.clone(),
            operation: event.operation,
            direct_change: true,
            event_ordinal: event.event.event_ordinal,
            row_version: event.row_version.clone(),
            delete_projection_image,
            digest,
        });
        dependency_events[folded.event_index] = Some(DependencyEvent {
            dependency_relation_id: event.registration.relation_id.clone(),
            dependency_registration_kind: event.registration.registration_kind,
            event_ordinal: event.event.event_ordinal,
            old_row,
            new_row,
        });
    }

    for folded in folded_capture {
        let event = &events[folded.event_index];
        let registration_index = relation_indexes
            .get(event.registration.relation_id.as_str())
            .copied()
            .ok_or_else(|| failure("validation_failed", transaction.commit_lsn))?;
        let capture_key = event
            .new_capture_key
            .as_ref()
            .or(event.old_capture_key.as_ref())
            .ok_or_else(|| failure("validation_failed", transaction.commit_lsn))?;
        let prior = folded
            .prior
            .as_ref()
            .map(|row| resolved_capture_row(row, &converted_capture))
            .transpose()
            .map_err(|_| failure("projection_write_failed", transaction.commit_lsn))?;
        let after = folded
            .after
            .and_then(|index| converted_capture.get(index).cloned());
        let event_ordinal = i64::try_from(event.event.event_ordinal)
            .map_err(|_| failure("validation_failed", transaction.commit_lsn))?;
        let projection = |image_kind: &str,
                          key: &serde_json::Value,
                          row: &CaptureDependencyRow,
                          deleted: bool| {
            serde_json::json!({
                "event_ordinal": event_ordinal,
                "relation_id": event.registration.relation_id,
                "image_kind": image_kind,
                "registry_generation": event.registration.registry_generation,
                "capture_key": key,
                "row_data": row.row_data,
                "deleted": deleted,
            })
        };
        let (old_row, new_row) = match event.event.operation {
            ChangeOperation::Insert => {
                let after = after
                    .ok_or_else(|| failure("projection_write_failed", transaction.commit_lsn))?;
                capture_projections.push(projection("after", capture_key, &after, false));
                capture_current.insert(
                    (
                        registration_index,
                        capture_key_identity(capture_key)
                            .map_err(|_| failure("validation_failed", transaction.commit_lsn))?,
                    ),
                    serde_json::json!({
                        "relation_id": event.registration.relation_id,
                        "capture_key": capture_key,
                        "row_data": after.row_data,
                        "event_ordinal": event_ordinal,
                        "registry_generation": event.registration.registry_generation,
                    }),
                );
                (None, Some(after.row_data))
            }
            ChangeOperation::Update => {
                let prior = prior
                    .ok_or_else(|| failure("projection_write_failed", transaction.commit_lsn))?;
                let after = after
                    .ok_or_else(|| failure("projection_write_failed", transaction.commit_lsn))?;
                capture_projections.push(projection("before", &prior.capture_key, &prior, false));
                capture_projections.push(projection("after", capture_key, &after, false));
                capture_current.insert(
                    (
                        registration_index,
                        capture_key_identity(capture_key)
                            .map_err(|_| failure("validation_failed", transaction.commit_lsn))?,
                    ),
                    serde_json::json!({
                        "relation_id": event.registration.relation_id,
                        "capture_key": capture_key,
                        "row_data": after.row_data,
                        "event_ordinal": event_ordinal,
                        "registry_generation": event.registration.registry_generation,
                    }),
                );
                (Some(prior.row_data), Some(after.row_data))
            }
            ChangeOperation::Delete => {
                let prior = prior
                    .ok_or_else(|| failure("projection_write_failed", transaction.commit_lsn))?;
                capture_projections.push(projection("before", &prior.capture_key, &prior, true));
                capture_current.insert(
                    (
                        registration_index,
                        capture_key_identity(&prior.capture_key)
                            .map_err(|_| failure("validation_failed", transaction.commit_lsn))?,
                    ),
                    serde_json::json!({
                        "relation_id": event.registration.relation_id,
                        "capture_key": prior.capture_key,
                        "delete": true,
                    }),
                );
                (Some(prior.row_data), None)
            }
        };
        dependency_events[folded.event_index] = Some(DependencyEvent {
            dependency_relation_id: event.registration.relation_id.clone(),
            dependency_registration_kind: event.registration.registration_kind,
            event_ordinal: event.event.event_ordinal,
            old_row,
            new_row,
        });
    }

    let mut current = HashMap::<u64, CurrentWrites>::new();
    for ((commit, key), row) in synced_current {
        let writes = current.entry(commit).or_default();
        if row.get("delete") == Some(&serde_json::Value::Bool(true)) {
            if initially_present_synced.contains(&key) {
                writes.deletes.push(row);
            }
        } else {
            writes.upserts.push(row);
        }
    }
    let mut capture_upserts = Vec::new();
    let mut capture_deletes = Vec::new();
    for (key, row) in capture_current {
        if row.get("delete") == Some(&serde_json::Value::Bool(true)) {
            if initially_present_capture.contains(&key) {
                capture_deletes.push(row);
            }
        } else {
            capture_upserts.push(row);
        }
    }

    write_synced_projection_batches(client, target, transaction, &synced_projections)?;
    write_capture_projection_batches(client, target, transaction, &capture_projections)?;
    let versions = candidate_versions.into_values().collect::<Vec<_>>();
    write_candidate_row_version_batches(client, target, transaction, &versions)?;
    write_capture_current_batches(
        client,
        target,
        transaction,
        &capture_upserts,
        &capture_deletes,
    )?;
    let dependency_events = dependency_events
        .into_iter()
        .collect::<Option<Vec<_>>>()
        .ok_or_else(|| failure("projection_write_failed", transaction.commit_lsn))?;

    let initial_presence = synced_inputs
        .into_iter()
        .map(|key| {
            let present = initially_present_synced.contains(&key);
            (key, present)
        })
        .collect();
    Ok(ProjectionPage {
        current,
        persisted: PersistedEvents {
            direct_impacts: impacts,
            dependency_events,
            initial_presence,
        },
    })
}

fn captured_row_deleted(
    fields: &[crate::registry::FieldRegistration],
    deleted_at_col: &str,
    row_data: &serde_json::Value,
) -> Result<bool, String> {
    let field = fields
        .iter()
        .find(|field| field.physical_column == deleted_at_col)
        .ok_or_else(|| "registered deletion field is missing".to_string())?;
    let value = row_data
        .get(&field.field_id)
        .ok_or_else(|| "captured deletion field is missing".to_string())?;
    Ok(!value.is_null())
}

/// Each segment pairs its persisted events with the membership dependencies of
/// its generation. A later direct change of a row replaces an earlier one.
fn collect_membership_impacts(
    client: &mut SpiClient<'_>,
    target: ProjectionTarget<'_>,
    transaction: &WalTransaction,
    registry: &[TableRegistration],
    segments: Vec<(&[MembershipDependency], PersistedEvents)>,
) -> Result<Vec<ImpactedRow>, PoisonFailure> {
    let activation_migrated_digests = segments.len() > 1;
    let mut impacts: HashMap<(usize, String), ImpactedRow> = HashMap::new();
    let mut dependency_events = Vec::new();
    for (dependencies, persisted) in segments {
        for impact in persisted.direct_impacts {
            impacts.insert(
                (impact.registration_index, impact.record_id.clone()),
                impact,
            );
        }
        dependency_events.extend(
            persisted
                .dependency_events
                .into_iter()
                .map(|event| (dependencies, event)),
        );
    }
    if activation_migrated_digests {
        refresh_direct_impact_digests(client, target, transaction, registry, &mut impacts)?;
    }
    let mut reevaluation_projections = Vec::new();

    for (dependencies, event) in dependency_events {
        for dependency in dependencies
            .iter()
            .filter(|dependency| dependency.dependency_relation_id == event.dependency_relation_id)
            .filter(|dependency| {
                dependency.dependency_registration_kind == event.dependency_registration_kind
            })
        {
            if dependency.dependency_columns.is_empty() {
                return Err(failure("scope_evaluation_failed", transaction.commit_lsn));
            }
            let target_index = registry
                .iter()
                .position(|registration| registration.relation_id == dependency.target_relation_id)
                .ok_or_else(|| failure("scope_evaluation_failed", transaction.commit_lsn))?;
            let target_registration = &registry[target_index];
            let record_ids = resolve_dependency_impacts(
                client,
                dependency,
                target_registration,
                event.old_row.as_ref(),
                event.new_row.as_ref(),
            )
            .map_err(|_| failure("scope_evaluation_failed", transaction.commit_lsn))?;
            for record_id_batch in record_ids.chunks(JSONB_BATCH_SIZE) {
                let inputs = record_id_batch
                    .iter()
                    .map(|record_id| (target_index, record_id.clone()))
                    .collect::<Vec<_>>();
                let captured_rows = load_captured_rows_batch(client, target, &inputs, registry)
                    .map_err(|_| failure("scope_evaluation_failed", transaction.commit_lsn))?;
                for record_id in record_id_batch {
                    let key = (target_index, record_id.clone());
                    let Some(captured) = captured_rows.get(&key).cloned() else {
                        continue;
                    };
                    if impacts
                        .get(&key)
                        .is_some_and(|impact| event.event_ordinal <= impact.event_ordinal)
                    {
                        continue;
                    }
                    if let ProjectionTarget::Active { stream_generation } = target {
                        let event_ordinal = i64::try_from(event.event_ordinal)
                            .map_err(|_| failure("validation_failed", transaction.commit_lsn))?;
                        reevaluation_projections.push(serde_json::json!({
                            "event_ordinal": event_ordinal,
                            "relation_id": target_registration.relation_id,
                            "registry_generation": captured.registry_generation,
                            "record_id": record_id,
                            "row_version": captured.row_version,
                            "checksum_hex": captured.digest.to_lower_hex(),
                            "deleted": captured.deleted,
                        }));
                        if reevaluation_projections.len() == JSONB_BATCH_SIZE {
                            let projections = std::mem::replace(
                                &mut reevaluation_projections,
                                Vec::with_capacity(JSONB_BATCH_SIZE),
                            );
                            persist_reevaluation_projection_batch(
                                client,
                                stream_generation,
                                transaction.commit_lsn,
                                projections,
                            )
                            .map_err(|_| {
                                failure("projection_write_failed", transaction.commit_lsn)
                            })?;
                        }
                    }
                    if let Some(impact) = impacts.get_mut(&key) {
                        impact.event_ordinal = event.event_ordinal;
                        if !impact.direct_change {
                            impact.operation = if captured.deleted {
                                ChangeOperation::Delete
                            } else {
                                ChangeOperation::Update
                            };
                            impact.row_version = captured.row_version;
                            impact.delete_projection_image = captured.deleted.then_some("after");
                            impact.digest = Some(captured.digest);
                        }
                        continue;
                    }
                    impacts.insert(
                        key,
                        ImpactedRow {
                            commit_lsn: transaction.commit_lsn,
                            registration_index: target_index,
                            record_id: record_id.clone(),
                            operation: if captured.deleted {
                                ChangeOperation::Delete
                            } else {
                                ChangeOperation::Update
                            },
                            direct_change: false,
                            event_ordinal: event.event_ordinal,
                            row_version: captured.row_version,
                            delete_projection_image: captured.deleted.then_some("after"),
                            digest: Some(captured.digest),
                        },
                    );
                }
            }
        }
    }
    if let ProjectionTarget::Active { stream_generation } = target {
        persist_reevaluation_projection_batch(
            client,
            stream_generation,
            transaction.commit_lsn,
            reevaluation_projections,
        )
        .map_err(|_| failure("projection_write_failed", transaction.commit_lsn))?;
    }

    let mut keyed_impacts = impacts
        .into_values()
        .map(|impact| {
            let registration = &registry[impact.registration_index];
            crate::pull::typed_primary_key_bytes(registration, &impact.record_id)
                .map(|typed_primary_key| (impact, typed_primary_key))
                .map_err(|_| failure("validation_failed", transaction.commit_lsn))
        })
        .collect::<Result<Vec<_>, _>>()?;
    keyed_impacts.sort_by(|(left, left_primary_key), (right, right_primary_key)| {
        left.event_ordinal
            .cmp(&right.event_ordinal)
            .then_with(|| {
                registry[left.registration_index]
                    .table_id
                    .as_bytes()
                    .cmp(registry[right.registration_index].table_id.as_bytes())
            })
            .then_with(|| left_primary_key.cmp(right_primary_key))
            .then_with(|| operation_rank(left.operation).cmp(&operation_rank(right.operation)))
    });
    Ok(keyed_impacts
        .into_iter()
        .map(|(impact, _)| impact)
        .collect())
}

/// A later activation in the transaction migrates the captured digest of a row
/// that an earlier segment changed. Edges and effects use the final digest.
fn refresh_direct_impact_digests(
    client: &SpiClient<'_>,
    target: ProjectionTarget<'_>,
    transaction: &WalTransaction,
    registry: &[TableRegistration],
    impacts: &mut HashMap<(usize, String), ImpactedRow>,
) -> Result<(), PoisonFailure> {
    let inputs = impacts
        .iter()
        .filter(|(_, impact)| impact.direct_change && impact.digest.is_some())
        .map(|(key, _)| key.clone())
        .collect::<Vec<_>>();
    let captured = load_captured_rows_batch(client, target, &inputs, registry)
        .map_err(|_| failure("projection_write_failed", transaction.commit_lsn))?;
    for key in inputs {
        let row = captured
            .get(&key)
            .ok_or_else(|| failure("projection_write_failed", transaction.commit_lsn))?;
        let impact = impacts
            .get_mut(&key)
            .ok_or_else(|| failure("validation_failed", transaction.commit_lsn))?;
        if row.row_version != impact.row_version {
            return Err(failure("projection_write_failed", transaction.commit_lsn));
        }
        impact.digest = Some(row.digest);
    }
    Ok(())
}

/// A registry activation verifies each retained edge against its captured row.
/// Membership of a changed row waits for the final projection, so its edges
/// still hold the buckets from before this segment. Record those buckets once
/// as the base of the net effects. Then bind the retained edges to the current
/// captured row, or remove them when that row is absent or deleted.
fn align_edges_before_activation(
    client: &mut SpiClient<'_>,
    transaction: &WalTransaction,
    registry: &[TableRegistration],
    impacts: &[ImpactedRow],
    effect_bases: &mut HashMap<(String, String), Vec<String>>,
) -> Result<(), PoisonFailure> {
    let touched = impacts
        .iter()
        .map(|impact| {
            (
                registry[impact.registration_index].relation_id.clone(),
                impact.record_id.clone(),
            )
        })
        .collect::<HashSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    for batch in touched.chunks(JSONB_BATCH_SIZE) {
        let input = batch
            .iter()
            .map(|(relation_id, record_id)| {
                serde_json::json!({"relation_id": relation_id, "record_id": record_id})
            })
            .collect::<Vec<_>>();
        let prior = client
            .update(
                "WITH touched AS (
                     SELECT relation_id::uuid AS relation_id, record_id
                     FROM jsonb_to_recordset($1::jsonb) AS input(
                         relation_id text, record_id text
                     )
                 ), prior AS (
                     SELECT edge.relation_id, edge.record_id, edge.bucket_id
                     FROM synchro.sync_bucket_edges edge
                     JOIN touched
                       ON touched.relation_id = edge.relation_id
                      AND touched.record_id = edge.record_id
                 ), removed AS (
                     DELETE FROM synchro.sync_bucket_edges edge
                     USING touched
                     LEFT JOIN synchro.sync_captured_rows captured
                       ON captured.relation_id = touched.relation_id
                      AND captured.record_id = touched.record_id
                     WHERE edge.relation_id = touched.relation_id
                       AND edge.record_id = touched.record_id
                       AND (captured.record_id IS NULL OR captured.deleted)
                     RETURNING edge.record_id
                 ), aligned AS (
                     UPDATE synchro.sync_bucket_edges edge
                     SET checksum = captured.checksum,
                         row_version = captured.row_version,
                         updated_at = now()
                     FROM touched
                     JOIN synchro.sync_captured_rows captured
                       ON captured.relation_id = touched.relation_id
                      AND captured.record_id = touched.record_id
                     WHERE edge.relation_id = touched.relation_id
                       AND edge.record_id = touched.record_id
                       AND NOT captured.deleted
                     RETURNING edge.record_id
                 )
                 SELECT prior.relation_id::text AS relation_id, prior.record_id,
                        prior.bucket_id
                 FROM prior",
                None,
                &[pgrx::JsonB(serde_json::Value::Array(input)).into()],
            )
            .map_err(|_| failure("materialization_failed", transaction.commit_lsn))?;
        let mut buckets = HashMap::<(String, String), Vec<String>>::new();
        for row in prior {
            let relation_id = optional_text(&row, "relation_id")
                .map_err(|_| failure("materialization_failed", transaction.commit_lsn))?
                .ok_or_else(|| failure("materialization_failed", transaction.commit_lsn))?;
            let record_id = optional_text(&row, "record_id")
                .map_err(|_| failure("materialization_failed", transaction.commit_lsn))?
                .ok_or_else(|| failure("materialization_failed", transaction.commit_lsn))?;
            let bucket_id = optional_text(&row, "bucket_id")
                .map_err(|_| failure("materialization_failed", transaction.commit_lsn))?
                .ok_or_else(|| failure("materialization_failed", transaction.commit_lsn))?;
            buckets
                .entry((relation_id, record_id))
                .or_default()
                .push(bucket_id);
        }
        for key in batch {
            if !effect_bases.contains_key(key) {
                let base = buckets.remove(key).unwrap_or_default();
                effect_bases.insert(key.clone(), base);
            }
        }
    }
    Ok(())
}

pub(super) fn persist_reevaluation_projection_batch(
    client: &mut SpiClient<'_>,
    stream_generation: &str,
    commit_lsn: u64,
    projections: Vec<serde_json::Value>,
) -> Result<(), ()> {
    if projections.is_empty() {
        return Ok(());
    }
    if projections.len() > JSONB_BATCH_SIZE {
        return Err(());
    }
    let expected = i64::try_from(projections.len()).map_err(|_| ())?;
    let counts = client
        .update(
            "WITH projection_input AS (
                 SELECT event_ordinal, relation_id, registry_generation,
                        record_id, row_version, checksum_hex, deleted
                 FROM jsonb_to_recordset($1::jsonb) AS input(
                     event_ordinal bigint,
                     relation_id text,
                     registry_generation bigint,
                     record_id text,
                     row_version text,
                     checksum_hex text,
                     deleted boolean
                 )
             ), matched AS (
                 SELECT input.event_ordinal, input.relation_id, input.record_id,
                        captured.registry_generation, captured.row_data,
                        captured.row_version, captured.checksum, captured.deleted
                 FROM projection_input input
                 JOIN synchro.sync_captured_rows captured
                   ON captured.relation_id = input.relation_id::uuid
                  AND captured.record_id = input.record_id
                  AND captured.registry_generation = input.registry_generation
                  AND captured.row_version = input.row_version::uuid
                  AND captured.checksum = decode(input.checksum_hex, 'hex')
                  AND captured.deleted = input.deleted
             ), inserted AS (
                 INSERT INTO synchro.sync_captured_projections (
                     stream_generation, commit_lsn, event_ordinal, relation_id,
                     image_kind, registry_generation, record_id, row_data,
                     row_version, checksum, deleted
                 )
                 SELECT $2, $3::pg_lsn, matched.event_ordinal,
                        matched.relation_id::uuid, 'after',
                        matched.registry_generation, matched.record_id,
                        matched.row_data, matched.row_version, matched.checksum,
                        matched.deleted
                 FROM matched
                 WHERE (SELECT count(*) FROM matched) = $4
                 RETURNING record_id
             )
             SELECT (SELECT count(*) FROM matched) = $4
                    AND (SELECT count(*) FROM inserted) = $4 AS complete",
            None,
            &[
                pgrx::JsonB(serde_json::Value::Array(projections)).into(),
                stream_generation.into(),
                format_lsn(commit_lsn).as_str().into(),
                expected.into(),
            ],
        )
        .map_err(|_| ())?;
    if counts.len() != 1
        || counts
            .first()
            .get_by_name::<bool, &str>("complete")
            .map_err(|_| ())?
            != Some(true)
    {
        return Err(());
    }
    Ok(())
}

fn persist_impact_batch(
    client: &mut SpiClient<'_>,
    stream_generation: &str,
    commit_lsn: u64,
    changelog_effects: &[serde_json::Value],
    edge_deletes: &[serde_json::Value],
    edge_upserts: &[serde_json::Value],
) -> Result<(), PoisonFailure> {
    if changelog_effects.len() > JSONB_BATCH_SIZE
        || edge_deletes.len() > JSONB_BATCH_SIZE
        || edge_upserts.len() > JSONB_BATCH_SIZE
    {
        return Err(failure("validation_failed", commit_lsn));
    }
    let expected_effect_count = i64::try_from(changelog_effects.len())
        .map_err(|_| failure("validation_failed", commit_lsn))?;
    let expected_edge_delete_count =
        i64::try_from(edge_deletes.len()).map_err(|_| failure("validation_failed", commit_lsn))?;
    let expected_edge_upsert_count =
        i64::try_from(edge_upserts.len()).map_err(|_| failure("validation_failed", commit_lsn))?;
    let counts = client
        .update(
            "WITH effect_input AS (
                 SELECT commit_lsn, write_ordinal, bucket_id, table_name, record_id, operation,
                        event_ordinal, effect_ordinal, relation_id, row_version,
                        projection_image
                 FROM jsonb_to_recordset($1::jsonb) AS input(
                     commit_lsn pg_lsn, write_ordinal bigint,
                     bucket_id text,
                     table_name text,
                     record_id text,
                     operation smallint,
                     event_ordinal bigint,
                     effect_ordinal integer,
                     relation_id text,
                     row_version text,
                     projection_image text
                 )
             ), scope_input AS (
                 SELECT DISTINCT effect.bucket_id AS scope_id
                 FROM effect_input effect
             ), scope_inserted AS (
                 INSERT INTO synchro.sync_scope_state (scope_id, stream_generation)
                 SELECT scope_id, $4
                 FROM scope_input
                 ON CONFLICT (scope_id) DO NOTHING
                 RETURNING scope_id
             ), effect_inserted AS (
                 INSERT INTO synchro.sync_changelog (
                     bucket_id, table_name, record_id, operation,
                     stream_generation, commit_lsn, event_ordinal,
                     effect_ordinal, relation_id, row_version, projection_image
                 )
                 SELECT effect.bucket_id, effect.table_name, effect.record_id,
                        effect.operation, $4, effect.commit_lsn, effect.event_ordinal,
                        effect.effect_ordinal, effect.relation_id::uuid,
                        effect.row_version::uuid, effect.projection_image
                 FROM effect_input effect
                 ORDER BY effect.commit_lsn, effect.write_ordinal
                 RETURNING stream_generation, commit_lsn, event_ordinal, effect_ordinal,
                           bucket_id, relation_id, record_id, row_version, operation, table_name, projection_image
             ), missing_effects AS (
                 SELECT $4::text, commit_lsn, event_ordinal, effect_ordinal, bucket_id,
                        relation_id::uuid, record_id, row_version::uuid, operation, table_name, projection_image
                 FROM effect_input
                 EXCEPT ALL
                 SELECT * FROM effect_inserted
             ), edge_delete_input AS (
                 SELECT table_name, record_id, bucket_id
                 FROM jsonb_to_recordset($2::jsonb) AS input(
                     table_name text, record_id text, bucket_id text
                 )
             ), edge_deleted AS (
                 DELETE FROM synchro.sync_bucket_edges edge
                 USING edge_delete_input input
                 WHERE edge.table_name = input.table_name
                   AND edge.record_id = input.record_id
                   AND edge.bucket_id = input.bucket_id
                 RETURNING edge.table_name, edge.record_id, edge.bucket_id
             ), edge_upsert_input AS (
                 SELECT relation_id, table_name, record_id, bucket_id,
                        checksum_hex, row_version, row_identity_hex
                 FROM jsonb_to_recordset($3::jsonb) AS input(
                     relation_id text,
                     table_name text,
                     record_id text,
                     bucket_id text,
                     checksum_hex text,
                     row_version text,
                     row_identity_hex text
                 )
             ), edge_upserted AS (
                 INSERT INTO synchro.sync_bucket_edges (
                     relation_id, table_name, record_id, bucket_id,
                     checksum, row_version, updated_at, row_identity
                 )
                 SELECT input.relation_id::uuid, input.table_name, input.record_id,
                        input.bucket_id, decode(input.checksum_hex, 'hex'),
                        input.row_version::uuid, now(),
                        decode(input.row_identity_hex, 'hex')
                 FROM edge_upsert_input input
                 ON CONFLICT (table_name, record_id, bucket_id) DO UPDATE SET
                     relation_id = EXCLUDED.relation_id,
                     checksum = EXCLUDED.checksum,
                     row_version = EXCLUDED.row_version,
                     updated_at = now(),
                     row_identity = EXCLUDED.row_identity
                 RETURNING table_name, record_id, bucket_id
             )
             SELECT (SELECT count(*) FROM effect_input)::bigint AS effect_expected,
                    (SELECT count(*) FROM effect_inserted)::bigint AS effect_inserted,
                    (SELECT count(*) FROM edge_delete_input)::bigint AS edge_delete_expected,
                    (SELECT count(*) FROM edge_deleted)::bigint AS edge_deleted,
                    (SELECT count(*) FROM edge_upsert_input)::bigint AS edge_upsert_expected,
                    (SELECT count(*) FROM edge_upserted)::bigint AS edge_upserted
             WHERE NOT EXISTS (SELECT 1 FROM missing_effects)
               AND NOT EXISTS (SELECT * FROM edge_delete_input EXCEPT ALL SELECT * FROM edge_deleted)
               AND NOT EXISTS (SELECT table_name, record_id, bucket_id FROM edge_upsert_input
                               EXCEPT ALL SELECT * FROM edge_upserted)",
            None,
            &[
                pgrx::JsonB(serde_json::Value::Array(changelog_effects.to_vec())).into(),
                pgrx::JsonB(serde_json::Value::Array(edge_deletes.to_vec())).into(),
                pgrx::JsonB(serde_json::Value::Array(edge_upserts.to_vec())).into(),
                stream_generation.into(),
            ],
        )
        .map_err(|_| failure("materialization_failed", commit_lsn))?;
    if counts.len() != 1 {
        return Err(failure("materialization_failed", commit_lsn));
    }
    let counts = counts.first();
    let effect_expected = counts
        .get_by_name::<i64, &str>("effect_expected")
        .map_err(|_| failure("materialization_failed", commit_lsn))?
        .ok_or_else(|| failure("materialization_failed", commit_lsn))?;
    let effect_inserted = counts
        .get_by_name::<i64, &str>("effect_inserted")
        .map_err(|_| failure("materialization_failed", commit_lsn))?
        .ok_or_else(|| failure("materialization_failed", commit_lsn))?;
    let edge_delete_expected = counts
        .get_by_name::<i64, &str>("edge_delete_expected")
        .map_err(|_| failure("materialization_failed", commit_lsn))?
        .ok_or_else(|| failure("materialization_failed", commit_lsn))?;
    let edge_deleted = counts
        .get_by_name::<i64, &str>("edge_deleted")
        .map_err(|_| failure("materialization_failed", commit_lsn))?
        .ok_or_else(|| failure("materialization_failed", commit_lsn))?;
    let edge_upsert_expected = counts
        .get_by_name::<i64, &str>("edge_upsert_expected")
        .map_err(|_| failure("materialization_failed", commit_lsn))?
        .ok_or_else(|| failure("materialization_failed", commit_lsn))?;
    let edge_upserted = counts
        .get_by_name::<i64, &str>("edge_upserted")
        .map_err(|_| failure("materialization_failed", commit_lsn))?
        .ok_or_else(|| failure("materialization_failed", commit_lsn))?;
    if effect_inserted != effect_expected
        || edge_deleted != edge_delete_expected
        || edge_upserted != edge_upsert_expected
        || effect_inserted != expected_effect_count
        || edge_deleted != expected_edge_delete_count
        || edge_upserted != expected_edge_upsert_count
    {
        return Err(failure("materialization_failed", commit_lsn));
    }
    Ok(())
}

/// `effect_bases` holds the buckets of a row before its transaction when a
/// registry activation in that transaction rewrote the retained edges. Effects
/// compare the final membership with that base. Edge writes replace the current
/// edges. On return, it holds the base of every impacted row.
fn materialize_impacts(
    client: &mut SpiClient<'_>,
    target: ProjectionTarget<'_>,
    transaction: &WalTransaction,
    registry: &[TableRegistration],
    impacts: Vec<ImpactedRow>,
    effect_bases: &mut HashMap<(String, String), Vec<String>>,
) -> Result<i64, PoisonFailure> {
    if let ProjectionTarget::Candidate {
        bootstrap_id,
        registry_generation,
    } = target
    {
        let records = impacts
            .iter()
            .map(|impact| {
                let registration = registry
                    .get(impact.registration_index)
                    .ok_or_else(|| failure("validation_failed", transaction.commit_lsn))?;
                Ok((registration.relation_id.clone(), impact.record_id.clone()))
            })
            .collect::<Result<Vec<_>, _>>()?;
        reconcile_candidate_membership_records(
            client,
            bootstrap_id,
            registry_generation,
            registry,
            &records,
        )
        .map_err(|_| failure("scope_evaluation_failed", transaction.commit_lsn))?;
        return Ok(0);
    }
    let ProjectionTarget::Active { stream_generation } = target else {
        unreachable!();
    };

    let counts = persist_active_impacts(
        client,
        stream_generation,
        transaction,
        registry,
        &impacts,
        effect_bases,
        None,
    )?;
    Ok(counts
        .by_source
        .get(&transaction.commit_lsn)
        .copied()
        .unwrap_or_default())
}

type Memberships = HashMap<(usize, String), Vec<String>>;
type MembershipPlans<'conn> = HashMap<usize, Option<pgrx::spi::PreparedStatement<'conn>>>;

fn evaluate_memberships<'conn>(
    client: &SpiClient<'conn>,
    registry: &[TableRegistration],
    impact_chunk: &[ImpactedRow],
    plans: &mut MembershipPlans<'conn>,
    desired_memberships: &mut Memberships,
    commit_lsn: u64,
) -> Result<(), PoisonFailure> {
    let mut record_ids_by_registration = HashMap::<usize, Vec<String>>::new();
    for impact in impact_chunk
        .iter()
        .filter(|impact| impact.operation != ChangeOperation::Delete)
    {
        record_ids_by_registration
            .entry(impact.registration_index)
            .or_default()
            .push(impact.record_id.clone());
    }
    for (registration_index, record_ids) in record_ids_by_registration {
        let registration = registry
            .get(registration_index)
            .ok_or_else(|| failure("validation_failed", commit_lsn))?;
        let memberships = crate::materialize::resolve_membership_with_plan(
            client,
            registration,
            &record_ids,
            plans.entry(registration_index).or_default(),
        )
        .map_err(|_| failure("scope_evaluation_failed", commit_lsn))?;
        for (record_id, scopes) in memberships {
            if desired_memberships
                .insert((registration_index, record_id), scopes)
                .is_some()
            {
                return Err(failure("scope_evaluation_failed", commit_lsn));
            }
        }
    }

    Ok(())
}

#[derive(Default)]
struct EffectSummary {
    by_source: HashMap<u64, i64>,
    scopes: HashSet<String>,
}

fn persist_active_impacts(
    client: &mut SpiClient<'_>,
    stream_generation: &str,
    transaction: &WalTransaction,
    registry: &[TableRegistration],
    impacts: &[ImpactedRow],
    effect_bases: &mut HashMap<(String, String), Vec<String>>,
    mut evaluated: Option<Memberships>,
) -> Result<EffectSummary, PoisonFailure> {
    let mut counts = EffectSummary::default();
    let batch = evaluated.is_some();
    let mut plans = MembershipPlans::new();
    let mut next_effect_ordinals: HashMap<(u64, u64, String), i32> = HashMap::new();
    for impact_chunk in impacts.chunks(JSONB_BATCH_SIZE) {
        let impact_keys = impact_chunk
            .iter()
            .map(|impact| {
                serde_json::json!({
                    "table_name": registry[impact.registration_index].table_name,
                    "record_id": impact.record_id,
                })
            })
            .collect::<Vec<_>>();
        let mut existing_buckets = HashMap::<(String, String), Vec<String>>::new();
        let existing_rows = client
            .select(
                "SELECT edge.table_name, edge.record_id, edge.bucket_id
                     FROM synchro.sync_bucket_edges edge
                     JOIN jsonb_to_recordset($1::jsonb) AS impact(table_name text, record_id text)
                       ON impact.table_name = edge.table_name
                      AND impact.record_id = edge.record_id
                     ORDER BY edge.table_name, edge.record_id, edge.bucket_id",
                None,
                &[pgrx::JsonB(serde_json::Value::Array(impact_keys)).into()],
            )
            .map_err(|_| failure("scope_evaluation_failed", transaction.commit_lsn))?;
        for row in existing_rows {
            let table_name = row
                .get_by_name::<String, &str>("table_name")
                .map_err(|_| failure("scope_evaluation_failed", transaction.commit_lsn))?
                .ok_or_else(|| failure("scope_evaluation_failed", transaction.commit_lsn))?;
            let record_id = row
                .get_by_name::<String, &str>("record_id")
                .map_err(|_| failure("scope_evaluation_failed", transaction.commit_lsn))?
                .ok_or_else(|| failure("scope_evaluation_failed", transaction.commit_lsn))?;
            if let Some(bucket_id) = row
                .get_by_name::<String, &str>("bucket_id")
                .map_err(|_| failure("scope_evaluation_failed", transaction.commit_lsn))?
            {
                existing_buckets
                    .entry((table_name, record_id))
                    .or_default()
                    .push(bucket_id);
            }
        }

        let mut desired_memberships = match evaluated.take() {
            Some(memberships) => memberships,
            None => {
                let mut memberships = Memberships::new();
                evaluate_memberships(
                    client,
                    registry,
                    impact_chunk,
                    &mut plans,
                    &mut memberships,
                    transaction.commit_lsn,
                )?;
                memberships
            }
        };
        let mut changelog_effects = Vec::new();
        let mut edge_deletes = Vec::new();
        let mut edge_upserts = Vec::new();
        for impact in impact_chunk {
            let registration = &registry[impact.registration_index];
            let effect_count = counts.by_source.entry(impact.commit_lsn).or_default();
            let mut existing = existing_buckets
                .remove(&(registration.table_name.clone(), impact.record_id.clone()))
                .unwrap_or_default();
            let mut desired = if impact.operation == ChangeOperation::Delete {
                Vec::new()
            } else {
                desired_memberships
                    .remove(&(impact.registration_index, impact.record_id.clone()))
                    .ok_or_else(|| failure("scope_evaluation_failed", transaction.commit_lsn))?
            };
            desired.sort();
            desired.dedup();
            existing.sort();
            existing.dedup();
            let effect_base = effect_bases
                .entry((registration.relation_id.clone(), impact.record_id.clone()))
                .or_insert_with(|| existing.clone());

            let mut entries = build_edge_diff_entries(
                &registration.table_name,
                &impact.record_id,
                impact.operation,
                effect_base,
                &desired,
            );
            if !impact.direct_change {
                entries.retain(|entry| entry.operation != ChangeOperation::Update);
            }
            entries.sort_by(|left, right| {
                left.bucket_id
                    .cmp(&right.bucket_id)
                    .then_with(|| left.operation.to_i16().cmp(&right.operation.to_i16()))
            });
            let mut local_effects = Vec::new();
            let mut local_edge_deletes = Vec::new();
            let mut local_edge_upserts = Vec::new();
            for entry in &entries {
                let next_effect_ordinal = next_effect_ordinals
                    .entry((
                        impact.commit_lsn,
                        impact.event_ordinal,
                        entry.bucket_id.clone(),
                    ))
                    .or_insert(0);
                let effect_ordinal = *next_effect_ordinal;
                *next_effect_ordinal = next_effect_ordinal
                    .checked_add(1)
                    .ok_or_else(|| failure("validation_failed", transaction.commit_lsn))?;
                let projection_image = if entry.operation == ChangeOperation::Delete {
                    impact.delete_projection_image
                } else {
                    Some("after")
                };
                if batch && counts.scopes.len() <= crate::wakeup::MAX_BATCH_KEYS {
                    counts.scopes.insert(entry.bucket_id.clone());
                }
                let write_ordinal = *effect_count;
                let event_ordinal = i64::try_from(impact.event_ordinal)
                    .map_err(|_| failure("validation_failed", transaction.commit_lsn))?;
                local_effects.push(serde_json::json!({
                    "commit_lsn": format_lsn(impact.commit_lsn),
                    "write_ordinal": write_ordinal,
                    "bucket_id": entry.bucket_id,
                    "table_name": entry.table_name,
                    "record_id": entry.record_id,
                    "operation": entry.operation.to_i16(),
                    "event_ordinal": event_ordinal,
                    "effect_ordinal": effect_ordinal,
                    "relation_id": registration.relation_id,
                    "row_version": impact.row_version,
                    "projection_image": projection_image,
                }));
                *effect_count = effect_count
                    .checked_add(1)
                    .ok_or_else(|| failure("validation_failed", transaction.commit_lsn))?;
            }
            let diff = diff_bucket_sets(&existing, &desired);
            if impact.operation == ChangeOperation::Delete {
                for bucket_id in diff.removed {
                    local_edge_deletes.push(serde_json::json!({
                        "table_name": registration.table_name,
                        "record_id": impact.record_id,
                        "bucket_id": bucket_id,
                    }));
                }
            } else {
                let digest = impact
                    .digest
                    .ok_or_else(|| failure("materialization_failed", transaction.commit_lsn))?;
                let checksum_hex = digest.to_lower_hex();
                let pk_json = crate::pull::row_primary_key_json(registration, &impact.record_id)
                    .map_err(|_| failure("materialization_failed", transaction.commit_lsn))?;
                let canonical = crate::pull::canonical_table(registration)
                    .map_err(|_| failure("materialization_failed", transaction.commit_lsn))?;
                let pk_json_str = serde_json::to_string(&pk_json)
                    .map_err(|_| failure("materialization_failed", transaction.commit_lsn))?;
                let identity = synchro_core::checksum::row_identity(&canonical, &pk_json_str)
                    .map_err(|_| failure("materialization_failed", transaction.commit_lsn))?;
                let row_identity_hex = lower_hex(identity.as_bytes());
                for bucket_id in diff.added.iter().chain(diff.kept.iter()) {
                    local_edge_upserts.push(serde_json::json!({
                        "relation_id": registration.relation_id,
                        "table_name": registration.table_name,
                        "record_id": impact.record_id,
                        "bucket_id": bucket_id,
                        "checksum_hex": checksum_hex,
                        "row_version": impact.row_version,
                        "row_identity_hex": row_identity_hex,
                    }));
                }
                for bucket_id in diff.removed {
                    local_edge_deletes.push(serde_json::json!({
                        "table_name": registration.table_name,
                        "record_id": impact.record_id,
                        "bucket_id": bucket_id,
                    }));
                }
            }
            if local_effects.len() > JSONB_BATCH_SIZE
                || local_edge_deletes.len() > JSONB_BATCH_SIZE
                || local_edge_upserts.len() > JSONB_BATCH_SIZE
            {
                return Err(failure("scope_evaluation_failed", transaction.commit_lsn));
            }
            if local_effects.len() > JSONB_BATCH_SIZE - changelog_effects.len()
                || local_edge_deletes.len() > JSONB_BATCH_SIZE - edge_deletes.len()
                || local_edge_upserts.len() > JSONB_BATCH_SIZE - edge_upserts.len()
            {
                persist_impact_batch(
                    client,
                    stream_generation,
                    transaction.commit_lsn,
                    &changelog_effects,
                    &edge_deletes,
                    &edge_upserts,
                )?;
                changelog_effects.clear();
                edge_deletes.clear();
                edge_upserts.clear();
            }
            changelog_effects.extend(local_effects);
            edge_deletes.extend(local_edge_deletes);
            edge_upserts.extend(local_edge_upserts);
        }

        if !desired_memberships.is_empty() || !existing_buckets.is_empty() {
            return Err(failure("scope_evaluation_failed", transaction.commit_lsn));
        }
        persist_impact_batch(
            client,
            stream_generation,
            transaction.commit_lsn,
            &changelog_effects,
            &edge_deletes,
            &edge_upserts,
        )?;
    }
    Ok(counts)
}

fn activate_generations(
    client: &mut SpiClient<'_>,
    active_generation: i64,
    activations: &[i64],
    commit_lsn: u64,
    end_lsn: u64,
) -> Result<i64, PoisonFailure> {
    let Some(final_generation) = activations.last().copied() else {
        return Ok(active_generation);
    };
    crate::registry::acquire_registry_write_lock(client)
        .map_err(|_| failure("validation_failed", commit_lsn))?;
    crate::registry::remove_retired_capture_configuration(
        client,
        active_generation,
        final_generation,
    )
    .map_err(|_| failure("validation_failed", commit_lsn))?;
    let superseded = client
        .update(
            "UPDATE synchro.sync_registry_generations
             SET state = 'superseded'
             WHERE generation = $1 AND state = 'active'",
            None,
            &[active_generation.into()],
        )
        .map_err(|_| failure("validation_failed", commit_lsn))?
        .len();
    if superseded != 1 {
        return Err(failure("validation_failed", commit_lsn));
    }
    for generation in activations {
        let state = if *generation == final_generation {
            "active"
        } else {
            "superseded"
        };
        let updated = client
            .update(
                "UPDATE synchro.sync_registry_generations
                 SET state = $2, activated_at = now(),
                     activation_commit_lsn = $3::pg_lsn,
                     activation_end_lsn = $4::pg_lsn
                 WHERE generation = $1 AND state = 'pending' AND validated",
                None,
                &[
                    (*generation).into(),
                    state.into(),
                    format_lsn(commit_lsn).as_str().into(),
                    format_lsn(end_lsn).as_str().into(),
                ],
            )
            .map_err(|_| failure("validation_failed", commit_lsn))?
            .len();
        if updated != 1 {
            return Err(failure("validation_failed", commit_lsn));
        }
    }
    crate::schema::publish_schema_manifest(client)
        .map_err(|_| failure("materialization_failed", commit_lsn))?;
    // The digest migration must follow publication. schema_hash_for_generation
    // resolves the newest manifest at or below a generation, so migrating before
    // publication computes every digest against the outgoing manifest and leaves
    // it stale. Schema publication migrates after it records its manifest.
    crate::materialize::migrate_schema_digests(client, final_generation)
        .map_err(|_| failure("materialization_failed", commit_lsn))?;
    Ok(final_generation)
}

fn advance_slot(
    slot: &str,
    commit_lsn: u64,
    end_lsn: u64,
    worker_role_oid: pg_sys::Oid,
) -> Result<(), PoisonFailure> {
    acknowledge_slot(slot, end_lsn, worker_role_oid)
        .map_err(|()| failure("transaction_commit_failed", commit_lsn))
}

fn acknowledge_slot(slot: &str, target: u64, worker_role_oid: pg_sys::Oid) -> Result<(), ()> {
    let requested = format_lsn(target);
    let intent_id = run_worker_transaction(|| {
        Spi::connect_mut(|client| {
            activate_worker_role_in_transaction(client, worker_role_oid).map_err(|_| ())?;
            client
                .update(
                    "INSERT INTO synchro.sync_slot_operations (
                         slot_name, operation_kind, stream_generation,
                         expected_previous_lsn, target_lsn, state
                     )
                     SELECT $1::name, 'advance_active', stream_generation,
                            COALESCE(acknowledged_end_lsn, generation_start_lsn),
                            $2::pg_lsn, 'pending'
                     FROM synchro.sync_wal_progress
                     WHERE singleton AND processed_end_lsn >= $2::pg_lsn
                       AND COALESCE(acknowledged_end_lsn, generation_start_lsn) <= $2::pg_lsn
                     RETURNING operation_id::text AS operation_id",
                    None,
                    &[slot.into(), requested.as_str().into()],
                )
                .map_err(|_| ())?
                .first()
                .get_by_name::<String, &str>("operation_id")
                .map_err(|_| ())?
                .ok_or(())
        })
    })?;
    run_replication_transaction(worker_role_oid, || {
        Spi::connect_mut(|client| {
            let actual = client
                .select(
                    "SELECT end_lsn::text AS end_lsn
                     FROM pg_catalog.pg_replication_slot_advance($1, $2::pg_lsn)",
                    None,
                    &[slot.into(), requested.as_str().into()],
                )
                .map_err(|_| ())?
                .first()
                .get_by_name::<String, &str>("end_lsn")
                .map_err(|_| ())?
                .and_then(|value| parse_lsn(&value))
                .ok_or(())?;
            if actual != target {
                return Err(());
            }
            activate_worker_role_in_transaction(client, worker_role_oid).map_err(|_| ())?;
            let updated = client
                .update(
                    "UPDATE synchro.sync_wal_progress
                     SET acknowledged_end_lsn = $1::pg_lsn, updated_at = now()
                     WHERE singleton
                       AND processed_end_lsn >= $1::pg_lsn
                       AND COALESCE(acknowledged_end_lsn, generation_start_lsn) <= $1::pg_lsn",
                    None,
                    &[requested.as_str().into()],
                )
                .map_err(|_| ())?
                .len();
            if updated != 1 {
                return Err(());
            }
            finish_slot_operation_intent(client, &intent_id, "completed").map_err(|_| ())?;
            Ok(())
        })
    })
}

fn record_idle_progress(
    client: &mut SpiClient<'_>,
    target: u64,
    row_limited: bool,
    heartbeat_limit_seconds: i32,
    max_wal_lag_bytes: i32,
) -> Result<bool, String> {
    let updated = client
        .update(
            "UPDATE synchro.sync_wal_progress progress
             SET processed_end_lsn = $1::pg_lsn, updated_at = now()
             FROM synchro.sync_runtime_state runtime
             WHERE progress.singleton
               AND runtime.singleton
               AND progress.stream_generation = runtime.stream_generation
               AND progress.processed_end_lsn <= $1::pg_lsn
               AND (
                   progress.processed_end_lsn < $1::pg_lsn
                   OR progress.processed_end_lsn
                      > COALESCE(progress.acknowledged_end_lsn, progress.generation_start_lsn)
               )
               AND NOT EXISTS (
                   SELECT 1
                   FROM synchro.sync_wal_poison poison
                   WHERE poison.lifecycle = 'active'
                     AND poison.stream_generation = progress.stream_generation
               )
               AND NOT EXISTS (
                   SELECT 1
                   FROM synchro.sync_stream_resets reset
                   WHERE reset.operation_kind = 'projection_bootstrap'
                     AND reset.lifecycle = 'catching_up'
                     AND reset.source_stream_generation = progress.stream_generation
                     AND reset.activation_barrier IS NOT NULL
                     AND $1::pg_lsn > reset.activation_barrier
               )
               AND (
                   $2::boolean
                   OR progress.processed_end_lsn
                      > COALESCE(progress.acknowledged_end_lsn, progress.generation_start_lsn)
                   OR progress.updated_at <= now() - ($3::integer * interval '500 milliseconds')
                   OR pg_catalog.pg_wal_lsn_diff(
                          pg_catalog.pg_current_wal_lsn(),
                          COALESCE(progress.acknowledged_end_lsn, progress.generation_start_lsn)
                      ) * 2 >= $4::integer
               )
             RETURNING progress.processed_end_lsn::text AS processed_end_lsn",
            None,
            &[
                format_lsn(target).as_str().into(),
                row_limited.into(),
                heartbeat_limit_seconds.into(),
                max_wal_lag_bytes.into(),
            ],
        )
        .map_err(|_| "recording idle WAL progress failed".to_string())?
        .len();
    Ok(updated == 1)
}

#[cfg(any(test, feature = "pg_test"))]
pub(super) fn record_idle_progress_for_test(
    client: &mut SpiClient<'_>,
    target: u64,
    row_limited: bool,
    heartbeat_limit_seconds: i32,
    max_wal_lag_bytes: i32,
) -> Result<bool, String> {
    record_idle_progress(
        client,
        target,
        row_limited,
        heartbeat_limit_seconds,
        max_wal_lag_bytes,
    )
}

fn acknowledge_idle_progress(
    slot: &str,
    target: u64,
    row_limited: bool,
    worker_role_oid: pg_sys::Oid,
) -> Result<(), PollFailure> {
    let heartbeat_limit_seconds = crate::MAX_WORKER_HEARTBEAT_AGE_SECONDS_GUC.get();
    let max_wal_lag_bytes = crate::MAX_WAL_LAG_BYTES_GUC.get();
    let recorded = run_worker_transaction(|| {
        Spi::connect_mut(|client| {
            activate_worker_role_in_transaction(client, worker_role_oid)?;
            record_idle_progress(
                client,
                target,
                row_limited,
                heartbeat_limit_seconds,
                max_wal_lag_bytes,
            )
        })
    })
    .map_err(|_| PollFailure::Transient("idle_progress"))?;
    if !recorded {
        return Ok(());
    }
    acknowledge_slot(slot, target, worker_role_oid)
        .map_err(|()| PollFailure::Transient("slot_advance"))
}

fn persist_poison(failure: PoisonFailure) -> Result<(), String> {
    run_worker_transaction(|| {
        Spi::connect_mut(|client| {
            let stream = active_stream_generation(client)?;
            retire_prior_generation_poison(client, &stream)?;
            client
                .update(
                    "INSERT INTO synchro.sync_wal_poison (
                          stream_generation, commit_lsn, failure_class,
                          failure_detail, relation_id, lifecycle, poisoned_at, attempt_count
                      )
                       SELECT $1, $2::pg_lsn, $3, $4, $5::uuid, 'active', now(), 1
                      WHERE NOT EXISTS (
                          SELECT 1
                          FROM synchro.sync_wal_poison
                          WHERE lifecycle = 'active' AND stream_generation = $1
                      )",
                    None,
                    &[
                        stream.as_str().into(),
                        format_lsn(failure.commit_lsn).as_str().into(),
                        failure.class.into(),
                        failure.detail.as_str().into(),
                        failure.relation_id.as_deref().into(),
                    ],
                )
                .map_err(|_| "persisting WAL poison failed".to_string())?;
            if let Some(commit_timestamp) = failure.commit_timestamp {
                client
                    .update(
                        "UPDATE synchro.sync_wal_worker_state
                         SET oldest_unmaterialized_commit_timestamp =
                                 '2000-01-01 00:00:00+00'::timestamptz
                                 + ($1::bigint * interval '1 microsecond'),
                             wal_observed_at = now(),
                             updated_at = now()
                         WHERE worker_id = $2",
                        None,
                        &[commit_timestamp.into(), WORKER_ID.into()],
                    )
                    .map_err(|_| "persisting WAL lag observation failed".to_string())?;
            }
            Ok(())
        })
    })
}

fn record_oldest_unmaterialized_commit(
    commit_timestamp: Option<i64>,
    worker_role_oid: pg_sys::Oid,
) -> Result<(), String> {
    run_worker_transaction(|| {
        Spi::connect_mut(|client| {
            activate_worker_role_in_transaction(client, worker_role_oid)?;
            client
                .update(
                    "UPDATE synchro.sync_wal_worker_state w
                     SET oldest_unmaterialized_commit_timestamp = observed.commit_timestamp,
                         wal_observed_at = now(),
                         updated_at = now()
                     FROM (
                         SELECT CASE
                                    WHEN $1::bigint IS NULL THEN NULL
                                    ELSE '2000-01-01 00:00:00+00'::timestamptz
                                         + ($1::bigint * interval '1 microsecond')
                                END AS commit_timestamp
                     ) observed
                     WHERE w.worker_id = $2
                       AND (
                           w.wal_observed_at IS NULL
                           OR w.oldest_unmaterialized_commit_timestamp
                              IS DISTINCT FROM observed.commit_timestamp
                       )",
                    None,
                    &[commit_timestamp.into(), WORKER_ID.into()],
                )
                .map_err(|_| "recording WAL lag observation failed".to_string())?;
            Ok(())
        })
    })
}

fn infer_transaction_relation_id(transaction: &WalTransaction) -> Option<String> {
    run_worker_transaction(|| {
        Spi::connect(|client| {
            let generation = active_registry_generation(client)?;
            let registry = load_registry_generation_for_worker(client, generation)
                .map_err(|error| format!("loading active registry failed: {error}"))?;
            let mut relation_ids = transaction
                .events
                .iter()
                .map(|event| &event.relation)
                .chain(
                    transaction
                        .truncates
                        .iter()
                        .map(|truncate| &truncate.relation),
                )
                .filter_map(|relation| {
                    find_registration(&registry, relation)
                        .map(|registration| registration.relation_id.clone())
                });
            let first = relation_ids.next();
            if first
                .as_ref()
                .is_some_and(|relation_id| relation_ids.any(|next| next != *relation_id))
            {
                return Ok::<Option<String>, String>(None);
            }
            Ok::<Option<String>, String>(first)
        })
    })
    .ok()
    .flatten()
}

fn repair_same_position_poison(
    client: &mut SpiClient<'_>,
    stream_generation: &str,
    commit_lsn: u64,
) -> Result<(), PoisonFailure> {
    client
        .update(
            "UPDATE synchro.sync_wal_poison
             SET lifecycle = 'repaired', resolved_at = now(),
                 attempt_count = attempt_count + 1
             WHERE lifecycle = 'active'
               AND retry_requested_at IS NOT NULL
               AND stream_generation = $1
               AND commit_lsn = $2::pg_lsn
               AND failure_class <> 'truncate_unsupported'",
            None,
            &[
                stream_generation.into(),
                format_lsn(commit_lsn).as_str().into(),
            ],
        )
        .map_err(|_| failure("materialization_failed", commit_lsn))?;
    Ok(())
}

pub(crate) fn retire_prior_generation_poison(
    client: &mut SpiClient<'_>,
    stream_generation: &str,
) -> Result<usize, String> {
    client
        .update(
            "UPDATE synchro.sync_wal_poison
             SET lifecycle = 'reset', resolved_at = now()
             WHERE lifecycle = 'active' AND stream_generation <> $1",
            None,
            &[stream_generation.into()],
        )
        .map(|updated| updated.len())
        .map_err(|_| "retiring prior stream WAL poison failed".to_string())
}

fn retire_prior_generation_poison_for_worker(
    stream_generation: &str,
    worker_role_oid: pg_sys::Oid,
) -> Result<usize, String> {
    run_worker_transaction(|| {
        Spi::connect_mut(|client| {
            activate_worker_role_in_transaction(client, worker_role_oid)?;
            retire_prior_generation_poison(client, stream_generation)
        })
    })
}

#[cfg(feature = "pg_test")]
pub(crate) fn active_poison_state(stream_generation: &str) -> Result<(bool, bool), String> {
    run_worker_transaction(|| {
        Spi::connect_mut(|client| load_active_poison_state(client, stream_generation))
    })
}

fn load_active_poison_state(
    client: &mut SpiClient<'_>,
    stream_generation: &str,
) -> Result<(bool, bool), String> {
    let row = client
        .select(
            "SELECT EXISTS (
                  SELECT 1
                  FROM synchro.sync_wal_poison
                  WHERE lifecycle = 'active' AND stream_generation = $1
              ) AS active,
              EXISTS (
                  SELECT 1 FROM synchro.sync_wal_poison
                  WHERE lifecycle = 'active'
                    AND stream_generation = $1
                    AND retry_requested_at IS NOT NULL
                    AND failure_class <> 'truncate_unsupported'
              ) AS repairable",
            None,
            &[stream_generation.into()],
        )
        .map_err(|_| "loading WAL poison failed".to_string())?
        .first();
    let active = row
        .get_by_name::<bool, &str>("active")
        .map_err(|_| "loading WAL poison failed".to_string())?
        .unwrap_or(true);
    let repairable = row
        .get_by_name::<bool, &str>("repairable")
        .map_err(|_| "loading WAL poison failed".to_string())?
        .unwrap_or(false);
    Ok((active, repairable))
}

fn heartbeat(state: &str, worker_role_oid: pg_sys::Oid) -> Result<(), String> {
    let max_worker_heartbeat_age_seconds = crate::MAX_WORKER_HEARTBEAT_AGE_SECONDS_GUC.get();
    run_worker_transaction(|| {
        Spi::connect_mut(|client| {
            activate_worker_role_in_transaction(client, worker_role_oid)?;
            client
                .update(
                    "UPDATE synchro.sync_wal_worker_state w
                     SET state = $1,
                         registry_generation = p.registry_generation,
                         materialized_commit_lsn = p.materialized_commit_lsn,
                         materialized_end_lsn = p.materialized_end_lsn,
                         heartbeat_at = now(), updated_at = now()
                     FROM synchro.sync_wal_progress p
                     WHERE w.worker_id = $2 AND p.singleton = true
                       AND (
                           w.state IS DISTINCT FROM $1
                           OR w.registry_generation IS DISTINCT FROM p.registry_generation
                           OR w.materialized_commit_lsn IS DISTINCT FROM p.materialized_commit_lsn
                           OR w.materialized_end_lsn IS DISTINCT FROM p.materialized_end_lsn
                           OR w.heartbeat_at <= now() - ($3::integer * interval '500 milliseconds')
                       )",
                    None,
                    &[
                        state.into(),
                        WORKER_ID.into(),
                        max_worker_heartbeat_age_seconds.into(),
                    ],
                )
                .map_err(|_| "updating worker heartbeat failed".to_string())?;
            Ok(())
        })
    })
}

fn active_stream_generation(client: &SpiClient<'_>) -> Result<String, String> {
    client
        .select(
            "SELECT stream_generation::text AS stream_generation
             FROM synchro.sync_runtime_state WHERE singleton = true",
            None,
            &[],
        )
        .map_err(|_| "loading stream generation failed".to_string())?
        .first()
        .get_by_name::<String, &str>("stream_generation")
        .map_err(|_| "loading stream generation failed".to_string())?
        .ok_or_else(|| "stream generation is unavailable".to_string())
}

fn active_registry_generation(client: &SpiClient<'_>) -> Result<i64, String> {
    client
        .select(
            "SELECT generation
             FROM synchro.sync_registry_generations
             WHERE state = 'active' AND validated",
            None,
            &[],
        )
        .map_err(|_| "loading registry generation failed".to_string())?
        .first()
        .get_by_name::<i64, &str>("generation")
        .map_err(|_| "loading registry generation failed".to_string())?
        .filter(|generation| *generation > 0)
        .ok_or_else(|| "active registry generation is unavailable".to_string())
}

fn find_registration<'a>(
    registry: &'a [TableRegistration],
    relation: &RelationKey,
) -> Option<&'a TableRegistration> {
    registry.iter().find(|registration| {
        registration.physical_schema == relation.namespace
            && registration.physical_relation == relation.name
            && registration.physical_relation_oid == relation.oid
    })
}

fn registered_id(image: &TupleImage, column: &str) -> Result<String, String> {
    match image.get(column) {
        Some(TupleValue::Text(bytes)) => std::str::from_utf8(bytes)
            .ok()
            .map(String::from)
            .ok_or_else(|| "registered identity is invalid".to_string()),
        Some(TupleValue::Binary(_)) => Err("binary registered identity is unsupported".to_string()),
        _ => Err("registered identity is missing".to_string()),
    }
}

fn operation_name(operation: ChangeOperation) -> &'static str {
    match operation {
        ChangeOperation::Insert => "insert",
        ChangeOperation::Update => "update",
        ChangeOperation::Delete => "delete",
    }
}

const fn operation_rank(operation: ChangeOperation) -> u8 {
    match operation {
        ChangeOperation::Delete => 0,
        ChangeOperation::Insert | ChangeOperation::Update => 1,
    }
}

fn parse_lsn(value: &str) -> Option<u64> {
    let (high, low) = value.split_once('/')?;
    let high = u64::from_str_radix(high, 16).ok()?;
    let low = u64::from_str_radix(low, 16).ok()?;
    high.checked_shl(32)?.checked_add(low)
}

fn format_lsn(value: u64) -> String {
    format!("{:X}/{:08X}", value >> 32, value & 0xffff_ffff)
}

fn failure(class: &'static str, commit_lsn: u64) -> PoisonFailure {
    let detail = match class {
        "decode_failed" => "WAL decoding failed",
        "validation_failed" => "WAL validation failed",
        "fence_correlation_failed" => "WAL fence correlation failed",
        "materialization_failed" => "WAL materialization failed",
        "projection_write_failed" => "WAL projection write failed",
        "scope_evaluation_failed" => "WAL scope evaluation failed",
        "transaction_commit_failed" => "WAL transaction commit failed",
        "truncate_unsupported" => "WAL transaction truncated a registered relation",
        "registered_relation_drift" => "registered relation metadata drifted",
        "activation_barrier" => "WAL processing reached an activation barrier",
        _ => "WAL processing failed",
    };
    failure_with_detail(class, commit_lsn, detail)
}

fn failure_with_detail(class: &'static str, commit_lsn: u64, detail: &str) -> PoisonFailure {
    PoisonFailure {
        class,
        detail: bounded_poison_detail(detail),
        commit_lsn,
        relation_id: None,
        commit_timestamp: None,
    }
}

fn bounded_poison_detail(detail: &str) -> String {
    let mut end = detail.len().min(MAX_POISON_DETAIL_BYTES);
    while !detail.is_char_boundary(end) {
        end -= 1;
    }
    detail[..end].to_string()
}

fn run_worker_transaction<R, E, F: FnOnce() -> Result<R, E> + UnwindSafe + RefUnwindSafe>(
    body: F,
) -> Result<R, E> {
    unsafe {
        pg_sys::SetCurrentStatementStartTimestamp();
        pg_sys::StartTransactionCommand();
        pg_sys::PushActiveSnapshot(pg_sys::GetTransactionSnapshot());
    }
    let result = PgTryBuilder::new(body).execute();
    unsafe {
        pg_sys::PopActiveSnapshot();
        if result.is_ok() {
            let started = std::time::Instant::now();
            pg_sys::CommitTransactionCommand();
            wal_debug!(
                "synchro WAL transaction commit_us={}",
                started.elapsed().as_micros()
            );
        } else {
            pg_sys::AbortCurrentTransaction();
        }
    }
    result
}

fn run_replication_transaction<R, E, F: FnOnce() -> Result<R, E> + UnwindSafe + RefUnwindSafe>(
    worker_role_oid: pg_sys::Oid,
    body: F,
) -> Result<R, E> {
    activate_session_login();
    let result = run_worker_transaction(body);
    activate_worker_role(worker_role_oid);
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decode_failure_details_are_fixed_and_distinct() {
        let details = [
            decode_failure_detail(&DecodeError::UnexpectedEof),
            decode_failure_detail(&DecodeError::InvalidMessage(
                "synchro-decoded-value-marker".to_string(),
            )),
            decode_failure_detail(&DecodeError::TransactionTooLarge {
                max_bytes: 16_777_216,
                max_records: 10_000,
            }),
        ];

        assert_eq!(
            details[0],
            "WAL decoder found a truncated replication message"
        );
        assert_eq!(
            details[1],
            "WAL decoder rejected a malformed replication message"
        );
        assert_eq!(
            details[2],
            "WAL source transaction exceeds the decode limit of 16777216 bytes or 10000 payload records"
        );
        assert_eq!(details.iter().collect::<HashSet<_>>().len(), 3);
        assert!(!details[1].contains("synchro-decoded-value-marker"));
    }

    #[test]
    fn startup_slot_reconciliation_covers_every_boundary() {
        assert_eq!(
            startup_slot_reconciliation(20, 10, 20, 30),
            Ok(SlotReconciliation::Current)
        );
        assert_eq!(
            startup_slot_reconciliation(25, 10, 20, 30),
            Ok(SlotReconciliation::AdoptSlot(25))
        );
        assert_eq!(
            startup_slot_reconciliation(30, 10, 20, 30),
            Ok(SlotReconciliation::AdoptSlot(30))
        );
        assert!(startup_slot_reconciliation(40, 10, 20, 30).is_err());
        assert!(startup_slot_reconciliation(25, 10, 20, 20).is_err());
        assert_eq!(
            startup_slot_reconciliation(15, 10, 20, 30),
            Ok(SlotReconciliation::RestoreSlot(20))
        );
        assert_eq!(
            startup_slot_reconciliation(10, 10, 20, 30),
            Ok(SlotReconciliation::RestoreSlot(20))
        );
        assert!(startup_slot_reconciliation(5, 10, 20, 30).is_err());
    }

    #[test]
    fn idle_acknowledgement_target_uses_the_decoded_bound() {
        let limit = BATCH_SIZE as usize;
        assert_eq!(
            idle_acknowledgement_target(0, 100, None),
            Some((100, false))
        );
        assert_eq!(
            idle_acknowledgement_target(limit - 1, 100, Some(90)),
            Some((100, false))
        );
        assert_eq!(
            idle_acknowledgement_target(limit, 100, Some(90)),
            Some((90, true))
        );
        assert_eq!(idle_acknowledgement_target(limit, 100, None), None);
        assert_eq!(
            idle_acknowledgement_target(limit + 1, 100, Some(95)),
            Some((95, true))
        );
    }

    #[test]
    fn captured_row_deletion_uses_logical_field_identity() {
        let field = crate::registry::FieldRegistration {
            field_id: "field-deleted-at".to_string(),
            physical_column: "deleted_at".to_string(),
            portable_type: "datetime".to_string(),
            native_json: false,
            decimal_precision: None,
            decimal_scale: None,
            nullable: true,
            writable: false,
            primary_key: false,
            physical_type_oid: None,
            physical_typmod: None,
        };

        assert_eq!(
            captured_row_deleted(
                &[field],
                "deleted_at",
                &serde_json::json!({ "field-deleted-at": "2026-08-17T02:31:43.476060Z" }),
            ),
            Ok(true)
        );
    }

    #[test]
    fn poison_detail_stays_within_the_storage_bound() {
        let detail = format!("{}x", "a".repeat(MAX_POISON_DETAIL_BYTES));
        assert_eq!(
            bounded_poison_detail(&detail).len(),
            MAX_POISON_DETAIL_BYTES
        );
    }

    fn row_identities(identities: &[(&'static str, &str)]) -> Vec<(&'static str, String)> {
        identities
            .iter()
            .map(|(relation_id, key)| (*relation_id, (*key).to_string()))
            .collect()
    }

    #[test]
    fn fence_pairing_accepts_interleaved_row_identities() {
        let events = row_identities(&[
            ("child", "c1"),
            ("child", "c2"),
            ("parent", "p"),
            ("parent", "p"),
        ]);
        let fences = row_identities(&[
            ("child", "c1"),
            ("parent", "p"),
            ("child", "c2"),
            ("parent", "p"),
        ]);
        assert_eq!(
            pair_fences_by_row_identity(&events, &fences),
            Some(vec![0, 2, 1, 3])
        );
    }

    #[test]
    fn fence_pairing_keeps_the_order_of_repeated_row_events() {
        let events = row_identities(&[
            ("items", "a"),
            ("items", "b"),
            ("items", "a"),
            ("items", "a"),
        ]);
        let fences = row_identities(&[
            ("items", "a"),
            ("items", "a"),
            ("items", "b"),
            ("items", "a"),
        ]);
        assert_eq!(
            pair_fences_by_row_identity(&events, &fences),
            Some(vec![0, 2, 1, 3])
        );
    }

    #[test]
    fn fence_pairing_rejects_a_missing_row_fence() {
        let events = row_identities(&[("items", "a"), ("items", "b")]);
        assert_eq!(
            pair_fences_by_row_identity(&events, &row_identities(&[("items", "a")])),
            None
        );
        assert_eq!(
            pair_fences_by_row_identity(
                &events,
                &row_identities(&[("items", "b"), ("items", "b")])
            ),
            None
        );
    }

    #[test]
    fn fence_pairing_rejects_an_extra_row_fence() {
        let events = row_identities(&[("items", "a")]);
        assert_eq!(
            pair_fences_by_row_identity(
                &events,
                &row_identities(&[("items", "a"), ("items", "b")])
            ),
            None
        );
        let events = row_identities(&[("items", "a"), ("items", "b")]);
        assert_eq!(
            pair_fences_by_row_identity(
                &events,
                &row_identities(&[("items", "a"), ("items", "a")])
            ),
            None
        );
    }

    #[test]
    fn fence_pairing_separates_equal_keys_in_different_relations() {
        let events = row_identities(&[("child", "k"), ("parent", "k")]);
        assert_eq!(
            pair_fences_by_row_identity(
                &events,
                &row_identities(&[("parent", "k"), ("child", "k")])
            ),
            Some(vec![1, 0])
        );
        assert_eq!(
            pair_fences_by_row_identity(
                &events,
                &row_identities(&[("child", "k"), ("child", "k")])
            ),
            None
        );
    }

    #[test]
    fn synced_after_state_preserves_canonical_bytes_and_arrays_across_unchanged_toast() {
        let registration = TableRegistration {
            registry_generation: 1,
            relation_id: "rel-1".to_string(),
            registration_kind: RegistrationKind::Synced,
            table_id: "tbl-1".to_string(),
            primary_key_field_id: "f-id".to_string(),
            table_name: "docs".to_string(),
            physical_schema: "public".to_string(),
            physical_relation: "docs".to_string(),
            physical_relation_oid: 1,
            replica_identity: "f".to_string(),
            composition: synchro_core::contract::CompositionClass::SingleScope,
            membership_function: crate::registry::RegisteredFunction {
                oid: 1,
                schema: "public".to_string(),
                name: "docs_scopes".to_string(),
            },
            membership_function_fingerprint: Vec::new(),
            max_scope_fanout: 1,
            pk_column: "id".to_string(),
            pk_type: "uuid".to_string(),
            pk_portable_type: "string".to_string(),
            capture_key_columns: vec!["id".to_string()],
            updated_at_col: "updated_at".to_string(),
            deleted_at_col: "deleted_at".to_string(),
            push_policy: crate::registry::PushPolicy::Enabled,
            sync_columns: Vec::new(),
            exclude_columns: Vec::new(),
            has_updated_at: false,
            has_deleted_at: false,
            fields: vec![
                crate::registry::FieldRegistration {
                    field_id: "f-id".to_string(),
                    physical_column: "id".to_string(),
                    portable_type: "string".to_string(),
                    native_json: false,
                    decimal_precision: None,
                    decimal_scale: None,
                    nullable: false,
                    writable: false,
                    primary_key: true,
                    physical_type_oid: None,
                    physical_typmod: None,
                },
                crate::registry::FieldRegistration {
                    field_id: "f-title".to_string(),
                    physical_column: "title".to_string(),
                    portable_type: "string".to_string(),
                    native_json: false,
                    decimal_precision: None,
                    decimal_scale: None,
                    nullable: false,
                    writable: true,
                    primary_key: false,
                    physical_type_oid: None,
                    physical_typmod: None,
                },
                crate::registry::FieldRegistration {
                    field_id: "f-blob".to_string(),
                    physical_column: "blob".to_string(),
                    portable_type: "bytes".to_string(),
                    native_json: false,
                    decimal_precision: None,
                    decimal_scale: None,
                    nullable: true,
                    writable: true,
                    primary_key: false,
                    physical_type_oid: None,
                    physical_typmod: None,
                },
                crate::registry::FieldRegistration {
                    field_id: "f-tags".to_string(),
                    physical_column: "tags".to_string(),
                    portable_type: "json".to_string(),
                    native_json: false,
                    decimal_precision: None,
                    decimal_scale: None,
                    nullable: true,
                    writable: true,
                    primary_key: false,
                    physical_type_oid: None,
                    physical_typmod: None,
                },
            ],
            capture_fields: Vec::new(),
        };

        let persisted = CapturedRow {
            row_data: serde_json::json!({
                "f-id": "00000000-0000-4000-8000-000000000001",
                "f-title": "initial",
                "f-blob": "3q2-7w",
                "f-tags": "[\"alpha\",\"beta\"]"
            }),
            row_version: "1".to_string(),
            digest: synchro_core::checksum::Sha256Digest::from_lower_hex(&"0".repeat(64)).unwrap(),
            deleted: false,
            registry_generation: 1,
        };
        let prior = SyncedFoldState {
            row: SyncedRowRef::Existing(persisted.clone()),
            raw_by_column: serde_json::Map::new(),
            canonical_by_field: synced_canonical_state(&registration, &persisted).unwrap(),
        };

        // Cross-transaction update with unchanged TOAST bytea + PG array:
        // unchanged columns must stay in canonical_by_field and NEVER re-enter raw_by_column.
        let mut image = TupleImage::new();
        image.insert(
            "id".to_string(),
            TupleValue::Text(b"00000000-0000-4000-8000-000000000001".to_vec()),
        );
        image.insert("title".to_string(), TupleValue::Text(b"updated".to_vec()));
        image.insert("blob".to_string(), TupleValue::Unchanged);
        image.insert("tags".to_string(), TupleValue::Unchanged);

        let SyncedAfterState {
            raw_by_column: raw1,
            canonical_by_field: canonical1,
        } = synced_after_state(&registration, &image, Some(&prior)).unwrap();
        assert_eq!(raw1.get("title"), Some(&serde_json::json!("updated")));
        assert!(!raw1.contains_key("blob"));
        assert!(!raw1.contains_key("tags"));
        assert_eq!(canonical1.get("f-blob"), Some(&serde_json::json!("3q2-7w")));
        assert_eq!(
            canonical1.get("f-tags"),
            Some(&serde_json::json!("[\"alpha\",\"beta\"]"))
        );

        // Same-transaction follow-up changing blob to raw hex, then another unchanged update.
        let state1 = SyncedFoldState {
            row: SyncedRowRef::Pending(0),
            raw_by_column: raw1,
            canonical_by_field: canonical1,
        };
        let mut image2 = TupleImage::new();
        image2.insert(
            "id".to_string(),
            TupleValue::Text(b"00000000-0000-4000-8000-000000000001".to_vec()),
        );
        image2.insert("title".to_string(), TupleValue::Unchanged);
        image2.insert("blob".to_string(), TupleValue::Text(b"\\x0102".to_vec()));
        image2.insert("tags".to_string(), TupleValue::Unchanged);
        let SyncedAfterState {
            raw_by_column: raw2,
            canonical_by_field: canonical2,
        } = synced_after_state(&registration, &image2, Some(&state1)).unwrap();
        assert_eq!(raw2.get("blob"), Some(&serde_json::json!("\\x0102")));
        assert_eq!(raw2.get("title"), Some(&serde_json::json!("updated")));
        assert!(!canonical2.contains_key("f-blob"));
        assert_eq!(
            canonical2.get("f-tags"),
            Some(&serde_json::json!("[\"alpha\",\"beta\"]"))
        );

        let state2 = SyncedFoldState {
            row: SyncedRowRef::Pending(1),
            raw_by_column: raw2,
            canonical_by_field: canonical2,
        };
        let mut image3 = TupleImage::new();
        image3.insert(
            "id".to_string(),
            TupleValue::Text(b"00000000-0000-4000-8000-000000000001".to_vec()),
        );
        image3.insert("title".to_string(), TupleValue::Text(b"third".to_vec()));
        image3.insert("blob".to_string(), TupleValue::Unchanged);
        image3.insert("tags".to_string(), TupleValue::Unchanged);
        let SyncedAfterState {
            raw_by_column: raw3,
            canonical_by_field: canonical3,
        } = synced_after_state(&registration, &image3, Some(&state2)).unwrap();
        assert_eq!(raw3.get("blob"), Some(&serde_json::json!("\\x0102")));
        assert_eq!(
            canonical3.get("f-tags"),
            Some(&serde_json::json!("[\"alpha\",\"beta\"]"))
        );
    }
}
