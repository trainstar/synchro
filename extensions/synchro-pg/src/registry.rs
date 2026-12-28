use crate::capture_filter::{self, CaptureFilter};
use pgrx::prelude::*;
use pgrx::spi::{SpiClient, SpiHeapTupleData};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use synchro_core::contract::{normalize_portable_type_name, CompositionClass};

const DEFAULT_PUBLICATION_NAME: &str = "synchro_pub";
const PRIMARY_KEY_GUARD_TRIGGER: &str = "synchro_primary_key_guard";
const CAPTURE_FENCE_TRIGGER: &str = "synchro_capture_fence";
const CAPTURE_TRUNCATE_TRIGGER: &str = "synchro_capture_truncate_guard";
pub(crate) const REGISTRY_WRITE_LOCK_KEY: i64 = 0x7379_6e63;

/// Capture role for one registered physical relation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RegistrationKind {
    Synced,
    CaptureDependency,
}

impl RegistrationKind {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Synced => "synced",
            Self::CaptureDependency => "capture_dependency",
        }
    }

    fn parse(value: &str) -> Option<Self> {
        match value {
            "synced" => Some(Self::Synced),
            "capture_dependency" => Some(Self::CaptureDependency),
            _ => None,
        }
    }
}

/// Push policy for a registered table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PushPolicy {
    Enabled,
    ReadOnly,
}

impl PushPolicy {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Enabled => "enabled",
            Self::ReadOnly => "read_only",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "enabled" => Some(Self::Enabled),
            "read_only" => Some(Self::ReadOnly),
            _ => None,
        }
    }
}

/// In-memory representation of one immutable registry-generation entry.
///
/// `table_name` remains the client-visible logical table name. Physical SQL and
/// catalog work must use the schema-qualified physical identity fields.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableRegistration {
    pub registry_generation: i64,
    pub relation_id: String,
    pub registration_kind: RegistrationKind,
    pub table_id: String,
    pub primary_key_field_id: String,
    pub table_name: String,
    pub physical_schema: String,
    pub physical_relation: String,
    pub physical_relation_oid: u32,
    pub replica_identity: String,
    pub(crate) capture_filter: Option<CaptureFilter>,
    pub composition: CompositionClass,
    pub membership_function: RegisteredFunction,
    pub membership_function_fingerprint: Vec<u8>,
    pub max_scope_fanout: i32,
    pub pk_column: String,
    pub pk_type: String,
    pub pk_portable_type: String,
    pub capture_key_columns: Vec<String>,
    pub updated_at_col: String,
    pub deleted_at_col: String,
    pub push_policy: PushPolicy,
    pub sync_columns: Vec<String>,
    pub exclude_columns: Vec<String>,
    pub has_updated_at: bool,
    pub has_deleted_at: bool,
    pub fields: Vec<FieldRegistration>,
    pub capture_fields: Vec<CaptureFieldRegistration>,
}

impl TableRegistration {
    pub(crate) fn is_synced(&self) -> bool {
        self.registration_kind == RegistrationKind::Synced
    }

    pub(crate) fn is_capture_dependency(&self) -> bool {
        self.registration_kind == RegistrationKind::CaptureDependency
    }
}

/// An immutable catalog identity for a registered SQL function.
///
/// Runtime evaluation constructs a call from this catalog identity. It never
/// executes a caller-provided query string.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegisteredFunction {
    pub oid: u32,
    pub schema: String,
    pub name: String,
}

#[derive(Debug, Clone)]
pub(crate) struct MembershipDependency {
    pub dependency_relation_id: String,
    pub dependency_registration_kind: RegistrationKind,
    pub target_relation_id: String,
    pub target_table_id: String,
    pub impact_function: RegisteredFunction,
    pub max_impact_rows: i32,
    pub dependency_columns: Vec<String>,
}

pub(crate) struct LoadedRegistryGeneration {
    pub registrations: Vec<TableRegistration>,
    pub membership_dependencies: Vec<MembershipDependency>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FieldRegistration {
    pub field_id: String,
    pub physical_column: String,
    pub portable_type: String,
    pub native_json: bool,
    pub decimal_precision: Option<i32>,
    pub decimal_scale: Option<i32>,
    pub nullable: bool,
    pub writable: bool,
    pub primary_key: bool,
    pub physical_type_oid: Option<u32>,
    pub physical_typmod: Option<i32>,
}

/// Internal physical field metadata for a capture-only dependency projection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CaptureFieldRegistration {
    pub physical_column: String,
    pub portable_type: String,
    pub nullable: bool,
    pub capture_key: bool,
    pub physical_type_oid: Option<u32>,
    pub physical_typmod: Option<i32>,
}

#[derive(Debug, Clone)]
struct PhysicalRelation {
    schema: String,
    relation: String,
    oid: u32,
    replica_identity: String,
}

#[derive(Debug, Clone)]
struct PrimaryKey {
    column: String,
    sql_type: String,
    portable_type: String,
    type_oid: u32,
    database_generated: bool,
}

#[derive(Debug, Clone)]
struct CatalogRelation {
    physical: PhysicalRelation,
    privileges_valid: bool,
    rls_valid: bool,
    owner_oid: u32,
}

#[derive(Debug, Clone)]
struct CatalogColumn {
    physical_column: String,
    sql_type: String,
    type_oid: u32,
    typmod: i32,
    nullable: bool,
    identity: String,
    generated: String,
}

#[derive(Debug, Clone)]
struct CatalogPrimaryKey {
    column: String,
    not_null: bool,
    type_oid: u32,
    sql_type: String,
    key_count: i32,
    is_not_partial: bool,
    has_no_expressions: bool,
    is_immediate: bool,
    key_attnum: i32,
    replica_identity: String,
    identity: String,
    generated: String,
}

#[derive(Debug, Clone)]
struct CatalogTrigger {
    name: String,
    enabled: String,
    trigger_type: i32,
    argument_count: i32,
    function_name: String,
    definition: String,
}

#[derive(Debug, Clone)]
struct CatalogPublication {
    owner_oid: u32,
    all_tables: bool,
}

#[derive(Debug, Clone)]
struct CatalogFunction {
    function: RegisteredFunction,
    owner_oid: u32,
    returns_set: bool,
    volatility: String,
    security_definer: bool,
    language: String,
    function_kind: String,
    parsed_body: bool,
    fixed_path: bool,
    argument_count: i32,
    argument_defaults: i32,
    variadic: u32,
    first_argument_type_oid: Option<u32>,
    returns_text: bool,
    impact_arguments: bool,
    returns_row_ref: bool,
    acl_valid: bool,
    dependencies_valid: bool,
    fingerprint: Vec<u8>,
}

#[derive(Debug, Clone)]
struct StagedReconfiguration {
    generation: i64,
    sync_columns: Vec<String>,
    exclude_columns: Vec<String>,
}

struct GenerationCatalog {
    relations: std::collections::HashMap<u32, CatalogRelation>,
    columns: std::collections::HashMap<u32, Vec<CatalogColumn>>,
    primary_keys: std::collections::HashMap<u32, Vec<CatalogPrimaryKey>>,
    logical_id_kinds: std::collections::HashMap<String, String>,
    triggers: std::collections::HashMap<u32, Vec<CatalogTrigger>>,
    publication: Option<CatalogPublication>,
    publication_relations: std::collections::HashSet<u32>,
    functions: std::collections::HashMap<u32, CatalogFunction>,
    synchro_owner_oid: Option<u32>,
    staged_reconfigurations: std::collections::HashMap<String, StagedReconfiguration>,
    membership_limits: (i32, i32),
}

type ProjectionDependencies = std::collections::HashMap<u32, Vec<(u32, Vec<String>)>>;

#[derive(Debug, Clone)]
struct BaseGeneration {
    generation: i64,
    stream_generation: String,
}

#[derive(Debug, Clone)]
struct ExistingRegistration {
    relation_id: String,
    table_id: String,
    physical_schema: String,
    physical_relation: String,
    physical_relation_oid: u32,
    pk_column: String,
}

#[pg_extern]
fn synchro_prepare_projection_view(
    p_relation_name: &str,
    p_view_name: &str,
    p_projected_columns: Vec<String>,
) -> pgrx::JsonB {
    let actor = unsafe { pg_sys::GetOuterUserId() };
    if p_relation_name.trim().is_empty()
        || p_view_name.trim().is_empty()
        || p_projected_columns.is_empty()
    {
        pgrx::error!("projection view metadata is incomplete");
    }
    Spi::connect_mut(|client| {
        // Registry writers read projection view metadata under this lock.
        // Take it before the view catalog writes to keep one lock order.
        acquire_registry_write_lock(client)?;
        let view_parts: Vec<String> = client
            .select(
                "SELECT pg_catalog.parse_ident($1, false)",
                None,
                &[p_view_name.into()],
            )?
            .first()
            .get_one()?
            .unwrap_or_default();
        let [view_name] = view_parts.as_slice() else {
            pgrx::error!("projection view name must be one SQL identifier");
        };
        if view_name.starts_with("pg_") || view_name == "information_schema" {
            pgrx::error!("projection view name is invalid");
        }
        let physical = resolve_physical_relation(client, p_relation_name)?;
        validate_actor_owns_relation(client, actor, physical.oid)?;
        let actual_columns = ordered_table_columns_for_oid_in_client(client, physical.oid)?;
        let actual: std::collections::HashSet<&str> =
            actual_columns.iter().map(String::as_str).collect();
        let mut declared = std::collections::HashSet::new();
        for column in &p_projected_columns {
            if column.is_empty()
                || matches!(column.as_str(), "record_id" | "capture_key" | "deleted")
                || !actual.contains(column.as_str())
                || !declared.insert(column.as_str())
            {
                pgrx::error!("projection view columns are invalid");
            }
        }
        let mut projected_columns = p_projected_columns.clone();
        projected_columns.sort_by(|left, right| left.as_bytes().cmp(right.as_bytes()));

        let existing = client
            .select(
                "SELECT physical_relation_oid::bigint AS physical_relation_oid,
                        view_name::text AS view_name,
                        projected_columns::text[] AS projected_columns
                 FROM synchro.sync_projection_views
                 WHERE physical_relation_oid = $1::oid OR view_name = $2::name",
                None,
                &[i64::from(physical.oid).into(), view_name.as_str().into()],
            )?
            .next();
        if let Some(existing) = existing {
            let existing_oid = existing
                .get_by_name::<i64, &str>("physical_relation_oid")?
                .unwrap_or_default();
            let existing_name = existing
                .get_by_name::<String, &str>("view_name")?
                .unwrap_or_default();
            let existing_columns = existing
                .get_by_name::<Vec<String>, &str>("projected_columns")?
                .unwrap_or_default();
            if existing_oid != i64::from(physical.oid)
                || existing_name != *view_name
                || existing_columns != projected_columns
            {
                pgrx::error!("projection view identity is immutable");
            }
            grant_projection_view_to_relation_owner(
                client,
                &format!(
                    "synchro_projection.{}",
                    crate::pull::pg_quote_ident(view_name)
                ),
                actor,
            )?;
            return Ok::<_, spi::Error>(pgrx::JsonB(serde_json::json!({
                "view": format!("synchro_projection.{view_name}"),
                "physical_schema": physical.schema,
                "physical_relation": physical.relation,
                "projected_columns": projected_columns,
            })));
        }

        let mut expressions = Vec::with_capacity(projected_columns.len());
        for column in &projected_columns {
            let column_literal = quote_literal(client, column)?;
            expressions.push(format!(
                "CASE WHEN projection.registration_kind = 'synced' THEN \
                     projection.row_data -> (\
                         SELECT field.field_id::text \
                         FROM synchro.sync_registry_fields field \
                         WHERE field.registry_generation = projection.registry_generation \
                           AND field.relation_id = projection.relation_id \
                           AND field.physical_column = {column_literal}\
                     ) ELSE projection.row_data -> {column_literal} END AS {}",
                crate::pull::pg_quote_ident(column),
            ));
        }
        let qualified_view = format!(
            "synchro_projection.{}",
            crate::pull::pg_quote_ident(view_name),
        );
        client.update(
            &format!(
                "CREATE VIEW {qualified_view} WITH (security_barrier = true) AS \
                 SELECT projection.record_id, projection.capture_key, projection.deleted, {} \
                 FROM synchro.sync_current_projections projection \
                 WHERE projection.physical_relation_oid = {oid}::oid \
                 AND synchro.synchro_assert_projection_reader({oid}::oid)",
                expressions.join(", "),
                oid = i64::from(physical.oid),
            ),
            None,
            &[],
        )?;
        client.update(
            &format!("ALTER VIEW {qualified_view} OWNER TO synchro_owner"),
            None,
            &[],
        )?;
        client.update(
            &format!("REVOKE ALL ON {qualified_view} FROM PUBLIC"),
            None,
            &[],
        )?;
        client.update(
            &format!("GRANT SELECT ON {qualified_view} TO synchro_owner, synchro_worker"),
            None,
            &[],
        )?;
        grant_projection_view_to_relation_owner(client, &qualified_view, actor)?;
        client.update(
            "INSERT INTO synchro.sync_projection_views (
                 physical_relation_oid, physical_schema, physical_relation,
                 view_oid, view_name, projected_columns
             ) VALUES (
                 $1::oid, $2::name, $3::name,
                 $4::regclass::oid, $5::name, $6::name[]
             )",
            None,
            &[
                i64::from(physical.oid).into(),
                physical.schema.as_str().into(),
                physical.relation.as_str().into(),
                qualified_view.as_str().into(),
                view_name.as_str().into(),
                projected_columns.clone().into(),
            ],
        )?;
        Ok::<_, spi::Error>(pgrx::JsonB(serde_json::json!({
            "view": format!("synchro_projection.{view_name}"),
            "physical_schema": physical.schema,
            "physical_relation": physical.relation,
            "projected_columns": projected_columns,
        })))
    })
    .unwrap_or_else(|error| pgrx::error!("preparing projection view: {error}"))
}

/// The extension evaluates membership and impact functions as their owner,
/// and registration requires that owner to be the relation owner.
fn grant_projection_view_to_relation_owner(
    client: &mut SpiClient<'_>,
    qualified_view: &str,
    relation_owner: pg_sys::Oid,
) -> Result<(), spi::Error> {
    let owner = client
        .select(
            "SELECT pg_catalog.quote_ident(pg_catalog.pg_get_userbyid($1::oid)) AS owner",
            None,
            &[i64::from(relation_owner.to_u32()).into()],
        )?
        .first()
        .get_by_name::<String, &str>("owner")?
        .unwrap_or_else(|| pgrx::error!("projection view owner is missing"));
    client.update(
        &format!("GRANT SELECT ON {qualified_view} TO {owner}"),
        None,
        &[],
    )?;
    Ok(())
}

/// Register a table for synchronization.
///
/// The input identifies one schema-qualified physical relation. The stored
/// table name remains the unqualified physical relation name for clients.
#[pg_extern]
#[allow(clippy::too_many_arguments)]
fn synchro_register_table(
    p_table_name: &str,
    p_membership_function: &str,
    p_composition: &str,
    p_pk_column: default!(&str, "'id'"),
    p_updated_at_col: default!(&str, "'updated_at'"),
    p_deleted_at_col: default!(&str, "'deleted_at'"),
    p_push_policy: default!(&str, "'enabled'"),
    p_exclude_columns: default!(Vec<String>, "'{}'"),
    p_sync_columns: default!(Vec<String>, "'{}'"),
    p_max_scope_fanout: default!(i32, "8"),
    p_affected_scopes: default!(Vec<String>, "'{}'"),
) {
    register_table(
        p_table_name,
        p_membership_function,
        p_composition,
        p_pk_column,
        p_updated_at_col,
        p_deleted_at_col,
        p_push_policy,
        p_exclude_columns,
        p_sync_columns,
        p_max_scope_fanout,
        p_affected_scopes,
        None,
    )
}

// The explicit SQL declaration preserves the original overload and lets us
// check the JSONB size before deserializing the predicate.
#[pg_extern(sql = false)]
#[allow(clippy::too_many_arguments)]
fn synchro_register_table_filtered(
    p_table_name: Option<&str>,
    p_membership_function: Option<&str>,
    p_composition: Option<&str>,
    p_capture_filter: Option<pgrx::AnyElement>,
    p_updated_at_col: Option<&str>,
    p_deleted_at_col: Option<&str>,
    p_push_policy: Option<&str>,
    p_exclude_columns: Option<Vec<String>>,
    p_sync_columns: Option<Vec<String>>,
    p_max_scope_fanout: Option<i32>,
    p_affected_scopes: Option<Vec<String>>,
    p_pk_column: Option<&str>,
) {
    fn required<T>(value: Option<T>) -> T {
        value.unwrap_or_else(|| pgrx::error!("filtered registration arguments must not be null"))
    }
    register_table(
        required(p_table_name),
        required(p_membership_function),
        required(p_composition),
        required(p_pk_column),
        required(p_updated_at_col),
        required(p_deleted_at_col),
        required(p_push_policy),
        required(p_exclude_columns),
        required(p_sync_columns),
        required(p_max_scope_fanout),
        required(p_affected_scopes),
        Some(capture_filter::input(required(p_capture_filter))),
    )
}

#[allow(clippy::too_many_arguments)]
fn register_table(
    p_table_name: &str,
    p_membership_function: &str,
    p_composition: &str,
    p_pk_column: &str,
    p_updated_at_col: &str,
    p_deleted_at_col: &str,
    p_push_policy: &str,
    p_exclude_columns: Vec<String>,
    p_sync_columns: Vec<String>,
    p_max_scope_fanout: i32,
    p_affected_scopes: Vec<String>,
    predicate: Option<capture_filter::Predicate>,
) {
    let actor = unsafe { pg_sys::GetOuterUserId() };
    let policy = PushPolicy::parse(p_push_policy).unwrap_or_else(|| {
        pgrx::error!(
            "invalid push_policy: {:?}, expected 'enabled' or 'read_only'",
            p_push_policy
        )
    });
    let composition = match p_composition {
        "single_scope" => CompositionClass::SingleScope,
        "multi_scope" => CompositionClass::MultiScope,
        _ => pgrx::error!(
            "invalid composition: {:?}, expected 'single_scope' or 'multi_scope'",
            p_composition
        ),
    };

    if p_table_name.trim().is_empty() {
        pgrx::error!("table name must not be empty");
    }
    if p_membership_function.trim().is_empty() {
        pgrx::error!("membership_function must not be empty");
    }
    if p_pk_column.trim().is_empty() {
        pgrx::error!("primary key column must not be empty");
    }

    Spi::connect_mut(|client| {
        acquire_registry_write_lock(client)?;
        acquire_source_write_gate(client)?;
        let affected_scopes = validate_declared_affected_scopes(client, &p_affected_scopes)?;
        let base = latest_complete_generation(client)?;
        let physical = resolve_physical_relation(client, p_table_name)?;
        if predicate.is_some() {
            validate_actor_owns_relation(client, actor, physical.oid)?;
            // SAFETY: Lock the resolved OID, then check the name and metadata again.
            unsafe {
                pg_sys::LockRelationOid(physical.oid.into(), pg_sys::ShareRowExclusiveLock as i32)
            };
            let locked = resolve_physical_relation(client, p_table_name)?;
            if locked.oid != physical.oid
                || locked.replica_identity != physical.replica_identity
                || locked.schema != physical.schema
                || locked.relation != physical.relation
            {
                pgrx::error!("registration relation changed while acquiring lock")
            }
        }
        let capture_filter = predicate
            .map(|p| {
                CaptureFilter::bind(
                    client,
                    physical.oid,
                    p_pk_column,
                    Some(p_deleted_at_col),
                    &physical.replica_identity,
                    p,
                )
            })
            .transpose()?;
        if capture_filter.is_none() && physical.replica_identity != "d" {
            pgrx::error!("registered relation requires REPLICA IDENTITY DEFAULT");
        }
        let logical_table_name = physical.relation.clone();
        let primary_key = load_and_validate_primary_key(client, physical.oid, p_pk_column)?;
        validate_push_policy_key(&policy, &primary_key);
        let max_scope_fanout = validate_scope_fanout_limit(client, p_max_scope_fanout)?;
        let membership_function =
            resolve_membership_function(client, p_membership_function, primary_key.type_oid)?;
        let membership_function_fingerprint =
            registered_function_fingerprint(client, membership_function.oid)?;
        validate_actor_owns_relation(client, actor, physical.oid)?;
        validate_actor_owns_function(client, actor, membership_function.oid)?;
        validate_application_ownership(client, physical.oid, membership_function.oid)?;
        validate_actor_can_manage_publication(client, actor, physical.oid)?;
        validate_publication_owner(client, physical.oid)?;
        let actual_columns = ordered_table_columns_for_oid_in_client(client, physical.oid)?;
        let has_updated_at = actual_columns
            .iter()
            .any(|column| column == p_updated_at_col);
        let has_deleted_at = actual_columns
            .iter()
            .any(|column| column == p_deleted_at_col);
        let (sync_columns, exclude_columns) = normalize_synced_columns(
            &actual_columns,
            &logical_table_name,
            p_pk_column,
            p_updated_at_col,
            p_deleted_at_col,
            &p_sync_columns,
            &p_exclude_columns,
        )
        .unwrap_or_else(|message| pgrx::error!("{}", message));
        validate_relation_privileges(client, physical.oid, &policy, has_deleted_at)?;
        validate_relation_rls(client, physical.oid)?;
        validate_owner_row_security_active(client, physical.oid)?;

        let existing =
            active_registration_for_logical_name(client, base.generation, &logical_table_name)?;
        if let Some(registration) = existing.as_ref() {
            validate_persisted_registration_metadata(client, registration)?;
            if registration.capture_filter != capture_filter {
                pgrx::error!("capture filter cannot change in place")
            }
        }
        reject_physical_registration_collision(
            client,
            base.generation,
            &logical_table_name,
            physical.oid,
        )?;

        let retained = existing.as_ref().filter(|registration| {
            registration.physical_schema == physical.schema
                && registration.physical_relation == physical.relation
                && registration.physical_relation_oid == physical.oid
                && registration.replica_identity == physical.replica_identity
                && registration.pk_column == primary_key.column
                && registration.pk_type == primary_key.sql_type
                && registration.pk_portable_type == primary_key.portable_type
        });
        if capture_filter.is_some() && existing.is_some() && retained.is_none() {
            pgrx::error!("filtered registration identity cannot change in place")
        }
        let prepared_generation = if retained.is_none() {
            Some(create_next_generation(client, &base)?)
        } else {
            None
        };
        let relation_id = retained
            .map(|registration| registration.relation_id.clone())
            .unwrap_or_else(|| new_logical_id(client, "relation"));
        let table_id = retained
            .map(|registration| registration.table_id.clone())
            .unwrap_or_else(|| new_logical_id(client, "table"));
        let fields = build_field_registrations(
            client,
            physical.oid,
            &sync_columns,
            &primary_key.column,
            p_updated_at_col,
            p_deleted_at_col,
            retained.map(|registration| registration.fields.as_slice()),
        )?;
        let primary_key_field_id = fields
            .iter()
            .find(|field| field.primary_key)
            .map(|field| field.field_id.clone())
            .unwrap_or_else(|| pgrx::error!("registered primary key has no field identity"));
        let mut registration = TableRegistration {
            registry_generation: base.generation,
            relation_id,
            registration_kind: RegistrationKind::Synced,
            table_id,
            primary_key_field_id,
            table_name: logical_table_name,
            physical_schema: physical.schema.clone(),
            physical_relation: physical.relation.clone(),
            physical_relation_oid: physical.oid,
            replica_identity: physical.replica_identity.clone(),
            capture_filter,
            composition,
            membership_function,
            membership_function_fingerprint,
            max_scope_fanout,
            pk_column: primary_key.column,
            pk_type: primary_key.sql_type,
            pk_portable_type: primary_key.portable_type,
            capture_key_columns: vec![p_pk_column.to_string()],
            updated_at_col: p_updated_at_col.to_string(),
            deleted_at_col: p_deleted_at_col.to_string(),
            push_policy: policy,
            sync_columns,
            exclude_columns,
            has_updated_at,
            has_deleted_at,
            fields,
            capture_fields: Vec::new(),
        };
        if let Some(active) =
            retained.filter(|active| same_registration_content(active, &registration))
        {
            if !affected_scopes.is_empty() {
                pgrx::error!("affected scopes require a membership rule transition");
            }
            // An unchanged request must not conceal drift in the live controls.
            validate_unchanged_registration(client, active)?;
            return Ok(());
        }

        let next_generation = match prepared_generation {
            Some(generation) => generation,
            None => create_next_generation(client, &base)?,
        };
        registration.registry_generation = next_generation;

        if retained.is_some() {
            client.update(
                "DELETE FROM synchro.sync_registry_fields
                 WHERE registry_generation = $1 AND relation_id = $2::uuid",
                None,
                &[
                    registration.registry_generation.into(),
                    registration.relation_id.as_str().into(),
                ],
            )?;
        } else {
            client.update(
                "DELETE FROM synchro.sync_registry
                 WHERE registry_generation = $1 AND table_name = $2",
                None,
                &[
                    registration.registry_generation.into(),
                    registration.table_name.as_str().into(),
                ],
            )?;
        }
        client.update(
            "INSERT INTO synchro.sync_registry (
                 registry_generation,
                 relation_id,
                 registration_kind,
                 table_id,
                primary_key_field_id,
                table_name,
                physical_schema,
                physical_relation,
                 physical_relation_oid,
                 replica_identity,
                 composition,
                 membership_function_oid,
                 membership_function_schema,
                 membership_function_name,
                 max_scope_fanout,
                 pk_column,
                 pk_type,
                 pk_portable_type,
                 capture_key_columns,
                updated_at_col,
                deleted_at_col,
                push_policy,
                sync_columns,
                 exclude_columns,
                 has_updated_at,
                 has_deleted_at,
                 membership_function_fingerprint, capture_filter
             ) VALUES (
                $1, $2::uuid, 'synced', $3::uuid, $4::uuid, $5, $6, $7, $8::oid,
                 $9::\"char\", $10, $11::oid, $12::name, $13::name, $14, $15,
                  $16, $17, $18::text[], $19, $20, $21, $22::text[], $23::text[], $24, $25,
                   $26, $27
              )
              ON CONFLICT (registry_generation, relation_id) DO UPDATE SET
                  capture_filter = EXCLUDED.capture_filter,
                  registration_kind = EXCLUDED.registration_kind,
                  table_id = EXCLUDED.table_id,
                  primary_key_field_id = EXCLUDED.primary_key_field_id,
                  table_name = EXCLUDED.table_name,
                  physical_schema = EXCLUDED.physical_schema,
                  physical_relation = EXCLUDED.physical_relation,
                  physical_relation_oid = EXCLUDED.physical_relation_oid,
                  replica_identity = EXCLUDED.replica_identity,
                  composition = EXCLUDED.composition,
                  membership_function_oid = EXCLUDED.membership_function_oid,
                  membership_function_schema = EXCLUDED.membership_function_schema,
                  membership_function_name = EXCLUDED.membership_function_name,
                  max_scope_fanout = EXCLUDED.max_scope_fanout,
                  pk_column = EXCLUDED.pk_column,
                  pk_type = EXCLUDED.pk_type,
                  pk_portable_type = EXCLUDED.pk_portable_type,
                  capture_key_columns = EXCLUDED.capture_key_columns,
                  updated_at_col = EXCLUDED.updated_at_col,
                  deleted_at_col = EXCLUDED.deleted_at_col,
                  push_policy = EXCLUDED.push_policy,
                  sync_columns = EXCLUDED.sync_columns,
                  exclude_columns = EXCLUDED.exclude_columns,
                  has_updated_at = EXCLUDED.has_updated_at,
                  has_deleted_at = EXCLUDED.has_deleted_at,
                  membership_function_fingerprint = EXCLUDED.membership_function_fingerprint,
                  created_at = EXCLUDED.created_at,
                  updated_at = EXCLUDED.updated_at",
            None,
            &[
                registration.registry_generation.into(),
                registration.relation_id.as_str().into(),
                registration.table_id.as_str().into(),
                registration.primary_key_field_id.as_str().into(),
                registration.table_name.as_str().into(),
                registration.physical_schema.as_str().into(),
                registration.physical_relation.as_str().into(),
                i64::from(registration.physical_relation_oid).into(),
                registration.replica_identity.as_str().into(),
                p_composition.into(),
                i64::from(registration.membership_function.oid).into(),
                registration.membership_function.schema.as_str().into(),
                registration.membership_function.name.as_str().into(),
                registration.max_scope_fanout.into(),
                registration.pk_column.as_str().into(),
                registration.pk_type.as_str().into(),
                registration.pk_portable_type.as_str().into(),
                registration.capture_key_columns.clone().into(),
                registration.updated_at_col.as_str().into(),
                registration.deleted_at_col.as_str().into(),
                registration.push_policy.as_str().into(),
                registration.sync_columns.clone().into(),
                registration.exclude_columns.clone().into(),
                registration.has_updated_at.into(),
                registration.has_deleted_at.into(),
                registration.membership_function_fingerprint.clone().into(),
                registration
                    .capture_filter
                    .as_ref()
                    .map(CaptureFilter::stored)
                    .into(),
            ],
        )?;
        insert_field_registrations(
            client,
            registration.registry_generation,
            &registration.relation_id,
            &registration.fields,
        )?;
        stage_membership_replacement_if_changed(
            client,
            base.generation,
            registration.registry_generation,
            &registration.relation_id,
            &affected_scopes,
        )?;

        with_registration_actor_ddl(
            actor,
            std::panic::AssertUnwindSafe(|| {
                ensure_publication_membership(
                    client,
                    &physical,
                    registration.capture_filter.as_ref(),
                )?;
                install_capture_triggers(client, &registration)
            }),
        )?;
        validate_registered_columns_are_published(client, &registration)?;
        validate_published_relation_identities(client, registration.registry_generation)?;
        validate_generation_entries(client, registration.registry_generation)?;
        mark_generation_validated(client, registration.registry_generation)?;
        emit_registry_activation_when_ready(client, registration.registry_generation)?;
        Ok::<_, spi::Error>(())
    })
    .unwrap_or_else(|error| pgrx::error!("registering table {:?}: {}", p_table_name, error));
}

/// Register a capture-only relation for declared membership impacts.
///
/// A capture dependency has no client table, fields, push surface, or direct
/// pull effects. This bounded registration path accepts only an empty source.
/// A populated source needs the verified projection bootstrap before activation.
#[pg_extern]
fn synchro_register_capture_dependency(
    p_relation_name: &str,
    p_capture_key_columns: Vec<String>,
    p_captured_columns: Vec<String>,
) {
    let actor = unsafe { pg_sys::GetOuterUserId() };
    if p_relation_name.trim().is_empty()
        || p_capture_key_columns.is_empty()
        || p_captured_columns.is_empty()
    {
        pgrx::error!("capture dependency registration metadata is incomplete");
    }
    if p_capture_key_columns.len() != 1 {
        pgrx::error!("capture dependency capture key must contain exactly one primary-key column");
    }
    let capture_key_column = p_capture_key_columns
        .first()
        .expect("capture dependency key was checked")
        .clone();
    if capture_key_column.trim().is_empty() {
        pgrx::error!("capture dependency capture key is invalid");
    }

    Spi::connect_mut(|client| {
        acquire_registry_write_lock(client)?;
        acquire_source_write_gate(client)?;
        let base = latest_complete_generation(client)?;
        let physical = resolve_physical_relation(client, p_relation_name)?;
        if physical.replica_identity != "d" {
            pgrx::error!("registered relation requires REPLICA IDENTITY DEFAULT")
        }
        let primary_key = load_and_validate_primary_key(client, physical.oid, &capture_key_column)?;
        let capture_fields = build_capture_field_registrations(
            client,
            physical.oid,
            &p_capture_key_columns,
            &p_captured_columns,
        )?;
        validate_actor_owns_relation(client, actor, physical.oid)?;
        validate_capture_application_ownership(client, physical.oid)?;
        validate_actor_can_manage_publication(client, actor, physical.oid)?;
        validate_publication_owner(client, physical.oid)?;
        validate_relation_privileges(client, physical.oid, &PushPolicy::ReadOnly, false)?;
        validate_relation_rls(client, physical.oid)?;
        validate_owner_row_security_active(client, physical.oid)?;

        let existing = client
            .select(
                "SELECT registry_generation,
                        relation_id::text AS relation_id,
                        registration_kind,
                        table_id::text AS table_id,
                        primary_key_field_id::text AS primary_key_field_id,
                        table_name,
                        physical_schema::text AS physical_schema,
                        physical_relation::text AS physical_relation,
                        physical_relation_oid::bigint AS physical_relation_oid,
                        replica_identity::text AS replica_identity, capture_filter,
                        composition,
                        membership_function_oid::bigint AS membership_function_oid,
                        membership_function_schema::text AS membership_function_schema,
                        membership_function_name::text AS membership_function_name,
                        membership_function_fingerprint,
                        max_scope_fanout,
                        pk_column,
                        pk_type,
                        pk_portable_type,
                        capture_key_columns,
                        updated_at_col,
                        deleted_at_col,
                        push_policy,
                        sync_columns,
                        exclude_columns,
                        has_updated_at,
                        has_deleted_at
                 FROM synchro.sync_registry
                 WHERE registry_generation = $1
                   AND physical_relation_oid = $2::oid",
                None,
                &[base.generation.into(), i64::from(physical.oid).into()],
            )?
            .next()
            .map(|row| {
                let mut registration = registration_from_row(client, &row)?;
                registration.fields =
                    load_field_registrations(client, base.generation, &registration.relation_id)?;
                registration.capture_fields = load_capture_field_registrations(
                    client,
                    base.generation,
                    &registration.relation_id,
                )?;
                Ok::<_, spi::Error>(registration)
            })
            .transpose()?;
        if let Some(existing) = &existing {
            validate_persisted_registration_metadata(client, existing)?;
            if !existing.is_capture_dependency() {
                pgrx::error!("physical relation is already registered under a synced table");
            }
        }
        let relation_id = existing
            .as_ref()
            .map(|registration| registration.relation_id.clone())
            .unwrap_or_else(|| {
                client
                    .update(
                        "INSERT INTO synchro.sync_logical_ids (logical_id, kind)
                         VALUES (gen_random_uuid(), 'relation')
                         RETURNING logical_id::text AS logical_id",
                        None,
                        &[],
                    )
                    .unwrap_or_else(|error| pgrx::error!("creating relation ID: {error}"))
                    .first()
                    .get_by_name::<String, &str>("logical_id")
                    .unwrap_or_else(|error| pgrx::error!("reading relation ID: {error}"))
                    .unwrap_or_else(|| pgrx::error!("creating relation ID returned no value"))
            });
        let registration_name = format!(
            "capture_dependency:{}.{}",
            physical.schema, physical.relation
        );
        let mut registration = TableRegistration {
            registry_generation: base.generation,
            relation_id,
            registration_kind: RegistrationKind::CaptureDependency,
            table_id: String::new(),
            primary_key_field_id: String::new(),
            table_name: registration_name,
            physical_schema: physical.schema.clone(),
            physical_relation: physical.relation.clone(),
            physical_relation_oid: physical.oid,
            capture_filter: None,
            replica_identity: physical.replica_identity.clone(),
            composition: CompositionClass::SingleScope,
            membership_function: RegisteredFunction {
                oid: 0,
                schema: String::new(),
                name: String::new(),
            },
            membership_function_fingerprint: Vec::new(),
            max_scope_fanout: 0,
            pk_column: primary_key.column,
            pk_type: primary_key.sql_type,
            pk_portable_type: primary_key.portable_type,
            capture_key_columns: p_capture_key_columns,
            updated_at_col: String::new(),
            deleted_at_col: String::new(),
            push_policy: PushPolicy::ReadOnly,
            sync_columns: Vec::new(),
            exclude_columns: Vec::new(),
            has_updated_at: false,
            has_deleted_at: false,
            fields: Vec::new(),
            capture_fields,
        };
        if existing
            .as_ref()
            .is_some_and(|active| same_registration_content(active, &registration))
        {
            return Ok(());
        }
        let next_generation = create_next_generation(client, &base)?;
        registration.registry_generation = next_generation;
        client.update(
            "DELETE FROM synchro.sync_registry
             WHERE registry_generation = $1 AND physical_relation_oid = $2::oid",
            None,
            &[
                registration.registry_generation.into(),
                i64::from(registration.physical_relation_oid).into(),
            ],
        )?;
        client.update(
            "INSERT INTO synchro.sync_registry (
                 registry_generation, relation_id, registration_kind, table_id,
                 primary_key_field_id, table_name, physical_schema,
                 physical_relation, physical_relation_oid, replica_identity,
                 composition, membership_function_oid, membership_function_schema,
                 membership_function_name, max_scope_fanout, pk_column, pk_type,
                 pk_portable_type, capture_key_columns, updated_at_col,
                 deleted_at_col, push_policy, sync_columns, exclude_columns,
                 has_updated_at, has_deleted_at, membership_function_fingerprint
             ) VALUES (
                 $1, $2::uuid, 'capture_dependency', NULL, NULL, $3, $4, $5,
                 $6::oid, $7::\"char\", NULL, NULL, NULL, NULL, NULL, $8, $9,
                 $10, $11::text[], '', '', 'read_only', '{}'::text[],
                  '{}'::text[], false, false, NULL
             )",
            None,
            &[
                registration.registry_generation.into(),
                registration.relation_id.as_str().into(),
                registration.table_name.as_str().into(),
                registration.physical_schema.as_str().into(),
                registration.physical_relation.as_str().into(),
                i64::from(registration.physical_relation_oid).into(),
                registration.replica_identity.as_str().into(),
                registration.pk_column.as_str().into(),
                registration.pk_type.as_str().into(),
                registration.pk_portable_type.as_str().into(),
                registration.capture_key_columns.clone().into(),
            ],
        )?;
        insert_capture_field_registrations(
            client,
            registration.registry_generation,
            &registration.relation_id,
            &registration.capture_fields,
        )?;

        with_registration_actor_ddl(
            actor,
            std::panic::AssertUnwindSafe(|| {
                ensure_publication_membership(
                    client,
                    &physical,
                    registration.capture_filter.as_ref(),
                )?;
                install_capture_triggers(client, &registration)
            }),
        )?;
        validate_registered_columns_are_published(client, &registration)?;
        validate_published_relation_identities(client, registration.registry_generation)?;
        validate_generation_entries(client, registration.registry_generation)?;
        mark_generation_validated(client, registration.registry_generation)?;
        emit_registry_activation_when_ready(client, registration.registry_generation)?;
        Ok::<_, spi::Error>(())
    })
    .unwrap_or_else(|error| {
        pgrx::error!(
            "registering capture dependency {:?}: {}",
            p_relation_name,
            error
        )
    });
}

/// Unregister a logical client table from synchronization.
///
/// The operation writes a new complete generation. It never mutates the active
/// generation in place.
#[pg_extern]
fn synchro_unregister_table(p_table_name: &str) {
    let actor = unsafe { pg_sys::GetOuterUserId() };
    if p_table_name.trim().is_empty() {
        pgrx::error!("table name must not be empty");
    }

    Spi::connect_mut(|client| {
        acquire_registry_write_lock(client)?;
        acquire_source_write_gate(client)?;
        let base = latest_complete_generation(client)?;
        let existing = active_registration_for_unregister(client, base.generation, p_table_name)?
            .unwrap_or_else(|| pgrx::error!("table {:?} is not registered", p_table_name));
        validate_actor_owns_relation(client, actor, existing.physical_relation_oid)?;
        if let Some(filter) = &existing.capture_filter {
            validate_filtered_controls(client, &existing, filter)?;
        }
        validate_actor_owns_registered_membership_function(
            client,
            actor,
            base.generation,
            &existing.relation_id,
        )?;
        validate_actor_can_manage_publication(client, actor, existing.physical_relation_oid)?;
        validate_publication_owner(client, existing.physical_relation_oid)?;
        let next_generation = create_next_generation(client, &base)?;

        client.update(
            "DELETE FROM synchro.sync_registry WHERE registry_generation = $1 AND table_name = $2",
            None,
            &[next_generation.into(), existing.table_name.as_str().into()],
        )?;
        validate_generation_entries(client, next_generation)?;
        mark_generation_validated(client, next_generation)?;
        emit_registry_activation_when_ready(client, next_generation)?;
        Ok::<_, spi::Error>(())
    })
    .unwrap_or_else(|error| pgrx::error!("unregistering table {:?}: {}", p_table_name, error));
}

/// Declare the bounded impact rule from a captured dependency relation to a
/// synced target relation.
///
/// The dependency and the target can be the same relation. That self-impact
/// declaration names the sibling rows whose membership a row change affects.
///
/// The declaration is copied with the complete registry generation. The worker
/// evaluates this function after it applies all source projections for a WAL
/// transaction.
#[pg_extern]
fn synchro_register_membership_dependency(
    p_dependency_table_name: &str,
    p_target_table_name: &str,
    p_impact_function: &str,
    p_dependency_field_ids: Vec<String>,
    p_max_impact_rows: default!(i32, "1000"),
) {
    let actor = unsafe { pg_sys::GetOuterUserId() };
    if p_dependency_table_name.trim().is_empty()
        || p_target_table_name.trim().is_empty()
        || p_impact_function.trim().is_empty()
    {
        pgrx::error!("membership dependency metadata is incomplete");
    }
    if p_dependency_field_ids.is_empty() {
        pgrx::error!("membership dependency must declare captured fields");
    }

    Spi::connect_mut(|client| {
        acquire_registry_write_lock(client)?;
        acquire_source_write_gate(client)?;
        let base = latest_complete_generation(client)?;
        let registrations =
            load_registry_generation_entries(client, base.generation, true, false)?.registrations;
        let dependency = registered_relation_for_dependency_reference(
            client,
            &registrations,
            p_dependency_table_name,
        )?;
        let target = registered_relation_for_dependency_reference(
            client,
            &registrations,
            p_target_table_name,
        )?;
        if !target.is_synced() {
            pgrx::error!("membership dependency target must be a synced relation");
        }
        let (dependency_field_ids, dependency_columns) =
            validate_declared_dependency_fields(dependency, &p_dependency_field_ids)?;
        let impact_function = resolve_impact_function(client, p_impact_function)?;
        let impact_function_fingerprint =
            registered_function_fingerprint(client, impact_function.oid)?;
        validate_actor_owns_relation(client, actor, dependency.physical_relation_oid)?;
        validate_actor_owns_relation(client, actor, target.physical_relation_oid)?;
        if dependency.is_synced() {
            validate_actor_owns_registered_membership_function(
                client,
                actor,
                base.generation,
                &dependency.relation_id,
            )?;
        }
        validate_actor_owns_registered_membership_function(
            client,
            actor,
            base.generation,
            &target.relation_id,
        )?;
        validate_actor_owns_function(client, actor, impact_function.oid)?;
        validate_dependency_application_ownership(
            client,
            dependency.physical_relation_oid,
            target.physical_relation_oid,
            &impact_function,
        )?;
        let max_impact_rows = validate_impact_row_limit(client, p_max_impact_rows)?;

        let matches = client
            .select(
                "SELECT EXISTS (
                     SELECT 1
                     FROM synchro.sync_membership_dependencies
                     WHERE registry_generation = $1
                       AND dependency_relation_id = $2::uuid
                       AND dependency_registration_kind = $3
                       AND target_relation_id = $4::uuid
                       AND impact_function_oid = $5::oid
                       AND impact_function_schema = $6::name
                       AND impact_function_name = $7::name
                       AND impact_function_fingerprint = $8::bytea
                       AND max_impact_rows = $9
                       AND dependency_field_ids = $10::text[]
                       AND dependency_columns = $11::text[]
                 ) AS matches",
                None,
                &[
                    base.generation.into(),
                    dependency.relation_id.as_str().into(),
                    dependency.registration_kind.as_str().into(),
                    target.relation_id.as_str().into(),
                    i64::from(impact_function.oid).into(),
                    impact_function.schema.as_str().into(),
                    impact_function.name.as_str().into(),
                    impact_function_fingerprint.clone().into(),
                    max_impact_rows.into(),
                    dependency_field_ids.clone().into(),
                    dependency_columns.clone().into(),
                ],
            )?
            .first()
            .get_by_name::<bool, &str>("matches")?
            .unwrap_or(false);
        if matches {
            return Ok(());
        }

        let next_generation = create_next_generation(client, &base)?;
        client.update(
            "DELETE FROM synchro.sync_membership_dependencies
             WHERE registry_generation = $1
               AND dependency_relation_id = $2::uuid
               AND target_relation_id = $3::uuid",
            None,
            &[
                next_generation.into(),
                dependency.relation_id.as_str().into(),
                target.relation_id.as_str().into(),
            ],
        )?;
        client.update(
            "INSERT INTO synchro.sync_membership_dependencies (
                 registry_generation, dependency_id, dependency_relation_id,
                  dependency_registration_kind, target_relation_id,
                  impact_function_oid, impact_function_schema,
                   impact_function_name, max_impact_rows, dependency_field_ids,
                   dependency_columns, impact_function_fingerprint
              ) VALUES (
                  $1, gen_random_uuid(), $2::uuid, $3, $4::uuid, $5::oid, $6::name,
                   $7::name, $8, $9::text[], $10::text[], $11
              )",
            None,
            &[
                next_generation.into(),
                dependency.relation_id.as_str().into(),
                dependency.registration_kind.as_str().into(),
                target.relation_id.as_str().into(),
                i64::from(impact_function.oid).into(),
                impact_function.schema.as_str().into(),
                impact_function.name.as_str().into(),
                max_impact_rows.into(),
                dependency_field_ids
                    .iter()
                    .map(String::as_str)
                    .collect::<Vec<_>>()
                    .into(),
                dependency_columns
                    .iter()
                    .map(String::as_str)
                    .collect::<Vec<_>>()
                    .into(),
                impact_function_fingerprint.into(),
            ],
        )?;
        validate_generation_entries(client, next_generation)?;
        mark_generation_validated(client, next_generation)?;
        emit_registry_activation_when_ready(client, next_generation)?;
        Ok::<_, spi::Error>(())
    })
    .unwrap_or_else(|error| {
        pgrx::error!(
            "registering membership dependency {:?} -> {:?}: {}",
            p_dependency_table_name,
            p_target_table_name,
            error
        )
    });
}

fn validate_declared_dependency_fields(
    dependency: &TableRegistration,
    field_ids: &[String],
) -> Result<(Vec<String>, Vec<String>), spi::Error> {
    if dependency.is_synced() {
        let available: std::collections::HashMap<&str, &str> = dependency
            .fields
            .iter()
            .map(|field| (field.field_id.as_str(), field.physical_column.as_str()))
            .collect();
        let mut declared = std::collections::HashSet::new();
        let mut columns = Vec::with_capacity(field_ids.len());
        for field_id in field_ids {
            let Some(column) = available.get(field_id.as_str()) else {
                pgrx::error!("membership dependency fields are invalid");
            };
            if field_id.is_empty() || !declared.insert(field_id) {
                pgrx::error!("membership dependency fields are invalid");
            }
            columns.push((*column).to_string());
        }
        columns.sort_by(|left, right| left.as_bytes().cmp(right.as_bytes()));
        return Ok((field_ids.to_vec(), columns));
    }

    let available: std::collections::HashSet<&str> = dependency
        .capture_fields
        .iter()
        .map(|field| field.physical_column.as_str())
        .collect();
    let mut declared = std::collections::HashSet::new();
    for column in field_ids {
        if column.is_empty() || !available.contains(column.as_str()) || !declared.insert(column) {
            pgrx::error!("capture dependency fields are invalid");
        }
    }
    if declared.len() != available.len() {
        pgrx::error!("capture dependency fields must equal the registered capture projection");
    }
    let mut columns = field_ids.to_vec();
    columns.sort_by(|left, right| left.as_bytes().cmp(right.as_bytes()));
    Ok((Vec::new(), columns))
}

fn registered_relation_for_dependency_reference<'a>(
    _client: &SpiClient<'_>,
    registrations: &'a [TableRegistration],
    reference: &str,
) -> Result<&'a TableRegistration, spi::Error> {
    let mut matches = registrations.iter().filter(|registration| {
        if registration.is_synced() {
            registration.table_name == reference
        } else {
            registration.physical_relation == reference
                || format!(
                    "{}.{}",
                    registration.physical_schema, registration.physical_relation
                ) == reference
        }
    });
    let Some(registration) = matches.next() else {
        pgrx::error!("membership dependency relation is not registered");
    };
    if matches.next().is_some() {
        pgrx::error!("membership dependency relation reference is ambiguous");
    }
    Ok(registration)
}

fn stage_membership_replacement_if_changed(
    client: &mut SpiClient<'_>,
    source_generation: i64,
    target_generation: i64,
    relation_id: &str,
    affected_scopes: &[String],
) -> Result<(), spi::Error> {
    let staged = client
        .update(
        "INSERT INTO synchro.sync_registry_membership_stages (
             registry_generation, source_registry_generation,
             target_relation_ids, affected_scopes, state
         )
         SELECT $2, $1, ARRAY[target.relation_id],
                NULLIF($4::text[], '{}'::text[]), 'pending'
         FROM synchro.sync_registry target
         JOIN synchro.sync_registry source
           ON source.registry_generation = $1
          AND source.relation_id = target.relation_id
         WHERE target.registry_generation = $2
           AND target.relation_id = $3::uuid
           AND target.registration_kind = 'synced'
           AND (
               source.composition IS DISTINCT FROM target.composition
               OR source.membership_function_oid IS DISTINCT FROM target.membership_function_oid
               OR source.membership_function_schema IS DISTINCT FROM target.membership_function_schema
               OR source.membership_function_name IS DISTINCT FROM target.membership_function_name
               OR source.membership_function_fingerprint IS DISTINCT FROM target.membership_function_fingerprint
               OR source.max_scope_fanout IS DISTINCT FROM target.max_scope_fanout
           )",
            None,
            &[
                source_generation.into(),
                target_generation.into(),
                relation_id.into(),
                affected_scopes.to_vec().into(),
            ],
        )?
        .len();
    if !affected_scopes.is_empty() && staged != 1 {
        pgrx::error!("affected scopes require a membership rule transition");
    }
    Ok(())
}

fn validate_declared_affected_scopes(
    client: &SpiClient<'_>,
    affected_scopes: &[String],
) -> Result<Vec<String>, spi::Error> {
    if affected_scopes.is_empty() {
        return Ok(Vec::new());
    }
    let mut normalized = affected_scopes.to_vec();
    normalized.sort_by(|left, right| left.as_bytes().cmp(right.as_bytes()));
    if normalized.iter().any(String::is_empty)
        || normalized.windows(2).any(|pair| pair[0] == pair[1])
    {
        pgrx::error!("affected scopes are invalid");
    }
    let authoritative = client
        .select(
            "SELECT count(*) AS scope_count
             FROM synchro.sync_scope_state
             WHERE scope_id = ANY($1)",
            None,
            &[normalized.clone().into()],
        )?
        .first()
        .get_by_name::<i64, &str>("scope_count")?
        .unwrap_or(0);
    if authoritative != i64::try_from(normalized.len()).unwrap_or(i64::MAX) {
        pgrx::error!("affected scopes must be authoritative");
    }
    Ok(normalized)
}

fn validate_capture_application_ownership(
    client: &SpiClient<'_>,
    relation_oid: u32,
) -> Result<(), spi::Error> {
    let valid = client
        .select(
            "SELECT EXISTS (
                 SELECT 1
                 FROM pg_catalog.pg_class relation
                 JOIN pg_catalog.pg_roles owner_role ON owner_role.oid = relation.relowner
                 WHERE relation.oid = $1::oid
                   AND owner_role.rolname <> 'synchro_owner'
             ) AS valid",
            None,
            &[i64::from(relation_oid).into()],
        )?
        .first()
        .get_by_name::<bool, &str>("valid")?
        .unwrap_or(false);
    if !valid {
        pgrx::error!("capture dependency relation owner is invalid");
    }
    Ok(())
}

fn configured_membership_limits(client: &SpiClient<'_>) -> Result<(i32, i32), spi::Error> {
    let row = client
        .select(
            "SELECT max_scope_fanout, max_impact_rows
             FROM synchro.sync_membership_limits
             WHERE singleton = true",
            None,
            &[],
        )?
        .first();
    let max_scope_fanout = row
        .get_by_name::<i32, &str>("max_scope_fanout")?
        .unwrap_or_else(|| pgrx::error!("configured scope fanout limit is missing"));
    let max_impact_rows = row
        .get_by_name::<i32, &str>("max_impact_rows")?
        .unwrap_or_else(|| pgrx::error!("configured impact row limit is missing"));
    if max_scope_fanout <= 0 || max_impact_rows <= 0 {
        pgrx::error!("configured membership limits must be positive");
    }
    Ok((max_scope_fanout, max_impact_rows))
}

fn validate_scope_fanout_limit(client: &SpiClient<'_>, value: i32) -> Result<i32, spi::Error> {
    let (maximum, _) = configured_membership_limits(client)?;
    if value <= 0 || value > maximum {
        pgrx::error!("membership scope fanout limit is invalid");
    }
    Ok(value)
}

fn validate_scope_fanout_limit_from_catalog(
    value: i32,
    catalog: &GenerationCatalog,
) -> Result<i32, spi::Error> {
    let (maximum, _) = catalog.membership_limits;
    if value <= 0 || value > maximum {
        pgrx::error!("membership scope fanout limit is invalid");
    }
    Ok(value)
}

fn validate_impact_row_limit(client: &SpiClient<'_>, value: i32) -> Result<i32, spi::Error> {
    let (_, maximum) = configured_membership_limits(client)?;
    if value <= 0 || value > maximum {
        pgrx::error!("membership impact row limit is invalid");
    }
    Ok(value)
}

fn validate_impact_row_limit_from_catalog(
    value: i32,
    catalog: &GenerationCatalog,
) -> Result<i32, spi::Error> {
    let (_, maximum) = catalog.membership_limits;
    if value <= 0 || value > maximum {
        pgrx::error!("membership impact row limit is invalid");
    }
    Ok(value)
}

fn parse_qualified_function(
    client: &SpiClient<'_>,
    value: &str,
) -> Result<(String, String), spi::Error> {
    let parts: Option<Vec<String>> = client
        .select(
            "SELECT pg_catalog.parse_ident($1, false)",
            None,
            &[value.into()],
        )?
        .first()
        .get_one()?;
    let Some(parts) = parts else {
        pgrx::error!("function identity is invalid");
    };
    let [schema, name] = parts.as_slice() else {
        pgrx::error!("function identity must be schema-qualified");
    };
    if schema.starts_with("pg_") || schema == "information_schema" || name.is_empty() {
        pgrx::error!("function identity is invalid");
    }
    Ok((schema.clone(), name.clone()))
}

fn quote_literal(client: &SpiClient<'_>, value: &str) -> Result<String, spi::Error> {
    let literal = client
        .select(
            "SELECT pg_catalog.quote_literal($1) AS literal",
            None,
            &[value.into()],
        )?
        .first()
        .get_by_name::<String, &str>("literal")?
        .unwrap_or_else(|| pgrx::error!("quoting projection metadata failed"));
    Ok(literal)
}

fn compute_function_fingerprint(
    owner_oid: u32,
    security_definer: bool,
    acl: &str,
    config: &str,
    definition: &str,
) -> Vec<u8> {
    let mut hasher = Sha256::new();
    hasher.update(b"synchro:v3:fn-fingerprint:v1\0");
    hasher.update(owner_oid.to_string().as_bytes());
    hasher.update(b"\0");
    hasher.update(if security_definer { b"1" } else { b"0" });
    hasher.update(b"\0");
    hasher.update(acl.as_bytes());
    hasher.update(b"\0");
    hasher.update(config.as_bytes());
    hasher.update(b"\0");
    hasher.update(definition.as_bytes());
    hasher.finalize().to_vec()
}

pub(crate) fn registered_function_fingerprint(
    client: &SpiClient<'_>,
    function_oid: u32,
) -> Result<Vec<u8>, spi::Error> {
    let prior_search_path = client
        .select(
            "SELECT pg_catalog.current_setting('search_path') AS search_path",
            None,
            &[],
        )?
        .first()
        .get_by_name::<String, &str>("search_path")?
        .unwrap_or_else(|| pgrx::error!("search path is unavailable"));
    client.select(
        "SELECT pg_catalog.set_config('search_path', 'pg_catalog, synchro, pg_temp', true)",
        None,
        &[],
    )?;
    let row = client
        .select(
            "SELECT p.proowner::bigint AS owner_oid,
                    p.prosecdef AS security_definer,
                    COALESCE(p.proacl::text, '') AS acl_text,
                    COALESCE(p.proconfig::text, '') AS config_text,
                    pg_catalog.pg_get_functiondef(p.oid) AS definition
             FROM pg_catalog.pg_proc p
             WHERE p.oid = $1::oid",
            None,
            &[i64::from(function_oid).into()],
        )?
        .first();
    let owner_oid = row
        .get_by_name::<i64, &str>("owner_oid")?
        .map(checked_oid)
        .unwrap_or_else(|| pgrx::error!("registered function owner is missing"));
    let security_definer = row
        .get_by_name::<bool, &str>("security_definer")?
        .unwrap_or(true);
    let acl_text = row
        .get_by_name::<String, &str>("acl_text")?
        .unwrap_or_default();
    let config_text = row
        .get_by_name::<String, &str>("config_text")?
        .unwrap_or_default();
    let definition = row
        .get_by_name::<String, &str>("definition")?
        .unwrap_or_else(|| pgrx::error!("registered function definition is missing"));
    client.select(
        "SELECT pg_catalog.set_config('search_path', $1, true)",
        None,
        &[prior_search_path.as_str().into()],
    )?;
    Ok(compute_function_fingerprint(
        owner_oid,
        security_definer,
        &acl_text,
        &config_text,
        &definition,
    ))
}

fn load_catalog_functions(
    client: &SpiClient<'_>,
    function_oids: &std::collections::HashSet<u32>,
) -> Result<std::collections::HashMap<u32, CatalogFunction>, spi::Error> {
    if function_oids.is_empty() {
        return Ok(std::collections::HashMap::new());
    }
    let prior_search_path = client
        .select(
            "SELECT pg_catalog.current_setting('search_path') AS search_path",
            None,
            &[],
        )?
        .first()
        .get_by_name::<String, &str>("search_path")?
        .unwrap_or_else(|| pgrx::error!("search path is unavailable"));
    client.select(
        "SELECT pg_catalog.set_config('search_path', 'pg_catalog, synchro, pg_temp', true)",
        None,
        &[],
    )?;
    let rows = client.select(
        "WITH requested AS (
             SELECT DISTINCT function_oid
             FROM unnest($1::oid[]) AS requested(function_oid)
         ), roles AS (
             SELECT (SELECT oid FROM pg_catalog.pg_roles WHERE rolname = 'synchro_owner') AS owner_oid,
                    (SELECT oid FROM pg_catalog.pg_roles WHERE rolname = 'synchro_worker') AS worker_oid
         )
         SELECT procedure.oid::bigint AS function_oid,
                namespace.nspname::text AS function_schema,
                procedure.proname::text AS function_name,
                procedure.proowner::bigint AS owner_oid,
                procedure.proretset AS returns_set,
                procedure.provolatile::text AS volatility,
                procedure.prosecdef AS security_definer,
                language.lanname::text AS language,
                procedure.prokind::text AS function_kind,
                procedure.prosqlbody IS NOT NULL AS parsed_body,
                COALESCE(procedure.proconfig, '{}'::text[]) =
                    ARRAY['search_path=pg_catalog, synchro']::text[] AS fixed_path,
                procedure.pronargs::integer AS argument_count,
                procedure.pronargdefaults::integer AS argument_defaults,
                procedure.provariadic::bigint AS variadic,
                procedure.proargtypes[0]::bigint AS first_argument_type_oid,
                procedure.prorettype = 'text'::pg_catalog.regtype AS returns_text,
                procedure.proargtypes = ARRAY[
                    'jsonb'::pg_catalog.regtype::oid,
                    'jsonb'::pg_catalog.regtype::oid
                ]::pg_catalog.oidvector AS impact_arguments,
                procedure.prorettype = 'synchro.synchro_row_ref'::pg_catalog.regtype
                    AS returns_row_ref,
                EXISTS (
                    SELECT 1
                    FROM roles
                    WHERE roles.owner_oid IS NOT NULL
                      AND roles.worker_oid IS NOT NULL
                      AND pg_catalog.has_schema_privilege(roles.owner_oid, namespace.oid, 'USAGE')
                      AND pg_catalog.has_schema_privilege(roles.worker_oid, namespace.oid, 'USAGE')
                      AND EXISTS (
                          SELECT 1
                          FROM pg_catalog.aclexplode(
                               COALESCE(procedure.proacl,
                                        pg_catalog.acldefault('f', procedure.proowner))
                          ) AS acl(grantor, grantee, privilege_type, is_grantable)
                          WHERE acl.grantee = roles.owner_oid
                            AND acl.privilege_type = 'EXECUTE'
                      )
                      AND EXISTS (
                          SELECT 1
                          FROM pg_catalog.aclexplode(
                               COALESCE(procedure.proacl,
                                        pg_catalog.acldefault('f', procedure.proowner))
                          ) AS acl(grantor, grantee, privilege_type, is_grantable)
                          WHERE acl.grantee = roles.worker_oid
                            AND acl.privilege_type = 'EXECUTE'
                      )
                      AND NOT EXISTS (
                          SELECT 1
                          FROM pg_catalog.aclexplode(
                               COALESCE(procedure.proacl,
                                        pg_catalog.acldefault('f', procedure.proowner))
                          ) AS acl(grantor, grantee, privilege_type, is_grantable)
                          WHERE acl.grantee = 0
                            AND acl.privilege_type = 'EXECUTE'
                      )
                ) AS acl_valid,
                NOT EXISTS (
                    SELECT 1
                    FROM pg_catalog.pg_depend dependency
                    JOIN pg_catalog.pg_class relation
                      ON dependency.refclassid = 'pg_catalog.pg_class'::regclass
                     AND relation.oid = dependency.refobjid
                    JOIN pg_catalog.pg_namespace relation_namespace
                      ON relation_namespace.oid = relation.relnamespace
                    LEFT JOIN synchro.sync_projection_views projection
                      ON projection.view_oid = relation.oid
                    WHERE dependency.classid = 'pg_catalog.pg_proc'::regclass
                      AND dependency.objid = procedure.oid
                      AND dependency.deptype = 'n'
                      AND relation_namespace.nspname NOT IN ('pg_catalog', 'information_schema')
                      AND projection.view_oid IS NULL
                )
                AND NOT EXISTS (
                    SELECT 1
                    FROM pg_catalog.pg_depend dependency
                    JOIN pg_catalog.pg_proc called
                      ON dependency.refclassid = 'pg_catalog.pg_proc'::regclass
                     AND called.oid = dependency.refobjid
                    JOIN pg_catalog.pg_namespace called_namespace
                      ON called_namespace.oid = called.pronamespace
                    WHERE dependency.classid = 'pg_catalog.pg_proc'::regclass
                      AND dependency.objid = procedure.oid
                      AND dependency.deptype = 'n'
                      AND called_namespace.nspname <> 'pg_catalog'
                ) AS dependencies_valid,
                COALESCE(procedure.proacl::text, '') AS acl_text,
                COALESCE(procedure.proconfig::text, '') AS config_text,
                pg_catalog.pg_get_functiondef(procedure.oid) AS definition
         FROM requested
         JOIN pg_catalog.pg_proc procedure ON procedure.oid = requested.function_oid
         JOIN pg_catalog.pg_namespace namespace ON namespace.oid = procedure.pronamespace
         JOIN pg_catalog.pg_language language ON language.oid = procedure.prolang",
        None,
        &[function_oids
            .iter()
            .copied()
            .map(i64::from)
            .collect::<Vec<_>>()
            .into()],
    )?;
    client.select(
        "SELECT pg_catalog.set_config('search_path', $1, true)",
        None,
        &[prior_search_path.as_str().into()],
    )?;

    let mut functions = std::collections::HashMap::new();
    for row in rows {
        let function = registered_function_from_row(&row)?;
        let oid = function.oid;
        let definition = row
            .get_by_name::<String, &str>("definition")?
            .unwrap_or_else(|| pgrx::error!("registered function definition is missing"));
        let acl_text = row
            .get_by_name::<String, &str>("acl_text")?
            .unwrap_or_default();
        let config_text = row
            .get_by_name::<String, &str>("config_text")?
            .unwrap_or_default();
        let owner_oid = row
            .get_by_name::<i64, &str>("owner_oid")?
            .map(checked_oid)
            .unwrap_or_else(|| pgrx::error!("catalog function has no owner"));
        let security_definer = row
            .get_by_name::<bool, &str>("security_definer")?
            .unwrap_or(true);
        let variadic = row
            .get_by_name::<i64, &str>("variadic")?
            .map(checked_oid)
            .unwrap_or_else(|| pgrx::error!("catalog function has no variadic state"));
        functions.insert(
            oid,
            CatalogFunction {
                function,
                owner_oid,
                returns_set: row
                    .get_by_name::<bool, &str>("returns_set")?
                    .unwrap_or(false),
                volatility: row
                    .get_by_name::<String, &str>("volatility")?
                    .unwrap_or_default(),
                security_definer,
                language: row
                    .get_by_name::<String, &str>("language")?
                    .unwrap_or_default(),
                function_kind: row
                    .get_by_name::<String, &str>("function_kind")?
                    .unwrap_or_default(),
                parsed_body: row
                    .get_by_name::<bool, &str>("parsed_body")?
                    .unwrap_or(false),
                fixed_path: row
                    .get_by_name::<bool, &str>("fixed_path")?
                    .unwrap_or(false),
                argument_count: row
                    .get_by_name::<i32, &str>("argument_count")?
                    .unwrap_or_default(),
                argument_defaults: row
                    .get_by_name::<i32, &str>("argument_defaults")?
                    .unwrap_or_default(),
                variadic,
                first_argument_type_oid: row
                    .get_by_name::<i64, &str>("first_argument_type_oid")?
                    .map(checked_oid),
                returns_text: row
                    .get_by_name::<bool, &str>("returns_text")?
                    .unwrap_or(false),
                impact_arguments: row
                    .get_by_name::<bool, &str>("impact_arguments")?
                    .unwrap_or(false),
                returns_row_ref: row
                    .get_by_name::<bool, &str>("returns_row_ref")?
                    .unwrap_or(false),
                acl_valid: row.get_by_name::<bool, &str>("acl_valid")?.unwrap_or(false),
                dependencies_valid: row
                    .get_by_name::<bool, &str>("dependencies_valid")?
                    .unwrap_or(false),
                fingerprint: compute_function_fingerprint(
                    owner_oid,
                    security_definer,
                    &acl_text,
                    &config_text,
                    &definition,
                ),
            },
        );
    }
    Ok(functions)
}

fn resolve_membership_function(
    client: &SpiClient<'_>,
    identity: &str,
    primary_key_type_oid: u32,
) -> Result<RegisteredFunction, spi::Error> {
    let function = resolve_scope_function(client, identity, primary_key_type_oid, "membership")?;
    validate_function_execute_acl(client, &function, &["synchro_owner", "synchro_worker"])?;
    validate_registered_function_dependencies(client, &function)?;
    Ok(function)
}

/// Resolves the registered assignment function and applies every assignment
/// function rule. Assignment has no dependency propagation, so the function
/// reads application relations directly. Connect and pull evaluate it as its
/// owner.
pub(crate) fn resolve_assignment_function(
    client: &SpiClient<'_>,
    actor: pg_sys::Oid,
    identity: &str,
) -> Result<(RegisteredFunction, Vec<u8>), spi::Error> {
    let text_type_oid = pg_sys::TEXTOID.to_u32();
    let function = resolve_scope_function(client, identity, text_type_oid, "assignment")?;
    let fingerprint_before = registered_function_fingerprint(client, function.oid)?;
    validate_actor_owns_function(client, actor, function.oid)?;
    validate_function_execute_acl(client, &function, &["synchro_owner"])?;
    validate_function_calls_only_pg_catalog(client, &function)?;
    validate_assignment_function_relations(client, &function)?;
    let fingerprint_after = registered_function_fingerprint(client, function.oid)?;
    if fingerprint_before != fingerprint_after {
        pgrx::error!("assignment function changed during registration");
    }
    Ok((function, fingerprint_after))
}

/// Resolves a deterministic SQL function that maps one argument to a set of
/// scope IDs.
fn resolve_scope_function(
    client: &SpiClient<'_>,
    identity: &str,
    argument_type_oid: u32,
    role: &str,
) -> Result<RegisteredFunction, spi::Error> {
    let (schema, name) = parse_qualified_function(client, identity)?;
    let rows = client.select(
        "SELECT p.oid::bigint AS function_oid,
                n.nspname::text AS function_schema,
                p.proname::text AS function_name,
                p.proretset AS returns_set,
                p.provolatile::text AS volatility,
                p.prosecdef AS security_definer,
                l.lanname::text AS language,
                p.prokind::text AS function_kind,
                p.prosqlbody IS NOT NULL AS parsed_body,
                COALESCE(p.proconfig, '{}'::text[]) =
                    ARRAY['search_path=pg_catalog, synchro']::text[] AS fixed_path
         FROM pg_catalog.pg_proc p
         JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
         JOIN pg_catalog.pg_language l ON l.oid = p.prolang
         WHERE n.nspname = $1
            AND p.proname = $2
            AND p.pronargs = 1
            AND p.pronargdefaults = 0
            AND p.provariadic = 0::oid
            AND p.proargtypes[0] = $3::oid
            AND p.prorettype = 'text'::pg_catalog.regtype",
        None,
        &[
            schema.as_str().into(),
            name.as_str().into(),
            i64::from(argument_type_oid).into(),
        ],
    )?;
    let rows: Vec<_> = rows.into_iter().collect();
    if rows.len() != 1 {
        pgrx::error!("{} function signature is invalid", role);
    }
    let row = &rows[0];
    let returns_set = row
        .get_by_name::<bool, &str>("returns_set")?
        .unwrap_or(false);
    let volatility = row
        .get_by_name::<String, &str>("volatility")?
        .unwrap_or_default();
    let security_definer = row
        .get_by_name::<bool, &str>("security_definer")?
        .unwrap_or(true);
    let language = row
        .get_by_name::<String, &str>("language")?
        .unwrap_or_default();
    let function_kind = row
        .get_by_name::<String, &str>("function_kind")?
        .unwrap_or_default();
    let parsed_body = row
        .get_by_name::<bool, &str>("parsed_body")?
        .unwrap_or(false);
    let fixed_path = row
        .get_by_name::<bool, &str>("fixed_path")?
        .unwrap_or(false);
    if !returns_set
        || volatility != "s"
        || security_definer
        || language != "sql"
        || function_kind != "f"
        || !parsed_body
        || !fixed_path
    {
        pgrx::error!("{} function does not meet the deterministic contract", role);
    }
    registered_function_from_row(row)
}

fn resolve_impact_function(
    client: &SpiClient<'_>,
    identity: &str,
) -> Result<RegisteredFunction, spi::Error> {
    let (schema, name) = parse_qualified_function(client, identity)?;
    let rows = client.select(
        "SELECT p.oid::bigint AS function_oid,
                n.nspname::text AS function_schema,
                p.proname::text AS function_name,
                p.proretset AS returns_set,
                p.provolatile::text AS volatility,
                p.prosecdef AS security_definer,
                l.lanname::text AS language,
                p.prokind::text AS function_kind,
                p.prosqlbody IS NOT NULL AS parsed_body,
                COALESCE(p.proconfig, '{}'::text[]) =
                    ARRAY['search_path=pg_catalog, synchro']::text[] AS fixed_path
         FROM pg_catalog.pg_proc p
         JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
         JOIN pg_catalog.pg_language l ON l.oid = p.prolang
         WHERE n.nspname = $1
            AND p.proname = $2
            AND p.pronargs = 2
            AND p.pronargdefaults = 0
            AND p.provariadic = 0::oid
            AND p.proargtypes = ARRAY[
                 'jsonb'::pg_catalog.regtype::oid,
                 'jsonb'::pg_catalog.regtype::oid
           ]::pg_catalog.oidvector
            AND p.prorettype = 'synchro.synchro_row_ref'::pg_catalog.regtype",
        None,
        &[schema.as_str().into(), name.as_str().into()],
    )?;
    let rows: Vec<_> = rows.into_iter().collect();
    if rows.len() != 1 {
        pgrx::error!("impact function signature is invalid");
    }
    let row = &rows[0];
    let returns_set = row
        .get_by_name::<bool, &str>("returns_set")?
        .unwrap_or(false);
    let volatility = row
        .get_by_name::<String, &str>("volatility")?
        .unwrap_or_default();
    let security_definer = row
        .get_by_name::<bool, &str>("security_definer")?
        .unwrap_or(true);
    let language = row
        .get_by_name::<String, &str>("language")?
        .unwrap_or_default();
    let function_kind = row
        .get_by_name::<String, &str>("function_kind")?
        .unwrap_or_default();
    let parsed_body = row
        .get_by_name::<bool, &str>("parsed_body")?
        .unwrap_or(false);
    let fixed_path = row
        .get_by_name::<bool, &str>("fixed_path")?
        .unwrap_or(false);
    if !returns_set
        || volatility != "s"
        || security_definer
        || language != "sql"
        || function_kind != "f"
        || !parsed_body
        || !fixed_path
    {
        pgrx::error!("impact function does not meet the deterministic contract");
    }
    let function = registered_function_from_row(row)?;
    validate_function_execute_acl(client, &function, &["synchro_owner", "synchro_worker"])?;
    validate_registered_function_dependencies(client, &function)?;
    Ok(function)
}

fn validate_registered_function_dependencies(
    client: &SpiClient<'_>,
    function: &RegisteredFunction,
) -> Result<(), spi::Error> {
    let row = client
        .select(
            "WITH dependency AS (
                 SELECT relation.oid AS relation_oid,
                        namespace.oid AS schema_oid,
                        namespace.nspname,
                        projection.view_oid,
                        projection.physical_relation_oid
                 FROM pg_catalog.pg_depend dependency
                 JOIN pg_catalog.pg_class relation
                   ON dependency.refclassid = 'pg_catalog.pg_class'::regclass
                  AND relation.oid = dependency.refobjid
                 JOIN pg_catalog.pg_namespace namespace
                   ON namespace.oid = relation.relnamespace
                 LEFT JOIN synchro.sync_projection_views projection
                   ON projection.view_oid = relation.oid
                 WHERE dependency.classid = 'pg_catalog.pg_proc'::regclass
                   AND dependency.objid = $1::oid
                   AND dependency.deptype = 'n'
             ), function_owner AS (
                 SELECT proowner FROM pg_catalog.pg_proc WHERE oid = $1::oid
             )
             SELECT NOT EXISTS (
                        SELECT 1
                        FROM dependency
                        WHERE dependency.nspname NOT IN ('pg_catalog', 'information_schema')
                          AND dependency.view_oid IS NULL
                    ) AS declared,
                    EXISTS (SELECT 1 FROM function_owner)
                    AND NOT EXISTS (
                        SELECT 1
                        FROM dependency
                        CROSS JOIN function_owner
                        WHERE NOT pg_catalog.has_table_privilege(
                                  function_owner.proowner, dependency.relation_oid, 'SELECT'
                              )
                           OR NOT pg_catalog.has_schema_privilege(
                                  function_owner.proowner, dependency.schema_oid, 'USAGE'
                              )
                    ) AS readable,
                    NOT EXISTS (
                        SELECT 1
                        FROM dependency
                        CROSS JOIN function_owner
                        WHERE dependency.physical_relation_oid IS NOT NULL
                          AND pg_catalog.has_table_privilege(
                                  function_owner.proowner,
                                  dependency.physical_relation_oid,
                                  'SELECT'
                              ) IS NOT TRUE
                    ) AS source_readable",
            None,
            &[i64::from(function.oid).into()],
        )?
        .first();
    if !row.get_by_name::<bool, &str>("declared")?.unwrap_or(false) {
        pgrx::error!("registered function reads an undeclared projection dependency");
    }
    if !row.get_by_name::<bool, &str>("readable")?.unwrap_or(false) {
        pgrx::error!("registered function owner cannot read a function relation");
    }
    if !row
        .get_by_name::<bool, &str>("source_readable")?
        .unwrap_or(false)
    {
        pgrx::error!("registered function owner cannot read a projection view source relation");
    }
    validate_function_calls_only_pg_catalog(client, function)
}

fn validate_function_calls_only_pg_catalog(
    client: &SpiClient<'_>,
    function: &RegisteredFunction,
) -> Result<(), spi::Error> {
    let valid = client
        .select(
            "SELECT NOT EXISTS (
                 SELECT 1
                 FROM pg_catalog.pg_depend dependency
                 JOIN pg_catalog.pg_proc called
                   ON dependency.refclassid = 'pg_catalog.pg_proc'::regclass
                  AND called.oid = dependency.refobjid
                 JOIN pg_catalog.pg_namespace namespace
                   ON namespace.oid = called.pronamespace
                 WHERE dependency.classid = 'pg_catalog.pg_proc'::regclass
                   AND dependency.objid = $1::oid
                   AND dependency.deptype = 'n'
                   AND namespace.nspname <> 'pg_catalog'
             ) AS valid",
            None,
            &[i64::from(function.oid).into()],
        )?
        .first()
        .get_by_name::<bool, &str>("valid")?
        .unwrap_or(false);
    if !valid {
        pgrx::error!("registered function calls a function outside pg_catalog");
    }
    Ok(())
}

fn validate_assignment_function_relations(
    client: &SpiClient<'_>,
    function: &RegisteredFunction,
) -> Result<(), spi::Error> {
    let row = client
        .select(
            "WITH relation AS (
                 SELECT relation.oid AS relation_oid,
                        namespace.oid AS schema_oid,
                        namespace.nspname
                 FROM pg_catalog.pg_depend dependency
                 JOIN pg_catalog.pg_class relation
                   ON dependency.refclassid = 'pg_catalog.pg_class'::regclass
                  AND relation.oid = dependency.refobjid
                 JOIN pg_catalog.pg_namespace namespace
                   ON namespace.oid = relation.relnamespace
                 WHERE dependency.classid = 'pg_catalog.pg_proc'::regclass
                   AND dependency.objid = $1::oid
                   AND dependency.deptype = 'n'
             ), function_owner AS (
                 SELECT proowner FROM pg_catalog.pg_proc WHERE oid = $1::oid
             )
             SELECT NOT EXISTS (
                        SELECT 1 FROM relation WHERE relation.nspname = 'synchro'
                    ) AS outside_synchro,
                    EXISTS (SELECT 1 FROM function_owner)
                    AND NOT EXISTS (
                        SELECT 1
                        FROM relation
                        CROSS JOIN function_owner
                        WHERE NOT pg_catalog.has_table_privilege(
                                  function_owner.proowner, relation.relation_oid, 'SELECT'
                              )
                           OR NOT pg_catalog.has_schema_privilege(
                                  function_owner.proowner, relation.schema_oid, 'USAGE'
                              )
                    ) AS readable",
            None,
            &[i64::from(function.oid).into()],
        )?
        .first();
    if !row
        .get_by_name::<bool, &str>("outside_synchro")?
        .unwrap_or(false)
    {
        pgrx::error!("assignment function reads a synchro relation");
    }
    if !row.get_by_name::<bool, &str>("readable")?.unwrap_or(false) {
        pgrx::error!("assignment function owner cannot read a function relation");
    }
    Ok(())
}

/// Confirms that every named role can execute the function and that PUBLIC
/// cannot.
fn validate_function_execute_acl(
    client: &SpiClient<'_>,
    function: &RegisteredFunction,
    roles: &[&str],
) -> Result<(), spi::Error> {
    let roles: Vec<String> = roles.iter().map(|role| role.to_string()).collect();
    let valid: bool = client
        .select(
            "WITH required AS (
                 SELECT role.oid AS role_oid
                 FROM unnest($2::text[]) AS required(role_name)
                 LEFT JOIN pg_catalog.pg_roles role ON role.rolname = required.role_name
             ), function_acl AS (
                 SELECT procedure.proacl,
                        procedure.proowner,
                        namespace.oid AS schema_oid
                 FROM pg_catalog.pg_proc procedure
                 JOIN pg_catalog.pg_namespace namespace ON namespace.oid = procedure.pronamespace
                 WHERE procedure.oid = $1::oid
             )
             SELECT EXISTS (SELECT 1 FROM function_acl)
                AND NOT EXISTS (
                    SELECT 1
                    FROM function_acl
                    CROSS JOIN required
                    WHERE required.role_oid IS NULL
                       OR NOT pg_catalog.has_schema_privilege(
                              required.role_oid, function_acl.schema_oid, 'USAGE'
                          )
                       OR NOT EXISTS (
                           SELECT 1
                           FROM pg_catalog.aclexplode(
                                COALESCE(function_acl.proacl, pg_catalog.acldefault('f', function_acl.proowner))
                           ) AS acl(grantor, grantee, privilege_type, is_grantable)
                           WHERE acl.grantee = required.role_oid
                             AND acl.privilege_type = 'EXECUTE'
                       )
                )
                AND NOT EXISTS (
                    SELECT 1
                    FROM function_acl
                    CROSS JOIN LATERAL pg_catalog.aclexplode(
                         COALESCE(function_acl.proacl, pg_catalog.acldefault('f', function_acl.proowner))
                    ) AS acl(grantor, grantee, privilege_type, is_grantable)
                    WHERE acl.grantee = 0
                      AND acl.privilege_type = 'EXECUTE'
                ) AS valid",
            None,
            &[i64::from(function.oid).into(), roles.into()],
        )?
        .first()
        .get_by_name("valid")?
        .unwrap_or(false);
    if !valid {
        pgrx::error!("registered function access control is invalid");
    }
    Ok(())
}

fn registered_function_from_row(
    row: &SpiHeapTupleData<'_>,
) -> Result<RegisteredFunction, spi::Error> {
    let oid = row
        .get_by_name::<i64, &str>("function_oid")?
        .map(checked_oid)
        .unwrap_or_else(|| pgrx::error!("registered function has no OID"));
    let schema = row
        .get_by_name::<String, &str>("function_schema")?
        .unwrap_or_else(|| pgrx::error!("registered function has no schema"));
    let name = row
        .get_by_name::<String, &str>("function_name")?
        .unwrap_or_else(|| pgrx::error!("registered function has no name"));
    Ok(RegisteredFunction { oid, schema, name })
}

fn catalog_function_meets_deterministic_contract(function: &CatalogFunction) -> bool {
    function.returns_set
        && function.volatility == "s"
        && !function.security_definer
        && function.language == "sql"
        && function.function_kind == "f"
        && function.parsed_body
        && function.fixed_path
}

fn validate_catalog_function_controls(
    function: &CatalogFunction,
    expected: &RegisteredFunction,
    expected_fingerprint: &[u8],
    drift_error: &str,
    definition_drift_error: &str,
) -> Result<(), spi::Error> {
    if expected.schema.starts_with("pg_")
        || expected.schema == "information_schema"
        || expected.name.is_empty()
        || function.function.schema.starts_with("pg_")
        || function.function.schema == "information_schema"
        || function.function.name.is_empty()
    {
        pgrx::error!("function identity is invalid");
    }
    if function.function != *expected {
        pgrx::error!("{}", drift_error);
    }
    if !function.acl_valid {
        pgrx::error!("registered function access control is invalid");
    }
    if !function.dependencies_valid {
        pgrx::error!("registered function reads an undeclared projection dependency");
    }
    if expected_fingerprint.len() != 32 || function.fingerprint != expected_fingerprint {
        pgrx::error!("{}", definition_drift_error);
    }
    Ok(())
}

fn validate_registered_membership_function_from_catalog(
    registration: &TableRegistration,
    primary_key_type_oid: u32,
    catalog: &GenerationCatalog,
) -> Result<(), spi::Error> {
    let function = catalog
        .functions
        .get(&registration.membership_function.oid)
        .unwrap_or_else(|| pgrx::error!("membership function signature is invalid"));
    if function.argument_count != 1
        || function.argument_defaults != 0
        || function.variadic != 0
        || function.first_argument_type_oid != Some(primary_key_type_oid)
        || !function.returns_text
    {
        pgrx::error!("membership function signature is invalid");
    }
    if !catalog_function_meets_deterministic_contract(function) {
        pgrx::error!("membership function does not meet the deterministic contract");
    }
    validate_catalog_function_controls(
        function,
        &registration.membership_function,
        &registration.membership_function_fingerprint,
        "registered membership function has drifted",
        "registered membership function definition has drifted",
    )
}

fn validate_registered_impact_function_from_catalog(
    function: &RegisteredFunction,
    expected_fingerprint: &[u8],
    functions: &std::collections::HashMap<u32, CatalogFunction>,
) -> Result<(), spi::Error> {
    let catalog_function = functions
        .get(&function.oid)
        .unwrap_or_else(|| pgrx::error!("impact function signature is invalid"));
    if catalog_function.argument_count != 2
        || catalog_function.argument_defaults != 0
        || catalog_function.variadic != 0
        || !catalog_function.impact_arguments
        || !catalog_function.returns_row_ref
    {
        pgrx::error!("impact function signature is invalid");
    }
    if !catalog_function_meets_deterministic_contract(catalog_function) {
        pgrx::error!("impact function does not meet the deterministic contract");
    }
    validate_catalog_function_controls(
        catalog_function,
        function,
        expected_fingerprint,
        "registered impact function has drifted",
        "registered impact function definition has drifted",
    )
}

fn resolve_physical_relation(
    client: &SpiClient<'_>,
    input: &str,
) -> Result<PhysicalRelation, spi::Error> {
    let parts: Vec<String> = client
        .select(
            "SELECT pg_catalog.parse_ident($1, false)",
            None,
            &[input.into()],
        )?
        .first()
        .get_one()?
        .unwrap_or_else(|| pgrx::error!("invalid table name {:?}", input));

    match parts.as_slice() {
        [schema, relation] => {
            let candidates = load_physical_relation_candidates(client, Some(schema), relation)?;
            match candidates.as_slice() {
                [physical] => Ok(physical.clone()),
                [] => pgrx::error!("table {:?} does not name a non-system relation", input),
                _ => pgrx::error!("table {:?} is ambiguous", input),
            }
        }
        _ => pgrx::error!("table {:?} must be schema-qualified", input),
    }
}

fn load_physical_relation_candidates(
    client: &SpiClient<'_>,
    schema: Option<&String>,
    relation: &str,
) -> Result<Vec<PhysicalRelation>, spi::Error> {
    let query = if schema.is_some() {
        "SELECT n.nspname::text AS physical_schema,
                    c.relname::text AS physical_relation,
                    c.oid::bigint AS physical_relation_oid,
                    c.relreplident::text AS replica_identity
             FROM pg_catalog.pg_class c
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
             WHERE n.nspname = $1
               AND c.relname = $2
               AND c.relkind IN ('r', 'p')
               AND n.nspname !~ '^pg_'
               AND n.nspname <> 'information_schema'"
    } else {
        "SELECT n.nspname::text AS physical_schema,
                    c.relname::text AS physical_relation,
                    c.oid::bigint AS physical_relation_oid,
                    c.relreplident::text AS replica_identity
             FROM pg_catalog.pg_class c
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
             WHERE c.relname = $1
               AND c.relkind IN ('r', 'p')
               AND n.nspname !~ '^pg_'
               AND n.nspname <> 'information_schema'
             ORDER BY n.nspname, c.oid"
    };
    let arguments = match schema {
        Some(schema) => vec![schema.as_str().into(), relation.into()],
        None => vec![relation.into()],
    };
    let rows = client.select(query, None, &arguments)?;
    let mut candidates = Vec::new();
    for row in rows {
        candidates.push(physical_relation_from_row(&row)?);
    }
    Ok(candidates)
}

fn physical_relation_from_row(row: &SpiHeapTupleData<'_>) -> Result<PhysicalRelation, spi::Error> {
    let schema = row
        .get_by_name::<String, &str>("physical_schema")?
        .unwrap_or_else(|| pgrx::error!("physical relation has no schema"));
    let relation = row
        .get_by_name::<String, &str>("physical_relation")?
        .unwrap_or_else(|| pgrx::error!("physical relation has no name"));
    let relation_oid = row
        .get_by_name::<i64, &str>("physical_relation_oid")?
        .unwrap_or_else(|| pgrx::error!("physical relation has no OID"));
    let replica_identity = row
        .get_by_name::<String, &str>("replica_identity")?
        .unwrap_or_else(|| pgrx::error!("physical relation has no replica identity"));

    Ok(PhysicalRelation {
        schema,
        relation,
        oid: checked_oid(relation_oid),
        replica_identity,
    })
}

fn validate_actor_owns_relation(
    client: &SpiClient<'_>,
    actor: pg_sys::Oid,
    relation_oid: u32,
) -> Result<(), spi::Error> {
    let owns: bool = client
        .select(
            "SELECT EXISTS (
                 SELECT 1
                 FROM pg_catalog.pg_class relation
                 WHERE relation.oid = $1::oid
                   AND relation.relowner = $2::oid
             ) AS owns",
            None,
            &[
                i64::from(relation_oid).into(),
                i64::from(actor.to_u32()).into(),
            ],
        )?
        .first()
        .get_by_name("owns")?
        .unwrap_or(false);
    if !owns {
        pgrx::error!("registration actor does not own the application relation");
    }
    Ok(())
}

fn validate_actor_owns_function(
    client: &SpiClient<'_>,
    actor: pg_sys::Oid,
    function_oid: u32,
) -> Result<(), spi::Error> {
    let owns: bool = client
        .select(
            "SELECT EXISTS (
                 SELECT 1
                 FROM pg_catalog.pg_proc procedure
                 WHERE procedure.oid = $1::oid
                   AND procedure.proowner = $2::oid
             ) AS owns",
            None,
            &[
                i64::from(function_oid).into(),
                i64::from(actor.to_u32()).into(),
            ],
        )?
        .first()
        .get_by_name("owns")?
        .unwrap_or(false);
    if !owns {
        pgrx::error!("registration actor does not own the registered function");
    }
    Ok(())
}

fn validate_actor_owns_registered_membership_function(
    client: &SpiClient<'_>,
    actor: pg_sys::Oid,
    generation: i64,
    relation_id: &str,
) -> Result<(), spi::Error> {
    let owns: bool = client
        .select(
            "SELECT EXISTS (
                 SELECT 1
                 FROM synchro.sync_registry registry
                 JOIN pg_catalog.pg_proc procedure
                   ON procedure.oid = registry.membership_function_oid
                 WHERE registry.registry_generation = $1
                   AND registry.relation_id = $2::uuid
                   AND procedure.proowner = $3::oid
             ) AS owns",
            None,
            &[
                generation.into(),
                relation_id.into(),
                i64::from(actor.to_u32()).into(),
            ],
        )?
        .first()
        .get_by_name("owns")?
        .unwrap_or(false);
    if !owns {
        pgrx::error!("registration actor does not own the membership function");
    }
    Ok(())
}

fn validate_application_ownership(
    client: &SpiClient<'_>,
    relation_oid: u32,
    membership_function_oid: u32,
) -> Result<(), spi::Error> {
    let valid: bool = client
        .select(
            "SELECT EXISTS (
                 SELECT 1
                 FROM pg_catalog.pg_class relation
                 JOIN pg_catalog.pg_proc membership_function
                   ON membership_function.oid = $2::oid
                 CROSS JOIN (
                     SELECT oid
                     FROM pg_catalog.pg_roles
                     WHERE rolname = 'synchro_owner'
                 ) AS synchro_owner
                 WHERE relation.oid = $1::oid
                   AND relation.relowner = membership_function.proowner
                   AND relation.relowner <> synchro_owner.oid
             ) AS valid",
            None,
            &[
                i64::from(relation_oid).into(),
                i64::from(membership_function_oid).into(),
            ],
        )?
        .first()
        .get_by_name("valid")?
        .unwrap_or(false);
    if !valid {
        pgrx::error!("registered relation and membership function owners are invalid");
    }
    Ok(())
}

fn validate_dependency_application_ownership(
    client: &SpiClient<'_>,
    dependency_relation_oid: u32,
    target_relation_oid: u32,
    impact_function: &RegisteredFunction,
) -> Result<(), spi::Error> {
    let valid: bool = client
        .select(
            "SELECT EXISTS (
                 SELECT 1
                 FROM pg_catalog.pg_class dependency_relation
                 JOIN pg_catalog.pg_class target_relation ON target_relation.oid = $2::oid
                 JOIN pg_catalog.pg_proc impact ON impact.oid = $3::oid
                 WHERE dependency_relation.oid = $1::oid
                   AND dependency_relation.relowner = target_relation.relowner
                   AND dependency_relation.relowner = impact.proowner
             ) AS valid",
            None,
            &[
                i64::from(dependency_relation_oid).into(),
                i64::from(target_relation_oid).into(),
                i64::from(impact_function.oid).into(),
            ],
        )?
        .first()
        .get_by_name("valid")?
        .unwrap_or(false);
    if !valid {
        pgrx::error!("membership dependency application owners are invalid");
    }
    Ok(())
}

fn validate_publication_owner(client: &SpiClient<'_>, relation_oid: u32) -> Result<(), spi::Error> {
    let publication_name = configured_publication_name();
    let valid: bool = client
        .select(
            "SELECT NOT EXISTS (
                 SELECT 1
                 FROM pg_catalog.pg_publication publication
                 WHERE publication.pubname = $1
             ) OR EXISTS (
                 SELECT 1
                 FROM pg_catalog.pg_publication publication
                 JOIN pg_catalog.pg_class relation ON relation.oid = $2::oid
                 WHERE publication.pubname = $1
                   AND publication.pubowner = relation.relowner
             ) AS valid",
            None,
            &[
                publication_name.as_str().into(),
                i64::from(relation_oid).into(),
            ],
        )?
        .first()
        .get_by_name("valid")?
        .unwrap_or(false);
    if !valid {
        pgrx::error!("configured publication owner does not match the application relation owner");
    }
    Ok(())
}

fn validate_actor_can_manage_publication(
    client: &SpiClient<'_>,
    actor: pg_sys::Oid,
    relation_oid: u32,
) -> Result<(), spi::Error> {
    let publication_name = configured_publication_name();
    let rows = client.select(
        "SELECT publication.pubowner = $2::oid AS owns_publication
         FROM pg_catalog.pg_publication publication
         WHERE publication.pubname = $1",
        None,
        &[
            publication_name.as_str().into(),
            i64::from(actor.to_u32()).into(),
        ],
    )?;
    if let Some(row) = rows.into_iter().next() {
        let owns_publication = row
            .get_by_name::<bool, &str>("owns_publication")?
            .unwrap_or(false);
        if !owns_publication {
            pgrx::error!("registration actor does not own the configured publication");
        }
        return Ok(());
    }

    validate_actor_owns_relation(client, actor, relation_oid)?;
    let can_create: bool = client
        .select(
            "SELECT pg_catalog.has_database_privilege(
                 $1::oid,
                 pg_catalog.current_database(),
                 'CREATE'
             ) AS can_create",
            None,
            &[i64::from(actor.to_u32()).into()],
        )?
        .first()
        .get_by_name("can_create")?
        .unwrap_or(false);
    if !can_create {
        pgrx::error!("registration actor cannot create the configured publication");
    }
    Ok(())
}

fn validate_relation_privileges(
    client: &SpiClient<'_>,
    relation_oid: u32,
    policy: &PushPolicy,
    has_deleted_at: bool,
) -> Result<(), spi::Error> {
    let requires_write = *policy == PushPolicy::Enabled;
    let requires_delete = requires_write && !has_deleted_at;
    let valid: bool = client
        .select(
            "WITH owner_role AS (
                 SELECT oid
                 FROM pg_catalog.pg_roles
                 WHERE rolname = 'synchro_owner'
             ), relation_acl AS (
                 SELECT relation.relacl, relation.relowner
                 FROM pg_catalog.pg_class relation
                 WHERE relation.oid = $1::oid
             )
             SELECT EXISTS (
                 SELECT 1
                 FROM relation_acl
                 CROSS JOIN owner_role
                 WHERE EXISTS (
                     SELECT 1
                     FROM pg_catalog.aclexplode(
                          COALESCE(relation_acl.relacl, pg_catalog.acldefault('r', relation_acl.relowner))
                     ) AS acl(grantor, grantee, privilege_type, is_grantable)
                     WHERE acl.grantee = owner_role.oid
                       AND acl.privilege_type = 'SELECT'
                 )
                   AND (
                       NOT $2
                       OR (
                           EXISTS (
                               SELECT 1
                               FROM pg_catalog.aclexplode(
                                    COALESCE(relation_acl.relacl, pg_catalog.acldefault('r', relation_acl.relowner))
                               ) AS acl(grantor, grantee, privilege_type, is_grantable)
                               WHERE acl.grantee = owner_role.oid
                                 AND acl.privilege_type = 'INSERT'
                           )
                           AND EXISTS (
                               SELECT 1
                               FROM pg_catalog.aclexplode(
                                    COALESCE(relation_acl.relacl, pg_catalog.acldefault('r', relation_acl.relowner))
                               ) AS acl(grantor, grantee, privilege_type, is_grantable)
                               WHERE acl.grantee = owner_role.oid
                                 AND acl.privilege_type = 'UPDATE'
                           )
                       )
                   )
                    AND (
                       NOT $3
                       OR EXISTS (
                           SELECT 1
                           FROM pg_catalog.aclexplode(
                                COALESCE(relation_acl.relacl, pg_catalog.acldefault('r', relation_acl.relowner))
                           ) AS acl(grantor, grantee, privilege_type, is_grantable)
                           WHERE acl.grantee = owner_role.oid
                             AND acl.privilege_type = 'DELETE'
                       )
                    )
                   AND NOT EXISTS (
                       SELECT 1
                       FROM pg_catalog.aclexplode(
                            COALESCE(relation_acl.relacl, pg_catalog.acldefault('r', relation_acl.relowner))
                       ) AS acl(grantor, grantee, privilege_type, is_grantable)
                       WHERE acl.grantee = owner_role.oid
                         AND acl.privilege_type IN ('INSERT', 'UPDATE', 'DELETE')
                         AND (
                             (acl.privilege_type IN ('INSERT', 'UPDATE') AND NOT $2)
                             OR (acl.privilege_type = 'DELETE' AND NOT $3)
                         )
                   )
              ) AS valid",
            None,
            &[
                i64::from(relation_oid).into(),
                requires_write.into(),
                requires_delete.into(),
            ],
        )?
        .first()
        .get_by_name("valid")?
        .unwrap_or(false);
    if !valid {
        pgrx::error!("synchro_owner direct relation privileges do not match the push policy");
    }
    Ok(())
}

/// Shared RLS policy composition predicate evaluated against one relation OID.
/// Requires row security enabled, table not owned by synchro_owner, exactly one
/// permissive ALL policy scoped exclusively to synchro_owner with non-null USING
/// and WITH CHECK, and no other permissive policy applicable to PUBLIC or any
/// role whose privileges synchro_owner inherits, except explicit shared-read
/// SELECT policies scoped exclusively to synchro_owner with a non-null USING
/// expression.
fn relation_rls_valid_predicate(relation_oid_expr: &str) -> String {
    format!(
        "relation_policy.relrowsecurity
         AND relation_policy.relowner <> owner_role.oid
         AND (
             SELECT count(*)
             FROM pg_catalog.pg_policy policy
             WHERE policy.polrelid = {relation_oid_expr}
               AND policy.polpermissive
               AND policy.polcmd = '*'
               AND cardinality(policy.polroles) = 1
               AND policy.polroles[1] = owner_role.oid
               AND policy.polqual IS NOT NULL
               AND policy.polwithcheck IS NOT NULL
         ) = 1
         AND NOT EXISTS (
             SELECT 1
             FROM pg_catalog.pg_policy policy
             WHERE policy.polrelid = {relation_oid_expr}
               AND policy.polpermissive
               AND (
                   0 = ANY(policy.polroles)
                   OR EXISTS (
                       SELECT 1
                       FROM unnest(policy.polroles) AS pol_role(role_oid)
                       WHERE pol_role.role_oid = 0
                          OR pg_catalog.pg_has_role(owner_role.oid, pol_role.role_oid, 'USAGE')
                   )
               )
               AND NOT (
                   policy.polcmd = '*'
                   AND cardinality(policy.polroles) = 1
                   AND policy.polroles[1] = owner_role.oid
                   AND policy.polqual IS NOT NULL
                   AND policy.polwithcheck IS NOT NULL
               )
               AND NOT (
                   policy.polcmd = 'r'
                   AND cardinality(policy.polroles) = 1
                   AND policy.polroles[1] = owner_role.oid
                   AND policy.polqual IS NOT NULL
               )
         )"
    )
}

fn validate_relation_rls(client: &SpiClient<'_>, relation_oid: u32) -> Result<(), spi::Error> {
    let predicate = relation_rls_valid_predicate("$1::oid");
    let query = format!(
        "WITH owner_role AS (
             SELECT oid
             FROM pg_catalog.pg_roles
             WHERE rolname = 'synchro_owner'
         ), relation_policy AS (
             SELECT relation.relrowsecurity, relation.relowner
             FROM pg_catalog.pg_class relation
             WHERE relation.oid = $1::oid
         )
         SELECT EXISTS (
             SELECT 1
             FROM relation_policy
             CROSS JOIN owner_role
             WHERE {predicate}
         ) AS valid"
    );
    let valid: bool = client
        .select(&query, None, &[i64::from(relation_oid).into()])?
        .first()
        .get_by_name("valid")?
        .unwrap_or(false);
    if !valid {
        pgrx::error!("registered relation row-level security policy is invalid");
    }
    Ok(())
}

fn validate_owner_row_security_active(
    client: &SpiClient<'_>,
    relation_oid: u32,
) -> Result<(), spi::Error> {
    let active: bool = client
        .select(
            "SELECT pg_catalog.row_security_active($1::oid) AS active",
            None,
            &[i64::from(relation_oid).into()],
        )?
        .first()
        .get_by_name("active")?
        .unwrap_or(false);
    if !active {
        pgrx::error!("row-level security is not active for synchro_owner");
    }
    Ok(())
}

fn with_registration_actor_ddl<R, F>(actor: pg_sys::Oid, body: F) -> R
where
    F: FnOnce() -> R + std::panic::UnwindSafe,
{
    let mut saved_user_id = pg_sys::InvalidOid;
    let mut saved_sec_context = 0;
    unsafe {
        pg_sys::GetUserIdAndSecContext(&mut saved_user_id, &mut saved_sec_context);
        pg_sys::SetUserIdAndSecContext(
            actor,
            saved_sec_context | pg_sys::SECURITY_LOCAL_USERID_CHANGE as i32,
        );
    }
    // SAFETY: PgTryBuilder restores the saved definer identity on every exit path.
    PgTryBuilder::new(body)
        .finally(move || unsafe {
            pg_sys::SetUserIdAndSecContext(saved_user_id, saved_sec_context);
        })
        .execute()
}

fn load_and_validate_primary_key(
    client: &SpiClient<'_>,
    relation_oid: u32,
    requested_column: &str,
) -> Result<PrimaryKey, spi::Error> {
    let rows = client.select(
        "SELECT a.attname::text AS attname,
                a.attnotnull AS attnotnull,
                a.atttypid::bigint AS type_oid,
                pg_catalog.format_type(a.atttypid, a.atttypmod) AS sql_type,
                i.indnkeyatts::integer AS key_count,
                (i.indpred IS NULL) AS is_not_partial,
                (i.indexprs IS NULL) AS has_no_expressions,
                i.indimmediate AS is_immediate,
                key.attnum::integer AS key_attnum,
                c.relreplident::text AS replica_identity,
                a.attidentity::text AS identity,
                a.attgenerated::text AS generated
         FROM pg_catalog.pg_class c
         JOIN pg_catalog.pg_index i ON i.indrelid = c.oid AND i.indisprimary
         JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS key(attnum, ordinality)
           ON key.ordinality <= i.indnkeyatts
         LEFT JOIN pg_catalog.pg_attribute a
           ON a.attrelid = c.oid AND a.attnum = key.attnum AND NOT a.attisdropped
         WHERE c.oid = $1::oid
         ORDER BY key.ordinality",
        None,
        &[i64::from(relation_oid).into()],
    )?;
    let rows = rows
        .into_iter()
        .map(|row| catalog_primary_key_from_row(&row))
        .collect::<Result<Vec<_>, spi::Error>>()?;
    primary_key_from_rows(&rows, requested_column)
}

fn catalog_primary_key_from_row(
    row: &SpiHeapTupleData<'_>,
) -> Result<CatalogPrimaryKey, spi::Error> {
    Ok(CatalogPrimaryKey {
        column: row
            .get_by_name::<String, &str>("attname")?
            .unwrap_or_else(|| pgrx::error!("registered relation primary key must be a column")),
        not_null: row
            .get_by_name::<bool, &str>("attnotnull")?
            .unwrap_or(false),
        type_oid: row
            .get_by_name::<i64, &str>("type_oid")?
            .map(checked_oid)
            .unwrap_or_else(|| pgrx::error!("registered relation primary key has no type OID")),
        sql_type: row
            .get_by_name::<String, &str>("sql_type")?
            .unwrap_or_else(|| pgrx::error!("registered relation primary key has no SQL type")),
        key_count: row
            .get_by_name::<i32, &str>("key_count")?
            .unwrap_or_else(|| pgrx::error!("primary key metadata is incomplete")),
        is_not_partial: row
            .get_by_name::<bool, &str>("is_not_partial")?
            .unwrap_or(false),
        has_no_expressions: row
            .get_by_name::<bool, &str>("has_no_expressions")?
            .unwrap_or(false),
        is_immediate: row
            .get_by_name::<bool, &str>("is_immediate")?
            .unwrap_or(false),
        key_attnum: row.get_by_name::<i32, &str>("key_attnum")?.unwrap_or(0),
        replica_identity: row
            .get_by_name::<String, &str>("replica_identity")?
            .unwrap_or_default(),
        identity: row
            .get_by_name::<String, &str>("identity")?
            .unwrap_or_default(),
        generated: row
            .get_by_name::<String, &str>("generated")?
            .unwrap_or_default(),
    })
}

fn primary_key_from_rows(
    rows: &[CatalogPrimaryKey],
    requested_column: &str,
) -> Result<PrimaryKey, spi::Error> {
    let Some(first) = rows.first() else {
        pgrx::error!("registered relation must have one declared primary key");
    };
    if first.key_count != 1 || rows.len() != 1 {
        pgrx::error!("registered relation primary key must have exactly one column");
    }
    if !first.is_not_partial || !first.has_no_expressions {
        pgrx::error!("registered relation primary key must be a plain non-partial key");
    }
    if !first.is_immediate {
        pgrx::error!("registered relation primary key must not be deferrable");
    }
    if !matches!(first.replica_identity.as_str(), "d" | "f") {
        pgrx::error!("registered relation requires REPLICA IDENTITY DEFAULT");
    }
    if first.key_attnum <= 0 {
        pgrx::error!("registered relation primary key must be a column");
    }
    if !first.not_null {
        pgrx::error!("registered relation primary key must be non-null");
    }
    if first.column != requested_column {
        pgrx::error!(
            "requested primary key column {:?} does not match declared primary key {:?}",
            requested_column,
            first.column
        );
    }
    let portable_type =
        primary_key_portable_type(first.type_oid, &first.sql_type).unwrap_or_else(|| {
            pgrx::error!(
                "registered relation primary key type {:?} is not portable",
                first.sql_type
            )
        });
    Ok(PrimaryKey {
        column: first.column.clone(),
        sql_type: first.sql_type.clone(),
        portable_type,
        type_oid: first.type_oid,
        database_generated: first.identity == "a" || !first.generated.is_empty(),
    })
}

fn validate_push_policy_key(policy: &PushPolicy, primary_key: &PrimaryKey) {
    if matches!(policy, PushPolicy::Enabled) && primary_key.database_generated {
        pgrx::error!(
            "registered primary key {:?} is generated by the database, and a push-enabled table requires a client key",
            primary_key.column
        );
    }
}

fn primary_key_from_catalog(
    catalog: &GenerationCatalog,
    relation_oid: u32,
    requested_column: &str,
) -> Result<PrimaryKey, spi::Error> {
    let rows = catalog
        .primary_keys
        .get(&relation_oid)
        .map(Vec::as_slice)
        .unwrap_or_default();
    primary_key_from_rows(rows, requested_column)
}

/// PostgreSQL format's %s uses the type output function, just like pgoutput
/// and the capture fence. Explicit text casts change inet and bpchar keys.
pub(crate) fn key_output_sql(expression: &str) -> String {
    format!("pg_catalog.format('%s', {expression})")
}

/// Fences, the WAL worker, and clients identify a row by the text form of its
/// key. The output function of each of these built-in types reads no
/// configuration parameter, and equal text means an equal key.
pub(crate) const REGISTERED_KEY_TYPE_OIDS: [pg_sys::Oid; 17] = [
    pg_sys::INT2OID,
    pg_sys::INT4OID,
    pg_sys::INT8OID,
    pg_sys::TEXTOID,
    pg_sys::VARCHAROID,
    pg_sys::BPCHAROID,
    pg_sys::UUIDOID,
    pg_sys::INETOID,
    pg_sys::CIDROID,
    pg_sys::MACADDROID,
    pg_sys::MACADDR8OID,
    pg_sys::INT4RANGEOID,
    pg_sys::INT8RANGEOID,
    pg_sys::NUMRANGEOID,
    pg_sys::INT4MULTIRANGEOID,
    pg_sys::INT8MULTIRANGEOID,
    pg_sys::NUMMULTIRANGEOID,
];

fn primary_key_portable_type(type_oid: u32, sql_type: &str) -> Option<String> {
    if !REGISTERED_KEY_TYPE_OIDS.contains(&pg_sys::Oid::from(type_oid)) {
        return None;
    }
    normalize_portable_type_name(sql_type)
        .filter(|portable| matches!(*portable, "string" | "int" | "int64"))
        .map(str::to_string)
}

pub(crate) fn acquire_registry_write_lock(client: &SpiClient<'_>) -> Result<(), spi::Error> {
    client.select(
        "SELECT pg_catalog.pg_advisory_xact_lock($1::bigint)",
        None,
        &[REGISTRY_WRITE_LOCK_KEY.into()],
    )?;
    Ok(())
}

pub(crate) fn acquire_registry_read_lock(client: &SpiClient<'_>) -> Result<(), spi::Error> {
    client.select(
        "SELECT pg_catalog.pg_advisory_xact_lock_shared($1::bigint)",
        None,
        &[REGISTRY_WRITE_LOCK_KEY.into()],
    )?;
    Ok(())
}

pub(crate) fn acquire_source_write_gate(client: &SpiClient<'_>) -> Result<(), spi::Error> {
    client.select(
        "SELECT pg_catalog.pg_advisory_xact_lock($1::bigint)",
        None,
        &[crate::SOURCE_WRITE_GATE_LOCK_KEY.into()],
    )?;
    Ok(())
}

fn latest_complete_generation(client: &SpiClient<'_>) -> Result<BaseGeneration, spi::Error> {
    let rows = client.select(
        "SELECT rg.generation, rg.stream_generation::text AS stream_generation
          FROM synchro.sync_registry_generations rg
          JOIN (SELECT * FROM synchro.sync_runtime_state WHERE singleton LIMIT 1) AS rs
           ON rs.stream_generation = rg.stream_generation
         WHERE rg.state IN ('active', 'pending')
           AND rg.validated
         ORDER BY rg.generation DESC
         LIMIT 1",
        None,
        &[],
    )?;
    let row = rows
        .into_iter()
        .next()
        .unwrap_or_else(|| pgrx::error!("there is no complete registry generation"));
    let generation = row
        .get_by_name::<i64, &str>("generation")?
        .unwrap_or_else(|| pgrx::error!("complete registry generation has no number"));
    let stream_generation = row
        .get_by_name::<String, &str>("stream_generation")?
        .unwrap_or_else(|| pgrx::error!("complete registry generation has no stream generation"));
    if generation <= 0 {
        pgrx::error!("complete registry generation is invalid");
    }
    Ok(BaseGeneration {
        generation,
        stream_generation,
    })
}

fn create_next_generation(
    client: &mut SpiClient<'_>,
    base: &BaseGeneration,
) -> Result<i64, spi::Error> {
    let bootstrap_active = client
        .select(
            "SELECT EXISTS (
                 SELECT 1
                 FROM synchro.sync_stream_resets
                 WHERE operation_kind = 'projection_bootstrap'
                   AND lifecycle IN ('preparing', 'baseline_staged', 'catching_up')
             ) AS active",
            None,
            &[],
        )?
        .first()
        .get_by_name::<bool, &str>("active")?
        .unwrap_or(true);
    if bootstrap_active {
        pgrx::error!("registry configuration is locked by a projection bootstrap");
    }
    let generation_rows = client.update(
        "INSERT INTO synchro.sync_registry_generations (
             stream_generation, state, validated, parent_generation
         )
         VALUES ($1, 'pending', false, $2)
         RETURNING generation",
        None,
        &[
            base.stream_generation.as_str().into(),
            base.generation.into(),
        ],
    )?;
    let new_generation = generation_rows
        .first()
        .get_by_name::<i64, &str>("generation")?
        .unwrap_or_else(|| pgrx::error!("creating registry generation returned no generation"));
    if new_generation <= base.generation {
        pgrx::error!("registry generation did not advance");
    }

    client.update(
        "INSERT INTO synchro.sync_registry (
            registry_generation,
            relation_id,
            registration_kind,
            table_id,
            primary_key_field_id,
            table_name,
            physical_schema,
            physical_relation,
             physical_relation_oid,
             replica_identity, capture_filter,
             composition,
             membership_function_oid,
             membership_function_schema,
             membership_function_name,
             membership_function_fingerprint,
             max_scope_fanout,
            pk_column,
            pk_type,
            pk_portable_type,
            capture_key_columns,
            updated_at_col,
            deleted_at_col,
            push_policy,
            sync_columns,
            exclude_columns,
            has_updated_at,
            has_deleted_at,
            created_at,
            updated_at
         )
         SELECT
             $1,
             relation_id,
             registration_kind,
             table_id,
            primary_key_field_id,
            table_name,
            physical_schema,
            physical_relation,
             physical_relation_oid,
             replica_identity, capture_filter,
             composition,
             membership_function_oid,
             membership_function_schema,
             membership_function_name,
             membership_function_fingerprint,
             max_scope_fanout,
             pk_column,
             pk_type,
             pk_portable_type,
             capture_key_columns,
            updated_at_col,
            deleted_at_col,
            push_policy,
            sync_columns,
            exclude_columns,
            has_updated_at,
            has_deleted_at,
            created_at,
            now()
          FROM synchro.sync_registry
         WHERE registry_generation = $2",
        None,
        &[new_generation.into(), base.generation.into()],
    )?;
    client.update(
        "INSERT INTO synchro.sync_registry_fields (
             registry_generation, relation_id, field_id, physical_column,
             portable_type, native_json, decimal_precision, decimal_scale,
             nullable, writable, primary_key, physical_type_oid, physical_typmod
         )
         SELECT $1, relation_id, field_id, physical_column,
                 portable_type, native_json, decimal_precision, decimal_scale,
                nullable, writable, primary_key, physical_type_oid, physical_typmod
          FROM synchro.sync_registry_fields
         WHERE registry_generation = $2",
        None,
        &[new_generation.into(), base.generation.into()],
    )?;
    client.update(
        "INSERT INTO synchro.sync_capture_dependency_fields (
             registry_generation, relation_id, physical_column,
             portable_type, nullable, capture_key, physical_type_oid, physical_typmod
         )
         SELECT $1, relation_id, physical_column,
                portable_type, nullable, capture_key, physical_type_oid, physical_typmod
         FROM synchro.sync_capture_dependency_fields
         WHERE registry_generation = $2",
        None,
        &[new_generation.into(), base.generation.into()],
    )?;
    client.update(
        "INSERT INTO synchro.sync_membership_dependencies (
             registry_generation, dependency_id, dependency_relation_id,
             dependency_registration_kind, target_relation_id,
             impact_function_oid, impact_function_schema,
             impact_function_name, max_impact_rows, dependency_field_ids,
             dependency_columns, impact_function_fingerprint
         )
         SELECT $1, dependency_id, dependency_relation_id,
                dependency_registration_kind, target_relation_id,
                impact_function_oid, impact_function_schema,
                impact_function_name, max_impact_rows, dependency_field_ids,
                dependency_columns, impact_function_fingerprint
          FROM synchro.sync_membership_dependencies
         WHERE registry_generation = $2",
        None,
        &[new_generation.into(), base.generation.into()],
    )?;

    Ok(new_generation)
}

/// Validate the pending generation and record its source requirement in one
/// checked update. Every registration path uses this writer.
fn mark_generation_validated(
    client: &mut SpiClient<'_>,
    generation: i64,
) -> Result<(), spi::Error> {
    let requirement = crate::schema::evaluate_source_requirement(client, generation)?;
    let count = client
        .update(
            "UPDATE synchro.sync_registry_generations
             SET validated = true, source_requirement = $2
             WHERE generation = $1 AND state = 'pending' AND NOT validated
               AND source_requirement IS NULL",
            None,
            &[generation.into(), requirement.into()],
        )?
        .len();
    if count != 1 {
        pgrx::error!("pending registry generation is invalid");
    }
    Ok(())
}

/// Preserve the activation when a replacement slot can start after this transaction commits.
///
/// The direct message still follows, so the new slot can decode the
/// activation of one generation twice. The worker ignores a repeated
/// activation of a generation that the active chain already contains.
fn queue_registry_activation_if_unbound(
    client: &mut SpiClient<'_>,
    generation: i64,
) -> Result<(), spi::Error> {
    client.update(
        "WITH unbound AS (
             SELECT singleton
             FROM synchro.sync_runtime_state
             WHERE singleton AND active_slot_name IS NULL
             FOR UPDATE
         )
         INSERT INTO synchro.sync_registry_activation_requests (registry_generation)
         SELECT $1 FROM unbound
         ON CONFLICT (registry_generation) DO NOTHING",
        None,
        &[generation.into()],
    )?;
    Ok(())
}

fn emit_registry_activation(client: &mut SpiClient<'_>, generation: i64) -> Result<(), spi::Error> {
    if generation <= 0 {
        pgrx::error!("registry generation is invalid");
    }
    let payload = format!(r#"{{"generation":{generation},"action":"activate"}}"#);
    if payload.len() > 4096 {
        pgrx::error!("Synchro capture control exceeds limit");
    }
    client.select(
        "SELECT pg_catalog.pg_logical_emit_message(
             true,
             'synchro_registry',
             pg_catalog.convert_to($1, 'UTF8')
         )",
        None,
        &[payload.as_str().into()],
    )?;
    Ok(())
}

/// A pending path with a recorded or unknown bootstrap requirement remains
/// pending until the operator has staged and verified an exported-snapshot
/// projection bootstrap. Other generations keep the normal commit-ordered WAL
/// activation path.
fn emit_registry_activation_when_ready(
    client: &mut SpiClient<'_>,
    generation: i64,
) -> Result<(), spi::Error> {
    if crate::schema::generation_requires_projection_bootstrap(client, generation)? {
        return Ok(());
    }
    queue_registry_activation_if_unbound(client, generation)?;
    emit_registry_activation(client, generation)
}

pub(crate) fn active_registration_for_logical_name(
    client: &SpiClient<'_>,
    generation: i64,
    table_name: &str,
) -> Result<Option<TableRegistration>, spi::Error> {
    let rows = client.select(
        "SELECT registry_generation,
                relation_id::text AS relation_id,
                registration_kind,
                table_id::text AS table_id,
                primary_key_field_id::text AS primary_key_field_id,
                table_name,
                physical_schema::text AS physical_schema,
                physical_relation::text AS physical_relation,
                physical_relation_oid::bigint AS physical_relation_oid,
                replica_identity::text AS replica_identity, capture_filter,
                composition,
                membership_function_oid::bigint AS membership_function_oid,
                membership_function_schema::text AS membership_function_schema,
                membership_function_name::text AS membership_function_name,
                membership_function_fingerprint,
                max_scope_fanout,
                pk_column,
                pk_type,
                pk_portable_type,
                capture_key_columns,
                updated_at_col,
                deleted_at_col,
                push_policy,
                sync_columns,
                exclude_columns,
                has_updated_at,
                has_deleted_at
          FROM synchro.sync_registry
         WHERE registry_generation = $1
           AND table_name = $2
           AND registration_kind = 'synced'",
        None,
        &[generation.into(), table_name.into()],
    )?;
    let Some(row) = rows.into_iter().next() else {
        return Ok(None);
    };
    let mut registration = registration_from_row(client, &row)?;
    registration.fields = load_field_registrations(client, generation, &registration.relation_id)?;
    registration.capture_fields =
        load_capture_field_registrations(client, generation, &registration.relation_id)?;
    Ok(Some(registration))
}

fn active_registration_for_unregister(
    client: &SpiClient<'_>,
    generation: i64,
    table_name: &str,
) -> Result<Option<TableRegistration>, spi::Error> {
    let direct = active_registration_for_logical_name(client, generation, table_name)?;
    if direct.is_some() {
        return Ok(direct);
    }

    let input_parts: Option<Vec<String>> = client
        .select(
            "SELECT pg_catalog.parse_ident($1, false)",
            None,
            &[table_name.into()],
        )?
        .first()
        .get_one()?;
    let Some(parts) = input_parts else {
        return Ok(None);
    };
    if parts.len() != 2 {
        return Ok(None);
    }

    let rows = client.select(
        "SELECT registry_generation,
                relation_id::text AS relation_id,
                registration_kind,
                table_id::text AS table_id,
                primary_key_field_id::text AS primary_key_field_id,
                table_name,
                physical_schema::text AS physical_schema,
                physical_relation::text AS physical_relation,
                physical_relation_oid::bigint AS physical_relation_oid,
                replica_identity::text AS replica_identity, capture_filter,
                composition,
                membership_function_oid::bigint AS membership_function_oid,
                membership_function_schema::text AS membership_function_schema,
                membership_function_name::text AS membership_function_name,
                membership_function_fingerprint,
                max_scope_fanout,
                pk_column,
                pk_type,
                pk_portable_type,
                capture_key_columns,
                updated_at_col,
                deleted_at_col,
                push_policy,
                sync_columns,
                exclude_columns,
                has_updated_at,
                has_deleted_at
          FROM synchro.sync_registry
          WHERE registry_generation = $1
            AND physical_schema = $2::name
            AND physical_relation = $3::name
            AND registration_kind = 'synced'",
        None,
        &[
            generation.into(),
            parts[0].as_str().into(),
            parts[1].as_str().into(),
        ],
    )?;
    let Some(row) = rows.into_iter().next() else {
        return Ok(None);
    };
    let mut registration = registration_from_row(client, &row)?;
    registration.fields = load_field_registrations(client, generation, &registration.relation_id)?;
    registration.capture_fields =
        load_capture_field_registrations(client, generation, &registration.relation_id)?;
    Ok(Some(registration))
}

fn reject_physical_registration_collision(
    client: &SpiClient<'_>,
    generation: i64,
    table_name: &str,
    relation_oid: u32,
) -> Result<(), spi::Error> {
    let collision: bool = client
        .select(
            "SELECT EXISTS (
                 SELECT 1
                  FROM synchro.sync_registry
                 WHERE registry_generation = $1
                   AND physical_relation_oid = $2::oid
                   AND table_name <> $3
             ) AS collision",
            None,
            &[
                generation.into(),
                i64::from(relation_oid).into(),
                table_name.into(),
            ],
        )?
        .first()
        .get_by_name("collision")?
        .unwrap_or(true);
    if collision {
        pgrx::error!("physical relation is already registered under another logical table");
    }
    Ok(())
}

fn new_logical_id(client: &SpiClient<'_>, kind: &str) -> String {
    client
        .select(
            "INSERT INTO synchro.sync_logical_ids (logical_id, kind)
             VALUES (gen_random_uuid(), $1)
             RETURNING logical_id::text AS logical_id",
            None,
            &[kind.into()],
        )
        .unwrap_or_else(|error| pgrx::error!("creating {} ID: {}", kind, error))
        .first()
        .get_by_name::<String, &str>("logical_id")
        .unwrap_or_else(|error| pgrx::error!("reading {} ID: {}", kind, error))
        .unwrap_or_else(|| pgrx::error!("creating {} ID returned no value", kind))
}

fn build_field_registrations(
    client: &SpiClient<'_>,
    relation_oid: u32,
    sync_columns: &[String],
    pk_column: &str,
    updated_at_column: &str,
    deleted_at_column: &str,
    retained: Option<&[FieldRegistration]>,
) -> Result<Vec<FieldRegistration>, spi::Error> {
    let sync_column_refs: Vec<&str> = sync_columns.iter().map(String::as_str).collect();
    let rows = client.select(
        "SELECT a.attname::text AS physical_column,
                pg_catalog.format_type(a.atttypid, a.atttypmod) AS sql_type,
                a.atttypid::bigint AS type_oid,
                a.atttypmod::integer AS typmod,
                NOT a.attnotnull AS nullable,
                a.attidentity::text AS identity,
                a.attgenerated::text AS generated
         FROM pg_catalog.pg_attribute a
         WHERE a.attrelid = $1::oid
           AND a.attnum > 0
           AND NOT a.attisdropped
           AND a.attname::text = ANY($2)
         ORDER BY a.attnum",
        None,
        &[i64::from(relation_oid).into(), sync_column_refs.into()],
    )?;
    let columns = rows
        .into_iter()
        .map(|row| catalog_column_from_row(&row))
        .collect::<Result<Vec<_>, spi::Error>>()?;
    let retained_by_column = retained
        .unwrap_or_default()
        .iter()
        .map(|field| (field.physical_column.as_str(), field))
        .collect::<std::collections::HashMap<_, _>>();
    field_registrations_from_catalog(
        &columns,
        sync_columns,
        pk_column,
        updated_at_column,
        deleted_at_column,
        |column| {
            retained_by_column
                .get(column)
                .map(|retained| retained.field_id.clone())
                .unwrap_or_else(|| new_logical_id(client, "field"))
        },
    )
}

fn build_capture_field_registrations(
    client: &SpiClient<'_>,
    relation_oid: u32,
    capture_key_columns: &[String],
    captured_columns: &[String],
) -> Result<Vec<CaptureFieldRegistration>, spi::Error> {
    let mut requested = capture_key_columns.to_vec();
    requested.extend(captured_columns.iter().cloned());
    requested.sort_by(|left, right| left.as_bytes().cmp(right.as_bytes()));
    requested.dedup();
    if requested.len() != capture_key_columns.len() + captured_columns.len() {
        pgrx::error!("capture dependency fields are duplicated");
    }
    let requested_refs = requested.iter().map(String::as_str).collect::<Vec<_>>();
    let rows = client.select(
        "SELECT attribute.attname::text AS physical_column,
                 pg_catalog.format_type(attribute.atttypid, attribute.atttypmod) AS sql_type,
                 attribute.atttypid::bigint AS type_oid,
                 attribute.atttypmod::integer AS typmod,
                 NOT attribute.attnotnull AS nullable,
                 attribute.attidentity::text AS identity,
                 attribute.attgenerated::text AS generated
         FROM pg_catalog.pg_attribute attribute
         WHERE attribute.attrelid = $1::oid
           AND attribute.attnum > 0
           AND NOT attribute.attisdropped
           AND attribute.attname::text = ANY($2)
         ORDER BY attribute.attnum",
        None,
        &[i64::from(relation_oid).into(), requested_refs.into()],
    )?;
    let columns = rows
        .into_iter()
        .map(|row| catalog_column_from_row(&row))
        .collect::<Result<Vec<_>, spi::Error>>()?;
    capture_field_registrations_from_catalog(&columns, capture_key_columns, captured_columns)
}

fn insert_field_registrations(
    client: &mut SpiClient<'_>,
    generation: i64,
    relation_id: &str,
    fields: &[FieldRegistration],
) -> Result<(), spi::Error> {
    for field in fields {
        client.update(
            "INSERT INTO synchro.sync_registry_fields (
                 registry_generation, relation_id, field_id, physical_column,
                 portable_type, native_json, decimal_precision, decimal_scale,
                 nullable, writable, primary_key, physical_type_oid, physical_typmod
             ) VALUES ($1, $2::uuid, $3::uuid, $4, $5, $6, $7, $8, $9, $10, $11, $12::oid, $13)",
            None,
            &[
                generation.into(),
                relation_id.into(),
                field.field_id.as_str().into(),
                field.physical_column.as_str().into(),
                field.portable_type.as_str().into(),
                field.native_json.into(),
                field.decimal_precision.into(),
                field.decimal_scale.into(),
                field.nullable.into(),
                field.writable.into(),
                field.primary_key.into(),
                field.physical_type_oid.map(i64::from).into(),
                field.physical_typmod.into(),
            ],
        )?;
    }
    Ok(())
}

fn insert_capture_field_registrations(
    client: &mut SpiClient<'_>,
    generation: i64,
    relation_id: &str,
    fields: &[CaptureFieldRegistration],
) -> Result<(), spi::Error> {
    for field in fields {
        client.update(
            "INSERT INTO synchro.sync_capture_dependency_fields (
                 registry_generation, relation_id, physical_column,
                 portable_type, nullable, capture_key, physical_type_oid, physical_typmod
             ) VALUES ($1, $2::uuid, $3, $4, $5, $6, $7::oid, $8)",
            None,
            &[
                generation.into(),
                relation_id.into(),
                field.physical_column.as_str().into(),
                field.portable_type.as_str().into(),
                field.nullable.into(),
                field.capture_key.into(),
                field.physical_type_oid.map(i64::from).into(),
                field.physical_typmod.into(),
            ],
        )?;
    }
    Ok(())
}

fn catalog_column_from_row(row: &SpiHeapTupleData<'_>) -> Result<CatalogColumn, spi::Error> {
    Ok(CatalogColumn {
        physical_column: row
            .get_by_name::<String, &str>("physical_column")?
            .unwrap_or_else(|| pgrx::error!("registered field has no physical column")),
        sql_type: row
            .get_by_name::<String, &str>("sql_type")?
            .unwrap_or_else(|| pgrx::error!("registered field has no SQL type")),
        type_oid: row
            .get_by_name::<i64, &str>("type_oid")?
            .map(checked_oid)
            .unwrap_or_else(|| pgrx::error!("registered field has no physical type OID")),
        typmod: row.get_by_name::<i32, &str>("typmod")?.unwrap_or(-1),
        nullable: row
            .get_by_name::<bool, &str>("nullable")?
            .unwrap_or_else(|| pgrx::error!("registered field has no nullability")),
        identity: row
            .get_by_name::<String, &str>("identity")?
            .unwrap_or_default(),
        generated: row
            .get_by_name::<String, &str>("generated")?
            .unwrap_or_default(),
    })
}

fn field_registrations_from_catalog(
    columns: &[CatalogColumn],
    sync_columns: &[String],
    pk_column: &str,
    updated_at_column: &str,
    deleted_at_column: &str,
    field_id: impl Fn(&str) -> String,
) -> Result<Vec<FieldRegistration>, spi::Error> {
    let requested = sync_columns
        .iter()
        .map(String::as_str)
        .collect::<std::collections::HashSet<_>>();
    let mut fields = Vec::with_capacity(sync_columns.len());
    for column in columns
        .iter()
        .filter(|column| requested.contains(column.physical_column.as_str()))
    {
        let portable_type = normalize_portable_type_name(&column.sql_type)
            .unwrap_or_else(|| {
                pgrx::error!(
                    "registered field {:?} has unsupported type {:?}",
                    column.physical_column,
                    column.sql_type
                )
            })
            .to_string();
        let (decimal_precision, decimal_scale) = if portable_type == "decimal" {
            parse_decimal_metadata(&column.sql_type)
                .unwrap_or_else(|| pgrx::error!("decimal field has no precision and scale"))
        } else {
            (None, None)
        };
        let primary_key = column.physical_column == pk_column;
        let writable = !primary_key
            && column.physical_column != updated_at_column
            && column.physical_column != deleted_at_column
            && column.physical_column != "created_at"
            && column.identity != "a"
            && column.generated.is_empty();
        fields.push(FieldRegistration {
            field_id: field_id(&column.physical_column),
            physical_column: column.physical_column.clone(),
            portable_type,
            native_json: matches!(column.sql_type.as_str(), "json" | "jsonb"),
            decimal_precision,
            decimal_scale,
            nullable: column.nullable,
            writable,
            primary_key,
            physical_type_oid: Some(column.type_oid),
            physical_typmod: Some(column.typmod),
        });
    }
    if fields.len() != sync_columns.len() {
        pgrx::error!("registered field identity does not cover the synced projection");
    }
    Ok(fields)
}

fn retained_field_registrations_from_catalog(
    columns: &[CatalogColumn],
    sync_columns: &[String],
    pk_column: &str,
    updated_at_column: &str,
    deleted_at_column: &str,
    retained: &[FieldRegistration],
) -> Result<Vec<FieldRegistration>, spi::Error> {
    let retained_by_column = retained
        .iter()
        .map(|field| (field.physical_column.as_str(), field))
        .collect::<std::collections::HashMap<_, _>>();
    field_registrations_from_catalog(
        columns,
        sync_columns,
        pk_column,
        updated_at_column,
        deleted_at_column,
        |column| {
            retained_by_column
                .get(column)
                .map(|retained| retained.field_id.clone())
                .unwrap_or_else(|| pgrx::error!("registered field metadata has drifted"))
        },
    )
}

fn capture_field_registrations_from_catalog(
    columns: &[CatalogColumn],
    capture_key_columns: &[String],
    captured_columns: &[String],
) -> Result<Vec<CaptureFieldRegistration>, spi::Error> {
    let mut requested = capture_key_columns.to_vec();
    requested.extend(captured_columns.iter().cloned());
    requested.sort_by(|left, right| left.as_bytes().cmp(right.as_bytes()));
    requested.dedup();
    if requested.len() != capture_key_columns.len() + captured_columns.len() {
        pgrx::error!("capture dependency fields are duplicated");
    }
    let requested = requested
        .iter()
        .map(String::as_str)
        .collect::<std::collections::HashSet<_>>();
    let capture_keys = capture_key_columns
        .iter()
        .map(String::as_str)
        .collect::<std::collections::HashSet<_>>();
    let mut fields = Vec::with_capacity(requested.len());
    for column in columns
        .iter()
        .filter(|column| requested.contains(column.physical_column.as_str()))
    {
        let portable_type = normalize_portable_type_name(&column.sql_type)
            .unwrap_or_else(|| {
                pgrx::error!(
                    "capture dependency field {:?} has unsupported type {:?}",
                    column.physical_column,
                    column.sql_type
                )
            })
            .to_string();
        fields.push(CaptureFieldRegistration {
            capture_key: capture_keys.contains(column.physical_column.as_str()),
            physical_column: column.physical_column.clone(),
            portable_type,
            nullable: column.nullable,
            physical_type_oid: Some(column.type_oid),
            physical_typmod: Some(column.typmod),
        });
    }
    if fields.len() != requested.len()
        || fields.iter().filter(|field| field.capture_key).count() != capture_key_columns.len()
        || fields
            .iter()
            .any(|field| field.capture_key && field.nullable)
    {
        pgrx::error!("capture dependency projection is incomplete");
    }
    Ok(fields)
}

fn load_field_registrations(
    client: &SpiClient<'_>,
    generation: i64,
    relation_id: &str,
) -> Result<Vec<FieldRegistration>, spi::Error> {
    let rows = client.select(
        "SELECT field_id::text AS field_id,
                physical_column::text AS physical_column,
                portable_type, native_json, decimal_precision, decimal_scale,
                nullable, writable, primary_key,
                physical_type_oid::bigint AS physical_type_oid,
                physical_typmod
         FROM synchro.sync_registry_fields
         WHERE registry_generation = $1 AND relation_id = $2::uuid
         ORDER BY field_id",
        None,
        &[generation.into(), relation_id.into()],
    )?;
    let mut fields = Vec::new();
    for row in rows {
        fields.push(field_registration_from_row(&row)?);
    }
    Ok(fields)
}

fn load_field_registrations_for_generation(
    client: &SpiClient<'_>,
    generation: i64,
) -> Result<std::collections::HashMap<String, Vec<FieldRegistration>>, spi::Error> {
    let rows = client.select(
        "SELECT relation_id::text AS relation_id,
                field_id::text AS field_id,
                physical_column::text AS physical_column,
                portable_type, native_json, decimal_precision, decimal_scale,
                nullable, writable, primary_key,
                physical_type_oid::bigint AS physical_type_oid,
                physical_typmod
         FROM synchro.sync_registry_fields
         WHERE registry_generation = $1
         ORDER BY relation_id, field_id",
        None,
        &[generation.into()],
    )?;
    let mut fields = std::collections::HashMap::new();
    for row in rows {
        let relation_id = row
            .get_by_name::<String, &str>("relation_id")?
            .unwrap_or_else(|| pgrx::error!("registry field has no relation ID"));
        fields
            .entry(relation_id)
            .or_insert_with(Vec::new)
            .push(field_registration_from_row(&row)?);
    }
    Ok(fields)
}

fn field_registration_from_row(
    row: &SpiHeapTupleData<'_>,
) -> Result<FieldRegistration, spi::Error> {
    Ok(FieldRegistration {
        field_id: row
            .get_by_name::<String, &str>("field_id")?
            .unwrap_or_else(|| pgrx::error!("registry field has no field ID")),
        physical_column: row
            .get_by_name::<String, &str>("physical_column")?
            .unwrap_or_else(|| pgrx::error!("registry field has no physical column")),
        portable_type: row
            .get_by_name::<String, &str>("portable_type")?
            .unwrap_or_else(|| pgrx::error!("registry field has no portable type")),
        native_json: row
            .get_by_name::<bool, &str>("native_json")?
            .unwrap_or_else(|| pgrx::error!("registry field has no native JSON state")),
        decimal_precision: row.get_by_name::<i32, &str>("decimal_precision")?,
        decimal_scale: row.get_by_name::<i32, &str>("decimal_scale")?,
        nullable: row
            .get_by_name::<bool, &str>("nullable")?
            .unwrap_or_else(|| pgrx::error!("registry field has no nullability")),
        writable: row
            .get_by_name::<bool, &str>("writable")?
            .unwrap_or_else(|| pgrx::error!("registry field has no writable state")),
        primary_key: row
            .get_by_name::<bool, &str>("primary_key")?
            .unwrap_or_else(|| pgrx::error!("registry field has no primary-key state")),
        physical_type_oid: row
            .get_by_name::<i64, &str>("physical_type_oid")?
            .map(checked_oid),
        physical_typmod: row.get_by_name::<i32, &str>("physical_typmod")?,
    })
}

fn load_capture_field_registrations(
    client: &SpiClient<'_>,
    generation: i64,
    relation_id: &str,
) -> Result<Vec<CaptureFieldRegistration>, spi::Error> {
    let rows = client.select(
        "SELECT physical_column::text AS physical_column,
                portable_type, nullable, capture_key,
                physical_type_oid::bigint AS physical_type_oid,
                physical_typmod
         FROM synchro.sync_capture_dependency_fields
         WHERE registry_generation = $1 AND relation_id = $2::uuid
         ORDER BY physical_column",
        None,
        &[generation.into(), relation_id.into()],
    )?;
    let mut fields = Vec::new();
    for row in rows {
        fields.push(capture_field_registration_from_row(&row)?);
    }
    Ok(fields)
}

fn load_capture_field_registrations_for_generation(
    client: &SpiClient<'_>,
    generation: i64,
) -> Result<std::collections::HashMap<String, Vec<CaptureFieldRegistration>>, spi::Error> {
    let rows = client.select(
        "SELECT relation_id::text AS relation_id,
                physical_column::text AS physical_column,
                portable_type, nullable, capture_key,
                physical_type_oid::bigint AS physical_type_oid,
                physical_typmod
         FROM synchro.sync_capture_dependency_fields
         WHERE registry_generation = $1
         ORDER BY relation_id, physical_column",
        None,
        &[generation.into()],
    )?;
    let mut fields = std::collections::HashMap::new();
    for row in rows {
        let relation_id = row
            .get_by_name::<String, &str>("relation_id")?
            .unwrap_or_else(|| pgrx::error!("capture dependency field has no relation ID"));
        fields
            .entry(relation_id)
            .or_insert_with(Vec::new)
            .push(capture_field_registration_from_row(&row)?);
    }
    Ok(fields)
}

fn capture_field_registration_from_row(
    row: &SpiHeapTupleData<'_>,
) -> Result<CaptureFieldRegistration, spi::Error> {
    Ok(CaptureFieldRegistration {
        physical_column: row
            .get_by_name::<String, &str>("physical_column")?
            .unwrap_or_else(|| pgrx::error!("capture dependency field has no column")),
        portable_type: row
            .get_by_name::<String, &str>("portable_type")?
            .unwrap_or_else(|| pgrx::error!("capture dependency field has no type")),
        nullable: row
            .get_by_name::<bool, &str>("nullable")?
            .unwrap_or_else(|| pgrx::error!("capture dependency field has no nullability")),
        capture_key: row
            .get_by_name::<bool, &str>("capture_key")?
            .unwrap_or_else(|| pgrx::error!("capture dependency field has no key state")),
        physical_type_oid: row
            .get_by_name::<i64, &str>("physical_type_oid")?
            .map(checked_oid),
        physical_typmod: row.get_by_name::<i32, &str>("physical_typmod")?,
    })
}

fn parse_decimal_metadata(sql_type: &str) -> Option<(Option<i32>, Option<i32>)> {
    let arguments = sql_type
        .trim()
        .strip_prefix("numeric(")
        .or_else(|| sql_type.trim().strip_prefix("decimal("))?
        .strip_suffix(')')?;
    let (precision, scale) = arguments.split_once(',')?;
    let precision = precision.trim().parse::<i32>().ok()?;
    let scale = scale.trim().parse::<i32>().ok()?;
    if precision <= 0 || scale < 0 || scale > precision {
        return None;
    }
    Some((Some(precision), Some(scale)))
}

pub(crate) fn configured_publication_name() -> String {
    crate::PUBLICATION_NAME_GUC
        .get()
        .and_then(|value| value.to_str().ok().map(String::from))
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| DEFAULT_PUBLICATION_NAME.to_string())
}

fn ensure_publication_membership(
    client: &mut SpiClient<'_>,
    relation: &PhysicalRelation,
    filter: Option<&CaptureFilter>,
) -> Result<(), spi::Error> {
    let clause = filter
        .map(|f| format!(" WHERE ({})", f.sql("")))
        .unwrap_or_default();
    let publication = configured_publication_name();
    let publication_rows = client.select(
        "SELECT puballtables FROM pg_catalog.pg_publication WHERE pubname = $1",
        None,
        &[publication.as_str().into()],
    )?;
    if let Some(row) = publication_rows.into_iter().next() {
        let all_tables = row
            .get_by_name::<bool, &str>("puballtables")?
            .unwrap_or(false);
        if all_tables {
            pgrx::error!("configured publication must not use FOR ALL TABLES");
        }
    } else {
        let create_sql = format!(
            "CREATE PUBLICATION {} FOR TABLE {}{clause} WITH (publish_via_partition_root = true)",
            crate::pull::pg_quote_ident(&publication),
            qualified_relation_name(&relation.schema, &relation.relation),
        );
        client.update(&create_sql, None, &[])?;
        return Ok(());
    }

    match publication_membership(client, &publication, relation.oid)? {
        PublicationMembership::Absent => {
            let add_sql = format!(
                "ALTER PUBLICATION {} ADD TABLE {}{clause}",
                crate::pull::pg_quote_ident(&publication),
                qualified_relation_name(&relation.schema, &relation.relation),
            );
            client.update(&add_sql, None, &[])?;
            Ok(())
        }
        PublicationMembership::Exact => Ok(()),
        PublicationMembership::Filtered if filter.is_some() => Ok(()),
        PublicationMembership::Filtered => {
            pgrx::error!("configured publication member must not use a column list or a row filter")
        }
    }
}

/// Rejects a generation when pgoutput would publish a registered relation under another identity.
///
/// A partitioned table needs `publish_via_partition_root`, because pgoutput otherwise publishes
/// each change under its leaf partition. A registered partition is hidden when the publication
/// publishes it through an ancestor. Registration never changes the
/// option of an existing publication, because other subscribers can share that publication.
fn validate_published_relation_identities(
    client: &SpiClient<'_>,
    registry_generation: i64,
) -> Result<(), spi::Error> {
    let publication = configured_publication_name();
    let rows = client.select(
        "SELECT registry.physical_schema::text AS physical_schema,
                registry.physical_relation::text AS physical_relation,
                relation.relkind = 'p' AS partitioned,
                publication.pubviaroot AS via_root
         FROM synchro.sync_registry registry
         JOIN pg_catalog.pg_class relation
           ON relation.oid = registry.physical_relation_oid
         JOIN pg_catalog.pg_publication publication
           ON publication.pubname = $2
         WHERE registry.registry_generation = $1
           AND NOT EXISTS (
               SELECT 1
               FROM pg_catalog.pg_get_publication_tables(publication.pubname::text) published
               WHERE published.relid = registry.physical_relation_oid
           )
         ORDER BY registry.physical_schema, registry.physical_relation
         LIMIT 1",
        None,
        &[registry_generation.into(), publication.as_str().into()],
    )?;
    let Some(row) = rows.into_iter().next() else {
        return Ok(());
    };
    let relation = qualified_relation_name(
        &row.get_by_name::<String, &str>("physical_schema")?
            .unwrap_or_default(),
        &row.get_by_name::<String, &str>("physical_relation")?
            .unwrap_or_default(),
    );
    let partitioned = row
        .get_by_name::<bool, &str>("partitioned")?
        .unwrap_or(false);
    let via_root = row.get_by_name::<bool, &str>("via_root")?.unwrap_or(false);
    if partitioned && !via_root {
        pgrx::error!(
            "registered partitioned table {} requires publication {:?} to set publish_via_partition_root = true",
            relation,
            publication
        );
    }
    pgrx::error!(
        "registered relation {} is not published under its own identity in publication {:?}",
        relation,
        publication
    );
}

/// Rejects a registered column that pgoutput does not send for the configured publication.
fn validate_registered_columns_are_published(
    client: &SpiClient<'_>,
    registration: &TableRegistration,
) -> Result<(), spi::Error> {
    let publication = configured_publication_name();
    let columns = registration
        .fields
        .iter()
        .map(|field| field.physical_column.clone())
        .chain(
            registration
                .capture_fields
                .iter()
                .map(|field| field.physical_column.clone()),
        )
        .collect::<Vec<_>>();
    let generated_cols_sql = format!(
        "SELECT attribute.attname::text AS column_name,
                attribute.attgenerated::text AS generated,
                {}::text AS published_generated
         FROM pg_catalog.pg_attribute attribute
         LEFT JOIN pg_catalog.pg_publication publication
           ON publication.pubname = $3
         WHERE attribute.attrelid = $1::oid
           AND attribute.attnum > 0
           AND NOT attribute.attisdropped
           AND attribute.attgenerated <> ''
           AND attribute.attname::text = ANY($2::text[])
         ORDER BY attribute.attnum",
        crate::PUBLICATION_PUBGENCOLS_EXPR
    );
    let rows = client.select(
        &generated_cols_sql,
        None,
        &[
            i64::from(registration.physical_relation_oid).into(),
            columns.into(),
            publication.as_str().into(),
        ],
    )?;
    for row in rows {
        let column = row
            .get_by_name::<String, &str>("column_name")?
            .unwrap_or_default();
        let generated = row
            .get_by_name::<String, &str>("generated")?
            .unwrap_or_default();
        if generated == "v" {
            pgrx::error!(
                "registered column {:?} is a virtual generated column",
                column
            );
        }
        let published_generated = row.get_by_name::<String, &str>("published_generated")?;
        if published_generated.as_deref() != Some("s") {
            pgrx::error!(
                "registered column {:?} is a stored generated column that publication {:?} does not publish",
                column,
                publication
            );
        }
    }
    Ok(())
}

fn remove_capture_configuration(
    client: &mut SpiClient<'_>,
    registration: &ExistingRegistration,
) -> Result<(), spi::Error> {
    let publication = configured_publication_name();
    if !publication_exists(client, &publication)?
        || publication_is_for_all_tables(client, &publication)?
        || publication_membership(client, &publication, registration.physical_relation_oid)?
            != PublicationMembership::Exact
    {
        pgrx::error!("registered relation is not an exact publication member");
    }
    if !capture_trigger_names_match(
        client,
        registration.physical_relation_oid,
        &registration.relation_id,
        &registration.table_id,
        &registration.pk_column,
    )? {
        pgrx::error!("registered relation has incompatible capture triggers");
    }

    let relation_name = qualified_relation_name(
        &registration.physical_schema,
        &registration.physical_relation,
    );
    let drop_publication_sql = format!(
        "ALTER PUBLICATION {} DROP TABLE {}",
        crate::pull::pg_quote_ident(&publication),
        relation_name,
    );
    client.update(&drop_publication_sql, None, &[])?;
    for trigger in [
        PRIMARY_KEY_GUARD_TRIGGER,
        CAPTURE_FENCE_TRIGGER,
        CAPTURE_TRUNCATE_TRIGGER,
    ] {
        let drop_trigger_sql = format!(
            "DROP TRIGGER {} ON {}",
            crate::pull::pg_quote_ident(trigger),
            relation_name,
        );
        client.update(&drop_trigger_sql, None, &[])?;
    }
    Ok(())
}

pub(crate) fn remove_retired_capture_configuration(
    client: &mut SpiClient<'_>,
    source_generation: i64,
    target_generation: i64,
) -> Result<(), spi::Error> {
    let transition_valid = client
        .select(
            "SELECT EXISTS (
                 SELECT 1
                 FROM synchro.sync_registry_generations source
                 JOIN synchro.sync_registry_generations target
                   ON target.stream_generation = source.stream_generation
                 WHERE source.generation = $1
                   AND source.state = 'active'
                   AND source.validated
                   AND target.generation = $2
                   AND target.state = 'pending'
                   AND target.validated
             ) AS valid",
            None,
            &[source_generation.into(), target_generation.into()],
        )?
        .first()
        .get_by_name::<bool, &str>("valid")?
        .unwrap_or(false);
    if !transition_valid {
        pgrx::error!("capture configuration transition is invalid");
    }
    let rows = client.select(
        "SELECT source.relation_id::text AS relation_id,
                source.table_id::text AS table_id,
                source.physical_schema::text AS physical_schema,
                source.physical_relation::text AS physical_relation,
                source.physical_relation_oid::bigint AS physical_relation_oid,
                source.pk_column, source.capture_filter IS NOT NULL AS filtered, source.table_name,
                relation.relowner::bigint AS relation_owner
         FROM synchro.sync_registry source
         LEFT JOIN pg_catalog.pg_class relation
           ON relation.oid = source.physical_relation_oid
         WHERE source.registry_generation = $1
           AND source.registration_kind = 'synced'
           AND NOT EXISTS (
               SELECT 1
               FROM synchro.sync_registry target
               WHERE target.registry_generation = $2
                 AND target.relation_id = source.relation_id
           )
         ORDER BY source.relation_id",
        None,
        &[source_generation.into(), target_generation.into()],
    )?;
    for row in rows {
        let relation_id = row
            .get_by_name::<String, &str>("relation_id")?
            .unwrap_or_else(|| pgrx::error!("retired registration has no relation identity"));
        let registration = ExistingRegistration {
            relation_id: relation_id.clone(),
            table_id: row
                .get_by_name::<String, &str>("table_id")?
                .unwrap_or_else(|| pgrx::error!("retired registration has no table identity")),
            physical_schema: row
                .get_by_name::<String, &str>("physical_schema")?
                .unwrap_or_else(|| pgrx::error!("retired registration has no physical schema")),
            physical_relation: row
                .get_by_name::<String, &str>("physical_relation")?
                .unwrap_or_else(|| pgrx::error!("retired registration has no physical relation")),
            physical_relation_oid: row
                .get_by_name::<i64, &str>("physical_relation_oid")?
                .map(checked_oid)
                .unwrap_or_else(|| pgrx::error!("retired registration has no relation OID")),
            pk_column: row
                .get_by_name::<String, &str>("pk_column")?
                .unwrap_or_else(|| pgrx::error!("retired registration has no primary key")),
        };
        let owner = row
            .get_by_name::<i64, &str>("relation_owner")?
            .map(checked_oid)
            .map(pg_sys::Oid::from)
            .unwrap_or_else(|| pgrx::error!("retired registration relation no longer exists"));
        if row.get_by_name::<bool, _>("filtered")? == Some(true) {
            let table_name = row
                .get_by_name::<String, _>("table_name")?
                .unwrap_or_default();
            let table =
                active_registration_for_logical_name(client, source_generation, &table_name)?
                    .unwrap_or_else(|| pgrx::error!("retired filtered registration is missing"));
            let filter = table
                .capture_filter
                .as_ref()
                .unwrap_or_else(|| pgrx::error!("missing retired filter"));
            validate_filtered_controls(client, &table, filter)?;
            with_registration_actor_ddl(
                owner,
                std::panic::AssertUnwindSafe(|| {
                    let name =
                        qualified_relation_name(&table.physical_schema, &table.physical_relation);
                    client.update(
                        &format!(
                            "ALTER PUBLICATION {} DROP TABLE {name}",
                            crate::pull::pg_quote_ident(&configured_publication_name())
                        ),
                        None,
                        &[],
                    )?;
                    for spec in filtered_triggers(&table, filter) {
                        client.update(
                            &format!("DROP TRIGGER {} ON {name}", spec.name),
                            None,
                            &[],
                        )?;
                    }
                    Ok::<_, spi::Error>(())
                }),
            )?;
            continue;
        }
        with_registration_actor_ddl(
            owner,
            std::panic::AssertUnwindSafe(|| remove_capture_configuration(client, &registration)),
        )?;
    }
    Ok(())
}

fn capture_trigger_names_match(
    client: &SpiClient<'_>,
    relation_oid: u32,
    relation_id: &str,
    table_id: &str,
    primary_key_column: &str,
) -> Result<bool, spi::Error> {
    let primary_key_argument = format!("'{}'", primary_key_column);
    let relation_argument = format!("'{}'", relation_id);
    let capture_key_argument = format!(
        "'{}'",
        serde_json::to_string(&vec![primary_key_column])
            .unwrap_or_else(|_| pgrx::error!("encoding capture key metadata failed"))
    );
    let valid: bool = client
        .select(
            "SELECT count(*) = 3
                    AND count(*) FILTER (
                        WHERE tg.tgname = $2
                          AND pn.nspname = 'synchro'
                          AND p.proname = $2
                          AND tg.tgenabled = 'O'
                          AND tg.tgtype = 19
                          AND tg.tgnargs = 1
                          AND pg_catalog.pg_get_triggerdef(tg.oid, true) LIKE '%' || $4 || '%'
                    ) = 1
                    AND count(*) FILTER (
                        WHERE tg.tgname = $3
                          AND pn.nspname = 'synchro'
                          AND p.proname = $3
                          AND tg.tgenabled = 'O'
                          AND tg.tgtype = 29
                          AND tg.tgnargs = 5
                          AND pg_catalog.pg_get_triggerdef(tg.oid, true) LIKE '%' || $5 || '%'
                          AND pg_catalog.pg_get_triggerdef(tg.oid, true) LIKE '%''synced''%'
                          AND pg_catalog.pg_get_triggerdef(tg.oid, true) LIKE '%' || $8 || '%'
                          AND pg_catalog.pg_get_triggerdef(tg.oid, true) LIKE '%' || $9 || '%'
                    ) = 1
                    AND count(*) FILTER (
                        WHERE tg.tgname = $7
                          AND pn.nspname = 'synchro'
                          AND p.proname = $7
                          AND tg.tgenabled = 'O'
                          AND tg.tgtype = 34
                          AND tg.tgnargs = 1
                          AND pg_catalog.pg_get_triggerdef(tg.oid, true) LIKE '%' || $5 || '%'
                    ) = 1 AS valid
             FROM pg_catalog.pg_trigger tg
             JOIN pg_catalog.pg_proc p ON p.oid = tg.tgfoid
             JOIN pg_catalog.pg_namespace pn ON pn.oid = p.pronamespace
             WHERE tg.tgrelid = $1::oid
               AND NOT tg.tgisinternal
               AND tg.tgname = ANY($6)",
            None,
            &[
                i64::from(relation_oid).into(),
                PRIMARY_KEY_GUARD_TRIGGER.into(),
                CAPTURE_FENCE_TRIGGER.into(),
                primary_key_argument.as_str().into(),
                relation_argument.as_str().into(),
                vec![
                    PRIMARY_KEY_GUARD_TRIGGER.to_string(),
                    CAPTURE_FENCE_TRIGGER.to_string(),
                    CAPTURE_TRUNCATE_TRIGGER.to_string(),
                ]
                .into(),
                CAPTURE_TRUNCATE_TRIGGER.into(),
                format!("'{}'", table_id).into(),
                capture_key_argument.as_str().into(),
            ],
        )?
        .first()
        .get_by_name("valid")?
        .unwrap_or(false);
    Ok(valid)
}

pub(crate) fn publication_exists(
    client: &SpiClient<'_>,
    publication: &str,
) -> Result<bool, spi::Error> {
    Ok(client
        .select(
            "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_publication WHERE pubname = $1) AS exists",
            None,
            &[publication.into()],
        )?
        .first()
        .get_by_name("exists")?
        .unwrap_or(false))
}

pub(crate) fn publication_is_for_all_tables(
    client: &SpiClient<'_>,
    publication: &str,
) -> Result<bool, spi::Error> {
    Ok(client
        .select(
            "SELECT puballtables FROM pg_catalog.pg_publication WHERE pubname = $1",
            None,
            &[publication.into()],
        )?
        .first()
        .get_by_name("puballtables")?
        .unwrap_or(false))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PublicationMembership {
    Absent,
    Exact,
    Filtered,
}

fn publication_membership(
    client: &SpiClient<'_>,
    publication: &str,
    relation_oid: u32,
) -> Result<PublicationMembership, spi::Error> {
    let rows = client.select(
        "SELECT pr.prattrs IS NULL AND pr.prqual IS NULL AS exact
         FROM pg_catalog.pg_publication p
         JOIN pg_catalog.pg_publication_rel pr ON pr.prpubid = p.oid
         WHERE p.pubname = $1 AND pr.prrelid = $2::oid",
        None,
        &[publication.into(), i64::from(relation_oid).into()],
    )?;
    let Some(row) = rows.into_iter().next() else {
        return Ok(PublicationMembership::Absent);
    };
    Ok(match row.get_by_name::<bool, &str>("exact")? {
        Some(true) => PublicationMembership::Exact,
        Some(false) | None => PublicationMembership::Filtered,
    })
}

pub(crate) fn qualified_relation_name(schema: &str, relation: &str) -> String {
    format!(
        "{}.{}",
        crate::pull::pg_quote_ident(schema),
        crate::pull::pg_quote_ident(relation),
    )
}

fn install_capture_triggers(
    client: &mut SpiClient<'_>,
    registration: &TableRegistration,
) -> Result<(), spi::Error> {
    if let Some(filter) = &registration.capture_filter {
        return install_filtered_triggers(client, registration, filter);
    }
    if capture_triggers_match(client, registration)? {
        return Ok(());
    }

    if capture_trigger_names_exist(client, registration.physical_relation_oid)? {
        pgrx::error!("registered relation has incompatible capture triggers");
    }

    let guard_sql = client
        .select(
            "SELECT pg_catalog.format(
                 'CREATE TRIGGER %I BEFORE UPDATE ON %I.%I FOR EACH ROW EXECUTE FUNCTION synchro.%I(%L)',
                 $1, $2, $3, $4, $5
             ) AS sql",
            None,
            &[
                PRIMARY_KEY_GUARD_TRIGGER.into(),
                registration.physical_schema.as_str().into(),
                registration.physical_relation.as_str().into(),
                PRIMARY_KEY_GUARD_TRIGGER.into(),
                registration.pk_column.as_str().into(),
            ],
        )?
        .first()
        .get_by_name::<String, &str>("sql")?
        .unwrap_or_else(|| pgrx::error!("building primary-key guard trigger DDL failed"));
    client.update(&guard_sql, None, &[])?;

    let fence_sql = client
        .select(
            "SELECT pg_catalog.format(
                 'CREATE TRIGGER %I AFTER INSERT OR UPDATE OR DELETE ON %I.%I FOR EACH ROW EXECUTE FUNCTION synchro.%I(%L, %L, %L, %L, %L)',
                  $1, $2, $3, $4, $5, $6, $7, $8, $9
             ) AS sql",
            None,
            &[
                CAPTURE_FENCE_TRIGGER.into(),
                registration.physical_schema.as_str().into(),
                registration.physical_relation.as_str().into(),
                CAPTURE_FENCE_TRIGGER.into(),
                registration.relation_id.as_str().into(),
                registration.registration_kind.as_str().into(),
                if registration.is_synced() {
                    registration.table_id.as_str().into()
                } else {
                    "".into()
                },
                serde_json::to_string(&registration.capture_key_columns)
                    .unwrap_or_else(|_| pgrx::error!("encoding capture key metadata failed"))
                    .into(),
                if registration.is_synced() && registration.has_deleted_at {
                    registration.deleted_at_col.as_str().into()
                } else {
                    "".into()
                },
            ],
        )?
        .first()
        .get_by_name::<String, &str>("sql")?
        .unwrap_or_else(|| pgrx::error!("building capture fence trigger DDL failed"));
    client.update(&fence_sql, None, &[])?;

    let truncate_sql = client
        .select(
            "SELECT pg_catalog.format(
                 'CREATE TRIGGER %I BEFORE TRUNCATE ON %I.%I FOR EACH STATEMENT EXECUTE FUNCTION synchro.%I(%L)',
                  $1, $2, $3, $4, $5
             ) AS sql",
            None,
            &[
                CAPTURE_TRUNCATE_TRIGGER.into(),
                registration.physical_schema.as_str().into(),
                registration.physical_relation.as_str().into(),
                CAPTURE_TRUNCATE_TRIGGER.into(),
                registration.relation_id.as_str().into(),
            ],
        )?
        .first()
        .get_by_name::<String, &str>("sql")?
        .unwrap_or_else(|| pgrx::error!("building truncate guard trigger DDL failed"));
    client.update(&truncate_sql, None, &[])?;

    let relation_name = qualified_relation_name(
        &registration.physical_schema,
        &registration.physical_relation,
    );
    for trigger in [
        PRIMARY_KEY_GUARD_TRIGGER,
        CAPTURE_FENCE_TRIGGER,
        CAPTURE_TRUNCATE_TRIGGER,
    ] {
        let enable_sql = format!(
            "ALTER TABLE {} ENABLE TRIGGER {}",
            relation_name,
            crate::pull::pg_quote_ident(trigger),
        );
        client.update(&enable_sql, None, &[])?;
    }
    Ok(())
}

fn capture_trigger_names_exist(
    client: &SpiClient<'_>,
    relation_oid: u32,
) -> Result<bool, spi::Error> {
    Ok(client
        .select(
            "SELECT EXISTS (
                 SELECT 1
                 FROM pg_catalog.pg_trigger tg
                 WHERE tg.tgrelid = $1::oid
                   AND NOT tg.tgisinternal
                   AND tg.tgname = ANY($2)
             ) AS exists",
            None,
            &[
                i64::from(relation_oid).into(),
                vec![
                    PRIMARY_KEY_GUARD_TRIGGER.to_string(),
                    CAPTURE_FENCE_TRIGGER.to_string(),
                    CAPTURE_TRUNCATE_TRIGGER.to_string(),
                ]
                .into(),
            ],
        )?
        .first()
        .get_by_name("exists")?
        .unwrap_or(false))
}

fn load_logical_id_kinds_for_registrations(
    client: &SpiClient<'_>,
    registrations: &[TableRegistration],
) -> Result<std::collections::HashMap<String, String>, spi::Error> {
    let logical_ids = registrations
        .iter()
        .flat_map(|registration| {
            std::iter::once(registration.relation_id.clone())
                .chain((!registration.table_id.is_empty()).then(|| registration.table_id.clone()))
                .chain(
                    (!registration.primary_key_field_id.is_empty())
                        .then(|| registration.primary_key_field_id.clone()),
                )
                .chain(
                    registration
                        .fields
                        .iter()
                        .map(|field| field.field_id.clone()),
                )
        })
        .collect::<std::collections::HashSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    if logical_ids.is_empty() {
        return Ok(std::collections::HashMap::new());
    }
    let rows = client.select(
        "SELECT logical_id::text AS logical_id, kind
         FROM synchro.sync_logical_ids
         WHERE logical_id = ANY($1::uuid[])",
        None,
        &[logical_ids.into()],
    )?;
    let mut kinds = std::collections::HashMap::new();
    for row in rows {
        let logical_id = row
            .get_by_name::<String, &str>("logical_id")?
            .unwrap_or_else(|| pgrx::error!("catalog logical ID is missing"));
        let kind = row
            .get_by_name::<String, &str>("kind")?
            .unwrap_or_else(|| pgrx::error!("catalog logical ID kind is missing"));
        kinds.insert(logical_id, kind);
    }
    Ok(kinds)
}

fn load_catalog_for_registrations(
    client: &SpiClient<'_>,
    generation: i64,
    registrations: &[TableRegistration],
) -> Result<GenerationCatalog, spi::Error> {
    let relation_oids = registrations
        .iter()
        .map(|registration| i64::from(registration.physical_relation_oid))
        .collect::<Vec<_>>();
    let relation_ids = registrations
        .iter()
        .map(|registration| registration.relation_id.clone())
        .collect::<Vec<_>>();
    let membership_function_oids = registrations
        .iter()
        .filter(|registration| registration.is_synced())
        .map(|registration| registration.membership_function.oid)
        .collect::<std::collections::HashSet<_>>();
    let rls_predicate = relation_rls_valid_predicate("relation_policy.oid");
    let relation_rows = client.select(
        &format!("SELECT relation_policy.oid::bigint AS physical_relation_oid,
                namespace.nspname::text AS physical_schema,
                relation_policy.relname::text AS physical_relation,
                relation_policy.relreplident::text AS replica_identity,
                relation_policy.relowner::bigint AS owner_oid,
                owner_role.oid::bigint AS synchro_owner_oid,
                ({rls_predicate}) AS rls_valid,
                (acl.can_select
                 AND acl.can_insert = (registry.push_policy = 'enabled')
                 AND acl.can_update = (registry.push_policy = 'enabled')
                 AND acl.can_delete = (registry.push_policy = 'enabled' AND NOT registry.has_deleted_at)
                ) AS privileges_valid
         FROM synchro.sync_registry registry
         JOIN pg_catalog.pg_class relation_policy
           ON relation_policy.oid = registry.physical_relation_oid
         JOIN pg_catalog.pg_namespace namespace ON namespace.oid = relation_policy.relnamespace
         JOIN pg_catalog.pg_roles owner_role ON owner_role.rolname = 'synchro_owner'
         CROSS JOIN LATERAL (
             SELECT bool_or(privilege_type = 'SELECT') AS can_select,
                    bool_or(privilege_type = 'INSERT') AS can_insert,
                    bool_or(privilege_type = 'UPDATE') AS can_update,
                    bool_or(privilege_type = 'DELETE') AS can_delete
             FROM pg_catalog.aclexplode(COALESCE(relation_policy.relacl,
                      pg_catalog.acldefault('r', relation_policy.relowner)))
             WHERE grantee = owner_role.oid
         ) acl
         WHERE registry.registry_generation = $1
           AND registry.physical_relation_oid = ANY($2::oid[])
           AND relation_policy.relkind IN ('r', 'p')
           AND namespace.nspname !~ '^pg_'
           AND namespace.nspname <> 'information_schema'"),
        None,
        &[generation.into(), relation_oids.clone().into()],
    )?;
    let mut relations = std::collections::HashMap::new();
    let mut synchro_owner_oid = None;
    for row in relation_rows {
        let relation_oid = row
            .get_by_name::<i64, &str>("physical_relation_oid")?
            .map(checked_oid)
            .unwrap_or_else(|| pgrx::error!("catalog relation has no OID"));
        let physical = PhysicalRelation {
            schema: row
                .get_by_name::<String, &str>("physical_schema")?
                .unwrap_or_else(|| pgrx::error!("catalog relation has no schema")),
            relation: row
                .get_by_name::<String, &str>("physical_relation")?
                .unwrap_or_else(|| pgrx::error!("catalog relation has no name")),
            oid: relation_oid,
            replica_identity: row
                .get_by_name::<String, &str>("replica_identity")?
                .unwrap_or_else(|| pgrx::error!("catalog relation has no replica identity")),
        };
        let owner_oid = row
            .get_by_name::<i64, &str>("owner_oid")?
            .map(checked_oid)
            .unwrap_or_else(|| pgrx::error!("catalog relation has no owner"));
        synchro_owner_oid = row
            .get_by_name::<i64, _>("synchro_owner_oid")?
            .map(checked_oid);
        relations.insert(
            relation_oid,
            CatalogRelation {
                physical,
                owner_oid,
                privileges_valid: row
                    .get_by_name::<bool, _>("privileges_valid")?
                    .unwrap_or(false),
                rls_valid: row.get_by_name::<bool, _>("rls_valid")?.unwrap_or(false),
            },
        );
    }

    let column_rows = client.select(
        "SELECT attribute.attrelid::bigint AS physical_relation_oid,
                attribute.attname::text AS physical_column,
                pg_catalog.format_type(attribute.atttypid, attribute.atttypmod) AS sql_type,
                attribute.atttypid::bigint AS type_oid,
                attribute.atttypmod::integer AS typmod,
                NOT attribute.attnotnull AS nullable,
                attribute.attidentity::text AS identity,
                attribute.attgenerated::text AS generated
         FROM synchro.sync_registry registry
         JOIN pg_catalog.pg_attribute attribute
           ON attribute.attrelid = registry.physical_relation_oid
          AND attribute.attnum > 0
          AND NOT attribute.attisdropped
          WHERE registry.registry_generation = $1
            AND registry.physical_relation_oid = ANY($2::oid[])
          ORDER BY attribute.attrelid, attribute.attnum",
        None,
        &[generation.into(), relation_oids.clone().into()],
    )?;
    let mut columns = std::collections::HashMap::<u32, Vec<CatalogColumn>>::new();
    for row in column_rows {
        let relation_oid = row
            .get_by_name::<i64, &str>("physical_relation_oid")?
            .map(checked_oid)
            .unwrap_or_else(|| pgrx::error!("catalog column has no relation OID"));
        columns
            .entry(relation_oid)
            .or_default()
            .push(catalog_column_from_row(&row)?);
    }

    let primary_key_rows = client.select(
        "SELECT relation.oid::bigint AS physical_relation_oid,
                attribute.attname::text AS attname,
                attribute.attnotnull AS attnotnull,
                attribute.atttypid::bigint AS type_oid,
                pg_catalog.format_type(attribute.atttypid, attribute.atttypmod) AS sql_type,
                index.indnkeyatts::integer AS key_count,
                (index.indpred IS NULL) AS is_not_partial,
                (index.indexprs IS NULL) AS has_no_expressions,
                index.indimmediate AS is_immediate,
                key.attnum::integer AS key_attnum,
                relation.relreplident::text AS replica_identity,
                attribute.attidentity::text AS identity,
                attribute.attgenerated::text AS generated
         FROM synchro.sync_registry registry
         JOIN pg_catalog.pg_class relation
           ON relation.oid = registry.physical_relation_oid
         JOIN pg_catalog.pg_index index
           ON index.indrelid = relation.oid AND index.indisprimary
         JOIN LATERAL unnest(index.indkey) WITH ORDINALITY AS key(attnum, ordinality)
           ON key.ordinality <= index.indnkeyatts
         LEFT JOIN pg_catalog.pg_attribute attribute
           ON attribute.attrelid = relation.oid
          AND attribute.attnum = key.attnum
          AND NOT attribute.attisdropped
          WHERE registry.registry_generation = $1
            AND registry.physical_relation_oid = ANY($2::oid[])
          ORDER BY relation.oid, key.ordinality",
        None,
        &[generation.into(), relation_oids.clone().into()],
    )?;
    let mut primary_keys = std::collections::HashMap::<u32, Vec<CatalogPrimaryKey>>::new();
    for row in primary_key_rows {
        let relation_oid = row
            .get_by_name::<i64, &str>("physical_relation_oid")?
            .map(checked_oid)
            .unwrap_or_else(|| pgrx::error!("catalog primary key has no relation OID"));
        primary_keys
            .entry(relation_oid)
            .or_default()
            .push(catalog_primary_key_from_row(&row)?);
    }

    let logical_id_kinds = load_logical_id_kinds_for_registrations(client, registrations)?;
    let trigger_rows = client.select(
        "SELECT trigger.tgrelid::bigint AS physical_relation_oid,
                trigger.tgname::text AS trigger_name,
                trigger.tgenabled::text AS trigger_enabled,
                trigger.tgtype::integer AS trigger_type,
                trigger.tgnargs::integer AS argument_count,
                procedure.proname::text AS function_name,
                pg_catalog.pg_get_triggerdef(trigger.oid, true) AS trigger_definition
         FROM synchro.sync_registry registry
         JOIN pg_catalog.pg_trigger trigger
           ON trigger.tgrelid = registry.physical_relation_oid
         JOIN pg_catalog.pg_proc procedure ON procedure.oid = trigger.tgfoid
         JOIN pg_catalog.pg_namespace namespace ON namespace.oid = procedure.pronamespace
          WHERE registry.registry_generation = $1
            AND registry.physical_relation_oid = ANY($3::oid[])
            AND NOT trigger.tgisinternal
           AND trigger.tgqual IS NULL AND trigger.tgattr = ''::int2vector
           AND namespace.nspname = 'synchro'
           AND trigger.tgname = ANY($2)
         ORDER BY trigger.tgrelid, trigger.tgname",
        None,
        &[
            generation.into(),
            vec![
                PRIMARY_KEY_GUARD_TRIGGER.to_string(),
                CAPTURE_FENCE_TRIGGER.to_string(),
                CAPTURE_TRUNCATE_TRIGGER.to_string(),
            ]
            .into(),
            relation_oids.clone().into(),
        ],
    )?;
    let mut triggers = std::collections::HashMap::<u32, Vec<CatalogTrigger>>::new();
    for row in trigger_rows {
        let relation_oid = row
            .get_by_name::<i64, &str>("physical_relation_oid")?
            .map(checked_oid)
            .unwrap_or_else(|| pgrx::error!("catalog trigger has no relation OID"));
        triggers
            .entry(relation_oid)
            .or_default()
            .push(CatalogTrigger {
                name: row
                    .get_by_name::<String, &str>("trigger_name")?
                    .unwrap_or_default(),
                enabled: row
                    .get_by_name::<String, &str>("trigger_enabled")?
                    .unwrap_or_default(),
                trigger_type: row
                    .get_by_name::<i32, &str>("trigger_type")?
                    .unwrap_or_default(),
                argument_count: row
                    .get_by_name::<i32, &str>("argument_count")?
                    .unwrap_or_default(),
                function_name: row
                    .get_by_name::<String, &str>("function_name")?
                    .unwrap_or_default(),
                definition: row
                    .get_by_name::<String, &str>("trigger_definition")?
                    .unwrap_or_default(),
            });
    }

    let publication_name = configured_publication_name();
    let publication_rows = client.select(
        "SELECT publication.pubowner::bigint AS owner_oid, publication.puballtables,
                member.prrelid::bigint AS physical_relation_oid
         FROM pg_catalog.pg_publication publication
         LEFT JOIN pg_catalog.pg_publication_rel member
           ON member.prpubid = publication.oid
          AND member.prrelid = ANY($2::oid[])
          AND member.prattrs IS NULL AND member.prqual IS NULL
         WHERE publication.pubname = $1",
        None,
        &[publication_name.as_str().into(), relation_oids.into()],
    )?;
    let mut publication = None;
    let mut publication_relations = std::collections::HashSet::new();
    for row in publication_rows {
        if publication.is_none() {
            publication = Some(CatalogPublication {
                owner_oid: row
                    .get_by_name::<i64, &str>("owner_oid")?
                    .map(checked_oid)
                    .unwrap_or_else(|| pgrx::error!("catalog publication has no owner")),
                all_tables: row
                    .get_by_name::<bool, &str>("puballtables")?
                    .unwrap_or(false),
            });
        }
        if let Some(oid) = row.get_by_name::<i64, _>("physical_relation_oid")? {
            publication_relations.insert(checked_oid(oid));
        }
    }
    let functions = load_catalog_functions(client, &membership_function_oids)?;
    let staged_rows = client.select(
        "SELECT registry.relation_id::text AS relation_id,
                registry.registry_generation,
                registry.sync_columns, registry.exclude_columns
         FROM synchro.sync_registry registry
         JOIN synchro.sync_registry_generations generation
           ON generation.generation = registry.registry_generation
         WHERE generation.state = 'pending'
           AND generation.validated
           AND registry.registry_generation > $1
           AND registry.relation_id = ANY($2::uuid[])
          ORDER BY registry.relation_id, registry.registry_generation DESC",
        None,
        &[generation.into(), relation_ids.into()],
    )?;
    let mut staged_reconfigurations = std::collections::HashMap::new();
    for row in staged_rows {
        let relation_id = row
            .get_by_name::<String, &str>("relation_id")?
            .unwrap_or_else(|| pgrx::error!("staged registry relation has no identity"));
        staged_reconfigurations
            .entry(relation_id)
            .or_insert(StagedReconfiguration {
                generation: row
                    .get_by_name::<i64, &str>("registry_generation")?
                    .unwrap_or_else(|| pgrx::error!("staged registry generation is missing")),
                sync_columns: row
                    .get_by_name::<Vec<String>, &str>("sync_columns")?
                    .unwrap_or_default(),
                exclude_columns: row
                    .get_by_name::<Vec<String>, &str>("exclude_columns")?
                    .unwrap_or_default(),
            });
    }

    for registration in registrations {
        if let Some(filter) = &registration.capture_filter {
            validate_filtered_controls(client, registration, filter)?;
            publication_relations.insert(registration.physical_relation_oid);
        }
    }
    Ok(GenerationCatalog {
        relations,
        columns,
        primary_keys,
        logical_id_kinds,
        triggers,
        publication,
        publication_relations,
        functions,
        synchro_owner_oid,
        staged_reconfigurations,
        membership_limits: configured_membership_limits(client)?,
    })
}

fn validate_generation_entries(
    client: &mut SpiClient<'_>,
    generation: i64,
) -> Result<(), spi::Error> {
    carry_pending_membership_stage(client, generation)?;
    validate_generation_identity(client, generation, false)?;
    let rows = client.select(
        "SELECT registry_generation,
                 relation_id::text AS relation_id,
                 registration_kind,
                 table_id::text AS table_id,
                primary_key_field_id::text AS primary_key_field_id,
                table_name,
                physical_schema::text AS physical_schema,
                physical_relation::text AS physical_relation,
                physical_relation_oid::bigint AS physical_relation_oid,
                replica_identity::text AS replica_identity, capture_filter,
                composition,
                 membership_function_oid::bigint AS membership_function_oid,
                 membership_function_schema::text AS membership_function_schema,
                 membership_function_name::text AS membership_function_name,
                 membership_function_fingerprint,
                 max_scope_fanout,
                 pk_column,
                 pk_type,
                 pk_portable_type,
                 capture_key_columns,
                updated_at_col,
                deleted_at_col,
                push_policy,
                sync_columns,
                exclude_columns,
                has_updated_at,
                has_deleted_at
         FROM synchro.sync_registry
         WHERE registry_generation = $1
         ORDER BY table_name",
        None,
        &[generation.into()],
    )?;
    let mut fields = load_field_registrations_for_generation(client, generation)?;
    let mut capture_fields = load_capture_field_registrations_for_generation(client, generation)?;
    let mut registrations = Vec::new();
    for row in rows {
        let mut registration = registration_from_row(client, &row)?;
        registration.fields = fields.remove(&registration.relation_id).unwrap_or_default();
        registration.capture_fields = capture_fields
            .remove(&registration.relation_id)
            .unwrap_or_default();
        if registration.registry_generation != generation {
            pgrx::error!("registry generation contains an invalid entry");
        }
        registrations.push(registration);
    }
    let catalog = load_catalog_for_registrations(client, generation, &registrations)?;
    for registration in &registrations {
        validate_registration_metadata_from_catalog(registration, &catalog)?;
    }
    load_membership_dependencies_from_catalog(client, generation, &registrations, &catalog)?;
    Ok(())
}

// A stage moves forward only from a parent generation that this transaction
// created. A committed parent already has an activation message in WAL, so the
// worker must find that parent's stage unchanged when it activates it.
fn carry_pending_membership_stage(
    client: &mut SpiClient<'_>,
    generation: i64,
) -> Result<(), spi::Error> {
    client.update(
        "WITH lineage AS (
             SELECT generation.parent_generation,
                    parent.xmin = pg_catalog.xid(pg_catalog.pg_current_xact_id())
                        AS parent_in_transaction
             FROM synchro.sync_registry_generations generation
             JOIN synchro.sync_registry_generations parent
               ON parent.generation = generation.parent_generation
             WHERE generation.generation = $1 AND generation.state = 'pending'
         ), candidate_stages AS (
             SELECT stage.target_relation_ids, stage.affected_scopes
             FROM lineage
             JOIN synchro.sync_registry_membership_stages stage
               ON stage.state = 'pending'
              AND (
                  stage.registry_generation = $1
                  OR (lineage.parent_in_transaction
                      AND stage.registry_generation = lineage.parent_generation)
              )
         ), candidate_targets AS (
             SELECT DISTINCT target_relation_id
             FROM candidate_stages stage
             CROSS JOIN LATERAL unnest(stage.target_relation_ids) target(target_relation_id)
             JOIN synchro.sync_registry registry
               ON registry.registry_generation = $1
               AND registry.relation_id = target.target_relation_id
               AND registry.registration_kind = 'synced'
         ), candidate_affected_scopes AS (
             SELECT CASE WHEN count(*) = 0 THEN NULL::text[]
                         ELSE array_agg(scope_id ORDER BY scope_id) END AS affected_scopes
             FROM (
                 SELECT DISTINCT scope_id
                 FROM candidate_stages stage
                 CROSS JOIN LATERAL unnest(
                     COALESCE(stage.affected_scopes, '{}'::text[])
                 ) affected(scope_id)
             ) scopes
         )
         INSERT INTO synchro.sync_registry_membership_stages (
             registry_generation, source_registry_generation,
             target_relation_ids, affected_scopes, state
         )
         SELECT $1, lineage.parent_generation,
                 array_agg(candidate_targets.target_relation_id ORDER BY candidate_targets.target_relation_id),
                 candidate_affected_scopes.affected_scopes, 'pending'
         FROM lineage
         JOIN candidate_targets ON true
         CROSS JOIN candidate_affected_scopes
         GROUP BY lineage.parent_generation, candidate_affected_scopes.affected_scopes
         ON CONFLICT (registry_generation) DO UPDATE
         SET source_registry_generation = EXCLUDED.source_registry_generation,
             target_relation_ids = EXCLUDED.target_relation_ids,
             affected_scopes = EXCLUDED.affected_scopes
         WHERE synchro.sync_registry_membership_stages.state = 'pending'",
        None,
        &[generation.into()],
    )?;
    client.update(
        "DELETE FROM synchro.sync_registry_membership_stages stage
         USING synchro.sync_registry_generations generation
         JOIN synchro.sync_registry_generations parent
           ON parent.generation = generation.parent_generation
         WHERE generation.generation = $1
           AND stage.registry_generation = generation.parent_generation
           AND stage.state = 'pending'
           AND parent.xmin = pg_catalog.xid(pg_catalog.pg_current_xact_id())",
        None,
        &[generation.into()],
    )?;
    Ok(())
}

/// Load the one active, complete registry generation.
#[cfg(any(test, feature = "pg_test"))]
pub fn load_registry() -> Result<Vec<TableRegistration>, spi::Error> {
    Spi::connect(load_registry_from_client)
}

/// Load and revalidate the active registry generation in an existing SPI context.
///
/// This function fails closed if a catalog object changed after registration or
/// if persisted generation metadata is incomplete.
pub(crate) fn load_registry_from_client(
    client: &SpiClient<'_>,
) -> Result<Vec<TableRegistration>, spi::Error> {
    let active_generation = active_generation_for_load(client)?;
    Ok(
        load_registry_generation_from_client(client, active_generation)?
            .into_iter()
            .filter(TableRegistration::is_synced)
            .collect(),
    )
}

/// Load and revalidate one complete registry generation selected by the worker.
pub(crate) fn load_registry_generation_from_client(
    client: &SpiClient<'_>,
    generation: i64,
) -> Result<Vec<TableRegistration>, spi::Error> {
    Ok(load_registry_generation_entries(client, generation, true, true)?.registrations)
}

/// Load prior metadata for the transaction that activates a validated generation.
/// The final generation validates current capture controls before prior controls are ignored.
pub(crate) fn load_registry_generation_for_activation(
    client: &SpiClient<'_>,
    active_generation: i64,
    final_generation: i64,
) -> Result<Vec<TableRegistration>, spi::Error> {
    load_registry_generation_entries(client, final_generation, true, true)?;
    Ok(load_registry_generation_entries(client, active_generation, true, false)?.registrations)
}

/// Load the active decoder registry after a committed registration transaction.
/// A validated pending generation proves the current physical shape before the
/// worker reads the commit-ordered activation message.
pub(crate) fn load_registry_generation_for_worker(
    client: &SpiClient<'_>,
    active_generation: i64,
) -> Result<Vec<TableRegistration>, spi::Error> {
    let pending_rows = client.select(
        "SELECT pending.generation
             FROM synchro.sync_registry_generations active
             JOIN synchro.sync_registry_generations pending
               ON pending.stream_generation = active.stream_generation
              AND pending.generation > active.generation
              AND pending.state = 'pending'
              AND pending.validated
             WHERE active.generation = $1
               AND active.state = 'active'
               AND active.validated
             ORDER BY pending.generation DESC
             LIMIT 1",
        None,
        &[active_generation.into()],
    )?;
    let pending = match pending_rows.into_iter().next() {
        Some(row) => row.get_by_name::<i64, &str>("generation")?,
        None => None,
    };
    match pending {
        Some(final_generation) => {
            load_registry_generation_for_activation(client, active_generation, final_generation)
        }
        None => load_registry_generation_from_client(client, active_generation),
    }
}

/// Load one stored generation. `require_validated` rejects a generation that
/// its validation writer has not recorded. `validate_capture_controls` checks
/// the live catalog against the stored definition.
pub(crate) fn load_registry_generation_entries(
    client: &SpiClient<'_>,
    generation: i64,
    require_validated: bool,
    validate_capture_controls: bool,
) -> Result<LoadedRegistryGeneration, spi::Error> {
    validate_generation_identity(client, generation, require_validated)?;
    let rows = client.select(
        "SELECT registry_generation,
                 relation_id::text AS relation_id,
                 registration_kind,
                 table_id::text AS table_id,
                primary_key_field_id::text AS primary_key_field_id,
                table_name,
                physical_schema::text AS physical_schema,
                physical_relation::text AS physical_relation,
                physical_relation_oid::bigint AS physical_relation_oid,
                replica_identity::text AS replica_identity, capture_filter,
                composition,
                 membership_function_oid::bigint AS membership_function_oid,
                 membership_function_schema::text AS membership_function_schema,
                 membership_function_name::text AS membership_function_name,
                 membership_function_fingerprint,
                 max_scope_fanout,
                 pk_column,
                 pk_type,
                 pk_portable_type,
                 capture_key_columns,
                updated_at_col,
                deleted_at_col,
                push_policy,
                sync_columns,
                exclude_columns,
                has_updated_at,
                has_deleted_at
         FROM synchro.sync_registry
         WHERE registry_generation = $1
         ORDER BY table_name",
        None,
        &[generation.into()],
    )?;
    let mut fields = load_field_registrations_for_generation(client, generation)?;
    let mut capture_fields = load_capture_field_registrations_for_generation(client, generation)?;
    let mut registrations = Vec::new();
    for row in rows {
        let mut registration = registration_from_row(client, &row)?;
        registration.fields = fields.remove(&registration.relation_id).unwrap_or_default();
        registration.capture_fields = capture_fields
            .remove(&registration.relation_id)
            .unwrap_or_default();
        if registration.registry_generation != generation {
            pgrx::error!("registry entry belongs to another generation");
        }
        registrations.push(registration);
    }
    if !validate_capture_controls {
        let logical_id_kinds = load_logical_id_kinds_for_registrations(client, &registrations)?;
        for registration in &registrations {
            validate_persisted_registration_metadata_from_catalog(registration, &logical_id_kinds)?;
        }
        return Ok(LoadedRegistryGeneration {
            registrations,
            membership_dependencies: Vec::new(),
        });
    }
    let catalog = load_catalog_for_registrations(client, generation, &registrations)?;
    for registration in &registrations {
        validate_loaded_registration_from_catalog(client, registration, &catalog)?;
    }
    let dependencies =
        load_membership_dependencies_from_catalog(client, generation, &registrations, &catalog)?;
    validate_generation_function_projections(client, &registrations, &dependencies)?;
    Ok(LoadedRegistryGeneration {
        registrations,
        membership_dependencies: dependencies,
    })
}

fn validate_persisted_registration_metadata(
    client: &SpiClient<'_>,
    registration: &TableRegistration,
) -> Result<(), spi::Error> {
    let logical_id_kinds =
        load_logical_id_kinds_for_registrations(client, std::slice::from_ref(registration))?;
    validate_persisted_registration_metadata_from_catalog(registration, &logical_id_kinds)
}

fn validate_persisted_registration_metadata_from_catalog(
    registration: &TableRegistration,
    logical_id_kinds: &std::collections::HashMap<String, String>,
) -> Result<(), spi::Error> {
    if registration.is_capture_dependency() {
        if registration.relation_id.is_empty()
            || registration.table_name.trim().is_empty()
            || registration.pk_column.trim().is_empty()
            || registration.pk_type.trim().is_empty()
            || registration.registry_generation <= 0
            || !registration.table_id.is_empty()
            || !registration.primary_key_field_id.is_empty()
            || registration.membership_function.oid != 0
            || registration.max_scope_fanout != 0
            || !registration.fields.is_empty()
            || registration.capture_fields.is_empty()
            || registration.capture_key_columns.len() != 1
            || registration.capture_key_columns[0] != registration.pk_column
        {
            pgrx::error!("capture dependency registry metadata is incomplete");
        }
        if logical_id_kinds
            .get(&registration.relation_id)
            .map(String::as_str)
            != Some("relation")
        {
            pgrx::error!("capture dependency relation identity is invalid");
        }
        return Ok(());
    }

    if registration.relation_id.is_empty()
        || registration.table_id.is_empty()
        || registration.primary_key_field_id.is_empty()
        || registration.table_name.trim().is_empty()
        || registration.membership_function.schema.is_empty()
        || registration.membership_function.name.is_empty()
        || registration.membership_function.oid == 0
        || registration.max_scope_fanout <= 0
        || registration.pk_column.trim().is_empty()
        || registration.pk_type.trim().is_empty()
        || registration.registry_generation <= 0
    {
        pgrx::error!("registry metadata is incomplete");
    }
    let primary_key_fields: Vec<&FieldRegistration> = registration
        .fields
        .iter()
        .filter(|field| field.primary_key)
        .collect();
    if primary_key_fields.len() != 1
        || primary_key_fields[0].field_id != registration.primary_key_field_id
        || primary_key_fields[0].physical_column != registration.pk_column
        || primary_key_fields[0].portable_type != registration.pk_portable_type
        || primary_key_fields[0].writable
    {
        pgrx::error!("registry primary key field identity is invalid");
    }
    if registration.replica_identity != "d"
        && !(registration.capture_filter.is_some() && registration.replica_identity == "f")
    {
        pgrx::error!("registry replica identity is invalid");
    }
    if !matches!(
        registration.pk_portable_type.as_str(),
        "string" | "int" | "int64"
    ) {
        pgrx::error!("registry portable primary key type is invalid");
    }
    let stored_field_columns: std::collections::HashSet<&str> = registration
        .fields
        .iter()
        .map(|field| field.physical_column.as_str())
        .collect();
    let synced_columns: std::collections::HashSet<&str> = registration
        .sync_columns
        .iter()
        .map(String::as_str)
        .collect();
    if stored_field_columns != synced_columns {
        pgrx::error!("registered field identity does not cover the synced projection");
    }
    validate_lifecycle_fields(registration)?;
    validate_logical_id_kinds_from_catalog(registration, logical_id_kinds)
}

fn validate_lifecycle_fields(registration: &TableRegistration) -> Result<(), spi::Error> {
    for lifecycle_column in [
        Some("created_at"),
        registration
            .has_updated_at
            .then_some(registration.updated_at_col.as_str()),
        registration
            .has_deleted_at
            .then_some(registration.deleted_at_col.as_str()),
    ]
    .into_iter()
    .flatten()
    {
        if let Some(field) = registration
            .fields
            .iter()
            .find(|field| field.physical_column == lifecycle_column)
        {
            if field.portable_type != "datetime" || field.writable {
                pgrx::error!("registered lifecycle field is invalid");
            }
        }
    }
    Ok(())
}

fn validate_generation_function_projections(
    client: &SpiClient<'_>,
    registrations: &[TableRegistration],
    dependencies: &[MembershipDependency],
) -> Result<(), spi::Error> {
    let function_oids = registrations
        .iter()
        .filter(|registration| registration.is_synced())
        .map(|registration| registration.membership_function.oid)
        .chain(
            dependencies
                .iter()
                .map(|dependency| dependency.impact_function.oid),
        )
        .collect::<std::collections::HashSet<_>>();
    let projections = function_projection_dependencies_for_functions(client, &function_oids)?;
    for target in registrations
        .iter()
        .filter(|registration| registration.is_synced())
    {
        for (physical_oid, columns) in projections
            .get(&target.membership_function.oid)
            .into_iter()
            .flatten()
        {
            let source = registrations
                .iter()
                .find(|registration| registration.physical_relation_oid == *physical_oid)
                .unwrap_or_else(|| {
                    pgrx::error!("membership function projection is not registered")
                });
            let available = projected_registration_columns(source);
            if columns
                .iter()
                .any(|column| !available.contains(column.as_str()))
            {
                pgrx::error!("membership function reads an undeclared projection field");
            }
            // Catalog dependencies cannot show which rows a read selects. Without a
            // self-impact declaration, the contract limits an own-projection read to
            // the supplied row. A declaration must cover every column that it reads.
            let dependency = dependencies.iter().find(|dependency| {
                dependency.dependency_relation_id == source.relation_id
                    && dependency.target_relation_id == target.relation_id
            });
            if source.relation_id == target.relation_id && dependency.is_none() {
                continue;
            }
            let dependency = dependency.unwrap_or_else(|| {
                pgrx::error!("membership function has no declared impact dependency")
            });
            let declared: std::collections::HashSet<&str> = dependency
                .dependency_columns
                .iter()
                .map(String::as_str)
                .collect();
            if columns
                .iter()
                .any(|column| !declared.contains(column.as_str()))
            {
                pgrx::error!("membership function dependency fields are incomplete");
            }
        }
    }

    for dependency in dependencies {
        let source = registrations
            .iter()
            .find(|registration| registration.relation_id == dependency.dependency_relation_id)
            .expect("validated dependency source");
        let target = registrations
            .iter()
            .find(|registration| registration.relation_id == dependency.target_relation_id)
            .expect("validated dependency target");
        for (physical_oid, columns) in projections
            .get(&dependency.impact_function.oid)
            .into_iter()
            .flatten()
        {
            let registration = if *physical_oid == source.physical_relation_oid {
                source
            } else if *physical_oid == target.physical_relation_oid {
                target
            } else {
                pgrx::error!("impact function reads outside its declared relations");
            };
            let available = projected_registration_columns(registration);
            if columns
                .iter()
                .any(|column| !available.contains(column.as_str()))
            {
                pgrx::error!("impact function reads an undeclared projection field");
            }
            if *physical_oid == source.physical_relation_oid {
                let declared: std::collections::HashSet<&str> = dependency
                    .dependency_columns
                    .iter()
                    .map(String::as_str)
                    .collect();
                if columns
                    .iter()
                    .any(|column| !declared.contains(column.as_str()))
                {
                    pgrx::error!("impact function dependency fields are incomplete");
                }
            }
        }
    }
    Ok(())
}

fn projected_registration_columns(
    registration: &TableRegistration,
) -> std::collections::HashSet<&str> {
    if registration.is_synced() {
        registration
            .fields
            .iter()
            .map(|field| field.physical_column.as_str())
            .collect()
    } else {
        registration
            .capture_fields
            .iter()
            .map(|field| field.physical_column.as_str())
            .collect()
    }
}

fn function_projection_dependencies_for_functions(
    client: &SpiClient<'_>,
    function_oids: &std::collections::HashSet<u32>,
) -> Result<ProjectionDependencies, spi::Error> {
    if function_oids.is_empty() {
        return Ok(std::collections::HashMap::new());
    }
    let rows = client.select(
        "SELECT dependency.objid::bigint AS function_oid,
                projection.physical_relation_oid::bigint AS physical_relation_oid,
                COALESCE(
                    array_agg(DISTINCT attribute.attname::text)
                        FILTER (
                            WHERE attribute.attname IS NOT NULL
                              AND attribute.attname NOT IN ('record_id', 'capture_key', 'deleted')
                        ),
                    '{}'::text[]
                ) AS columns
         FROM pg_catalog.pg_depend dependency
         JOIN synchro.sync_projection_views projection
           ON dependency.refclassid = 'pg_catalog.pg_class'::regclass
          AND projection.view_oid = dependency.refobjid
         LEFT JOIN pg_catalog.pg_attribute attribute
           ON attribute.attrelid = projection.view_oid
          AND attribute.attnum = dependency.refobjsubid
         WHERE dependency.classid = 'pg_catalog.pg_proc'::regclass
            AND dependency.objid = ANY($1::oid[])
            AND dependency.deptype = 'n'
          GROUP BY dependency.objid, projection.physical_relation_oid
          ORDER BY dependency.objid, projection.physical_relation_oid",
        None,
        &[function_oids
            .iter()
            .copied()
            .map(i64::from)
            .collect::<Vec<_>>()
            .into()],
    )?;
    let mut result = std::collections::HashMap::<u32, Vec<(u32, Vec<String>)>>::new();
    for row in rows {
        let function_oid = row
            .get_by_name::<i64, &str>("function_oid")?
            .map(checked_oid)
            .unwrap_or_else(|| pgrx::error!("projection dependency has no function identity"));
        let oid = row
            .get_by_name::<i64, &str>("physical_relation_oid")?
            .map(checked_oid)
            .unwrap_or_else(|| pgrx::error!("projection dependency has no relation identity"));
        let columns = row
            .get_by_name::<Vec<String>, &str>("columns")?
            .unwrap_or_default();
        result.entry(function_oid).or_default().push((oid, columns));
    }
    Ok(result)
}

/// Load the registered impact declarations for one complete generation.
///
/// Each declaration links one captured dependency relation to one synced target
/// relation. The worker uses this metadata after source projections are final.
pub(crate) fn load_membership_dependencies_from_client(
    client: &SpiClient<'_>,
    generation: i64,
    registrations: &[TableRegistration],
) -> Result<Vec<MembershipDependency>, spi::Error> {
    let catalog = load_catalog_for_registrations(client, generation, registrations)?;
    load_membership_dependencies_from_catalog(client, generation, registrations, &catalog)
}

fn load_membership_dependencies_from_catalog(
    client: &SpiClient<'_>,
    generation: i64,
    registrations: &[TableRegistration],
    catalog: &GenerationCatalog,
) -> Result<Vec<MembershipDependency>, spi::Error> {
    let rows = client.select(
        "SELECT dependency_id::text AS dependency_id,
                dependency_relation_id::text AS dependency_relation_id,
                dependency_registration_kind,
                target_relation_id::text AS target_relation_id,
                target.table_id::text AS target_table_id,
                impact_function_oid::bigint AS impact_function_oid,
                impact_function_schema::text AS impact_function_schema,
                impact_function_name::text AS impact_function_name,
                impact_function_fingerprint,
                max_impact_rows,
                dependency_field_ids::text[] AS dependency_field_ids,
                dependency_columns::text[] AS dependency_columns
         FROM synchro.sync_membership_dependencies dependency
         JOIN synchro.sync_registry target
           ON target.registry_generation = dependency.registry_generation
          AND target.relation_id = dependency.target_relation_id
         WHERE dependency.registry_generation = $1
         ORDER BY dependency_id",
        None,
        &[generation.into()],
    )?;
    let rows = rows.into_iter().collect::<Vec<_>>();
    let impact_function_oids = rows
        .iter()
        .map(|row| {
            Ok(row
                .get_by_name::<i64, &str>("impact_function_oid")?
                .map(checked_oid)
                .unwrap_or_else(|| {
                    pgrx::error!("membership dependency has no impact function OID")
                }))
        })
        .collect::<Result<std::collections::HashSet<_>, spi::Error>>()?;
    let impact_functions = load_catalog_functions(client, &impact_function_oids)?;
    let mut dependencies = Vec::new();
    let mut identities = std::collections::HashSet::new();
    let mut edges = std::collections::HashSet::new();
    for row in rows {
        let dependency_id = row
            .get_by_name::<String, &str>("dependency_id")?
            .unwrap_or_else(|| pgrx::error!("membership dependency has no identity"));
        let dependency_relation_id = row
            .get_by_name::<String, &str>("dependency_relation_id")?
            .unwrap_or_else(|| pgrx::error!("membership dependency has no source relation"));
        let target_relation_id = row
            .get_by_name::<String, &str>("target_relation_id")?
            .unwrap_or_else(|| pgrx::error!("membership dependency has no target relation"));
        let dependency_registration_kind = row
            .get_by_name::<String, &str>("dependency_registration_kind")?
            .as_deref()
            .and_then(RegistrationKind::parse)
            .unwrap_or_else(|| pgrx::error!("membership dependency has invalid source kind"));
        let target_table_id = row
            .get_by_name::<String, &str>("target_table_id")?
            .unwrap_or_else(|| pgrx::error!("membership dependency target has no table ID"));
        let impact_function = RegisteredFunction {
            oid: row
                .get_by_name::<i64, &str>("impact_function_oid")?
                .map(checked_oid)
                .unwrap_or_else(|| {
                    pgrx::error!("membership dependency has no impact function OID")
                }),
            schema: row
                .get_by_name::<String, &str>("impact_function_schema")?
                .unwrap_or_else(|| {
                    pgrx::error!("membership dependency has no impact function schema")
                }),
            name: row
                .get_by_name::<String, &str>("impact_function_name")?
                .unwrap_or_else(|| {
                    pgrx::error!("membership dependency has no impact function name")
                }),
        };
        let max_impact_rows = row
            .get_by_name::<i32, &str>("max_impact_rows")?
            .unwrap_or_else(|| pgrx::error!("membership dependency has no impact row limit"));
        let impact_function_fingerprint = row
            .get_by_name::<Vec<u8>, &str>("impact_function_fingerprint")?
            .unwrap_or_default();
        let dependency_field_ids = row
            .get_by_name::<Vec<String>, &str>("dependency_field_ids")?
            .unwrap_or_else(|| pgrx::error!("membership dependency has no captured fields"));
        let dependency_columns = row
            .get_by_name::<Vec<String>, &str>("dependency_columns")?
            .unwrap_or_else(|| pgrx::error!("membership dependency has no captured columns"));
        let Some(dependency_registration) = registrations
            .iter()
            .find(|registration| registration.relation_id == dependency_relation_id)
        else {
            pgrx::error!("membership dependency source relation is not registered");
        };
        let Some(target_registration) = registrations
            .iter()
            .find(|registration| registration.relation_id == target_relation_id)
        else {
            pgrx::error!("membership dependency target relation is not registered");
        };
        if dependency_registration_kind != dependency_registration.registration_kind
            || !target_registration.is_synced()
            || target_table_id != target_registration.table_id
            || dependency_columns.is_empty()
            || !identities.insert(dependency_id.clone())
            || !edges.insert((dependency_relation_id.clone(), target_relation_id.clone()))
        {
            pgrx::error!("membership dependency metadata is invalid");
        }
        if dependency_registration.is_synced() {
            validate_application_ownership_from_catalog(
                dependency_registration.physical_relation_oid,
                dependency_registration.membership_function.oid,
                catalog,
            )?;
        } else {
            validate_capture_application_ownership_from_catalog(
                dependency_registration.physical_relation_oid,
                catalog,
            )?;
        }
        validate_application_ownership_from_catalog(
            target_registration.physical_relation_oid,
            target_registration.membership_function.oid,
            catalog,
        )?;
        validate_dependency_application_ownership_from_catalog(
            dependency_registration.physical_relation_oid,
            target_registration.physical_relation_oid,
            &impact_function,
            catalog,
            &impact_functions,
        )?;
        let (validated_field_ids, validated_columns) = validate_declared_dependency_fields(
            dependency_registration,
            if dependency_registration.is_synced() {
                &dependency_field_ids
            } else {
                &dependency_columns
            },
        )?;
        if validated_field_ids != dependency_field_ids || validated_columns != dependency_columns {
            pgrx::error!("membership dependency captured fields changed");
        }
        validate_impact_row_limit_from_catalog(max_impact_rows, catalog)?;
        validate_registered_impact_function_from_catalog(
            &impact_function,
            &impact_function_fingerprint,
            &impact_functions,
        )?;
        dependencies.push(MembershipDependency {
            dependency_relation_id,
            dependency_registration_kind,
            target_relation_id,
            target_table_id,
            impact_function,
            max_impact_rows,
            dependency_columns,
        });
    }
    Ok(dependencies)
}

fn validate_generation_identity(
    client: &SpiClient<'_>,
    generation: i64,
    require_validated: bool,
) -> Result<(), spi::Error> {
    if generation <= 0 {
        pgrx::error!("registry generation is invalid");
    }
    let rows = client.select(
        "SELECT rg.stream_generation = rs.stream_generation AS stream_matches,
                rg.validated,
                rg.state
         FROM synchro.sync_registry_generations rg
         CROSS JOIN (SELECT * FROM synchro.sync_runtime_state WHERE singleton LIMIT 1) AS rs
         WHERE rg.generation = $1",
        None,
        &[generation.into()],
    )?;
    let row = rows
        .into_iter()
        .next()
        .unwrap_or_else(|| pgrx::error!("registry generation is not complete"));
    let stream_matches = row
        .get_by_name::<bool, &str>("stream_matches")?
        .unwrap_or(false);
    let validated = row.get_by_name::<bool, &str>("validated")?.unwrap_or(false);
    let state = row
        .get_by_name::<String, &str>("state")?
        .unwrap_or_default();
    if !matches!(state.as_str(), "active" | "pending" | "superseded")
        || !stream_matches
        || (require_validated && !validated)
    {
        pgrx::error!("registry generation is not validated for the active stream");
    }
    Ok(())
}

pub(crate) fn active_generation_for_load(client: &SpiClient<'_>) -> Result<i64, spi::Error> {
    active_stream_and_generation(client).map(|(_, generation)| generation)
}

pub(crate) fn active_stream_and_generation(
    client: &SpiClient<'_>,
) -> Result<(String, i64), spi::Error> {
    let rows = client.select(
        "SELECT rg.generation AS registry_generation, rs.stream_generation::text AS stream_generation
         FROM synchro.sync_registry_generations rg
         JOIN synchro.sync_runtime_state rs
           ON rs.singleton AND rs.stream_generation = rg.stream_generation
         WHERE rg.state = 'active'
           AND rg.validated",
        None,
        &[],
    )?;
    let Some(row) = rows.into_iter().next() else {
        pgrx::error!("there is no validated active registry generation");
    };
    let generation = row
        .get_by_name::<i64, &str>("registry_generation")?
        .unwrap_or_else(|| pgrx::error!("active registry generation is incomplete"));
    if generation <= 0 {
        pgrx::error!("active registry generation is invalid");
    }
    let stream = row
        .get_by_name::<String, _>("stream_generation")?
        .unwrap_or_else(|| pgrx::error!("stream generation is unavailable"));
    Ok((stream, generation))
}

fn same_registration_content(left: &TableRegistration, right: &TableRegistration) -> bool {
    left.relation_id == right.relation_id
        && left.registration_kind == right.registration_kind
        && left.table_id == right.table_id
        && left.primary_key_field_id == right.primary_key_field_id
        && left.table_name == right.table_name
        && left.physical_schema == right.physical_schema
        && left.physical_relation == right.physical_relation
        && left.physical_relation_oid == right.physical_relation_oid
        && left.capture_filter == right.capture_filter
        && left.replica_identity == right.replica_identity
        && left.composition == right.composition
        && left.membership_function == right.membership_function
        && left.membership_function_fingerprint == right.membership_function_fingerprint
        && left.max_scope_fanout == right.max_scope_fanout
        && left.pk_column == right.pk_column
        && left.pk_type == right.pk_type
        && left.pk_portable_type == right.pk_portable_type
        && left.capture_key_columns == right.capture_key_columns
        && left.updated_at_col == right.updated_at_col
        && left.deleted_at_col == right.deleted_at_col
        && left.push_policy == right.push_policy
        && left.sync_columns == right.sync_columns
        && left.exclude_columns == right.exclude_columns
        && left.has_updated_at == right.has_updated_at
        && left.has_deleted_at == right.has_deleted_at
        && same_field_content(&left.fields, &right.fields)
        && same_capture_field_content(&left.capture_fields, &right.capture_fields)
}

fn same_field_content(left: &[FieldRegistration], right: &[FieldRegistration]) -> bool {
    let mut left = left.to_vec();
    let mut right = right.to_vec();
    left.sort_by(|left, right| left.physical_column.cmp(&right.physical_column));
    right.sort_by(|left, right| left.physical_column.cmp(&right.physical_column));
    left == right
}

fn same_capture_field_content(
    left: &[CaptureFieldRegistration],
    right: &[CaptureFieldRegistration],
) -> bool {
    let mut left = left.to_vec();
    let mut right = right.to_vec();
    left.sort_by(|left, right| left.physical_column.cmp(&right.physical_column));
    right.sort_by(|left, right| left.physical_column.cmp(&right.physical_column));
    left == right
}

fn registration_from_row(
    client: &SpiClient<'_>,
    row: &SpiHeapTupleData<'_>,
) -> Result<TableRegistration, spi::Error> {
    let registry_generation = row
        .get_by_name::<i64, &str>("registry_generation")?
        .unwrap_or_else(|| pgrx::error!("registry entry has no generation"));
    let relation_id = row
        .get_by_name::<String, &str>("relation_id")?
        .unwrap_or_else(|| pgrx::error!("registry entry has no relation ID"));
    let registration_kind = row
        .get_by_name::<String, &str>("registration_kind")?
        .as_deref()
        .and_then(RegistrationKind::parse)
        .unwrap_or_else(|| pgrx::error!("registry entry has an invalid registration kind"));
    let table_id = row
        .get_by_name::<String, &str>("table_id")?
        .unwrap_or_default();
    let primary_key_field_id = row
        .get_by_name::<String, &str>("primary_key_field_id")?
        .unwrap_or_default();
    let table_name = row
        .get_by_name::<String, &str>("table_name")?
        .unwrap_or_else(|| pgrx::error!("registry entry has no logical table name"));
    let physical_schema = row
        .get_by_name::<String, &str>("physical_schema")?
        .unwrap_or_else(|| pgrx::error!("registry entry has no physical schema"));
    let physical_relation = row
        .get_by_name::<String, &str>("physical_relation")?
        .unwrap_or_else(|| pgrx::error!("registry entry has no physical relation"));
    let physical_relation_oid = row
        .get_by_name::<i64, &str>("physical_relation_oid")?
        .unwrap_or_else(|| pgrx::error!("registry entry has no physical relation OID"));
    let replica_identity = row
        .get_by_name::<String, &str>("replica_identity")?
        .unwrap_or_else(|| pgrx::error!("registry entry has no replica identity"));
    let composition = match row.get_by_name::<String, &str>("composition")?.as_deref() {
        Some("single_scope") => CompositionClass::SingleScope,
        Some("multi_scope") => CompositionClass::MultiScope,
        None if registration_kind == RegistrationKind::CaptureDependency => {
            CompositionClass::SingleScope
        }
        _ => pgrx::error!("registry entry has invalid composition"),
    };
    let membership_function = RegisteredFunction {
        oid: row
            .get_by_name::<i64, &str>("membership_function_oid")?
            .map(checked_oid)
            .unwrap_or_else(|| {
                if registration_kind == RegistrationKind::CaptureDependency {
                    0
                } else {
                    pgrx::error!("registry entry has no membership function OID")
                }
            }),
        schema: row
            .get_by_name::<String, &str>("membership_function_schema")?
            .unwrap_or_else(|| {
                if registration_kind == RegistrationKind::CaptureDependency {
                    String::new()
                } else {
                    pgrx::error!("registry entry has no membership function schema")
                }
            }),
        name: row
            .get_by_name::<String, &str>("membership_function_name")?
            .unwrap_or_else(|| {
                if registration_kind == RegistrationKind::CaptureDependency {
                    String::new()
                } else {
                    pgrx::error!("registry entry has no membership function name")
                }
            }),
    };
    let membership_function_fingerprint = row
        .get_by_name::<Vec<u8>, &str>("membership_function_fingerprint")?
        .unwrap_or_default();
    let max_scope_fanout = row
        .get_by_name::<i32, &str>("max_scope_fanout")?
        .unwrap_or_else(|| {
            if registration_kind == RegistrationKind::CaptureDependency {
                0
            } else {
                pgrx::error!("registry entry has no scope fanout limit")
            }
        });
    let pk_column = row
        .get_by_name::<String, &str>("pk_column")?
        .unwrap_or_else(|| pgrx::error!("registry entry has no primary key column"));
    let pk_type = row
        .get_by_name::<String, &str>("pk_type")?
        .unwrap_or_else(|| pgrx::error!("registry entry has no primary key type"));
    let pk_portable_type = row
        .get_by_name::<String, &str>("pk_portable_type")?
        .unwrap_or_else(|| pgrx::error!("registry entry has no portable primary key type"));
    let capture_key_columns = row
        .get_by_name::<Vec<String>, &str>("capture_key_columns")?
        .unwrap_or_else(|| pgrx::error!("registry entry has no capture key columns"));
    let updated_at_col = row
        .get_by_name::<String, &str>("updated_at_col")?
        .unwrap_or_else(|| pgrx::error!("registry entry has no updated_at column"));
    let deleted_at_col = row
        .get_by_name::<String, &str>("deleted_at_col")?
        .unwrap_or_else(|| pgrx::error!("registry entry has no deleted_at column"));
    let push_policy_value = row
        .get_by_name::<String, &str>("push_policy")?
        .unwrap_or_else(|| pgrx::error!("registry entry has no push policy"));
    let push_policy = PushPolicy::parse(&push_policy_value)
        .unwrap_or_else(|| pgrx::error!("registry entry has an invalid push policy"));
    let sync_columns = row
        .get_by_name::<Vec<String>, &str>("sync_columns")?
        .unwrap_or_else(|| pgrx::error!("registry entry has no synced columns"));
    let exclude_columns = row
        .get_by_name::<Vec<String>, &str>("exclude_columns")?
        .unwrap_or_else(|| pgrx::error!("registry entry has no excluded columns"));
    let has_updated_at = row
        .get_by_name::<bool, &str>("has_updated_at")?
        .unwrap_or_else(|| pgrx::error!("registry entry has no updated_at state"));
    let has_deleted_at = row
        .get_by_name::<bool, &str>("has_deleted_at")?
        .unwrap_or_else(|| pgrx::error!("registry entry has no deleted_at state"));

    let capture_filter = row
        .get_by_name::<pgrx::JsonB, _>("capture_filter")?
        .map(|stored| {
            CaptureFilter::load(
                client,
                checked_oid(physical_relation_oid),
                &pk_column,
                has_deleted_at.then_some(deleted_at_col.as_str()),
                &replica_identity,
                stored,
            )
        })
        .transpose()?;
    Ok(TableRegistration {
        capture_filter,
        registry_generation,
        relation_id,
        registration_kind,
        table_id,
        primary_key_field_id,
        table_name,
        physical_schema,
        physical_relation,
        physical_relation_oid: checked_oid(physical_relation_oid),
        replica_identity,
        composition,
        membership_function,
        membership_function_fingerprint,
        max_scope_fanout,
        pk_column,
        pk_type,
        pk_portable_type,
        capture_key_columns,
        updated_at_col,
        deleted_at_col,
        push_policy,
        sync_columns,
        exclude_columns,
        has_updated_at,
        has_deleted_at,
        fields: Vec::new(),
        capture_fields: Vec::new(),
    })
}

fn validate_capture_application_ownership_from_catalog(
    relation_oid: u32,
    catalog: &GenerationCatalog,
) -> Result<(), spi::Error> {
    let valid = catalog
        .relations
        .get(&relation_oid)
        .is_some_and(|relation| Some(relation.owner_oid) != catalog.synchro_owner_oid);
    if !valid {
        pgrx::error!("capture dependency relation owner is invalid");
    }
    Ok(())
}

fn validate_application_ownership_from_catalog(
    relation_oid: u32,
    membership_function_oid: u32,
    catalog: &GenerationCatalog,
) -> Result<(), spi::Error> {
    let valid = catalog.synchro_owner_oid.is_some_and(|synchro_owner_oid| {
        catalog
            .relations
            .get(&relation_oid)
            .is_some_and(|relation| {
                catalog
                    .functions
                    .get(&membership_function_oid)
                    .is_some_and(|function| {
                        function.owner_oid == relation.owner_oid
                            && relation.owner_oid != synchro_owner_oid
                    })
            })
    });
    if !valid {
        pgrx::error!("registered relation and membership function owners are invalid");
    }
    Ok(())
}

fn validate_dependency_application_ownership_from_catalog(
    dependency_relation_oid: u32,
    target_relation_oid: u32,
    impact_function: &RegisteredFunction,
    catalog: &GenerationCatalog,
    impact_functions: &std::collections::HashMap<u32, CatalogFunction>,
) -> Result<(), spi::Error> {
    let valid = catalog
        .relations
        .get(&dependency_relation_oid)
        .zip(catalog.relations.get(&target_relation_oid))
        .is_some_and(|(dependency, target)| {
            dependency.owner_oid == target.owner_oid
                && impact_functions
                    .get(&impact_function.oid)
                    .is_some_and(|function| function.owner_oid == dependency.owner_oid)
        });
    if !valid {
        pgrx::error!("membership dependency application owners are invalid");
    }
    Ok(())
}

fn validate_publication_owner_from_catalog(
    relation_oid: u32,
    catalog: &GenerationCatalog,
) -> Result<(), spi::Error> {
    let valid = match (
        catalog.publication.as_ref(),
        catalog.relations.get(&relation_oid),
    ) {
        (None, _) => true,
        (Some(publication), Some(relation)) => publication.owner_oid == relation.owner_oid,
        (Some(_), None) => false,
    };
    if !valid {
        pgrx::error!("configured publication owner does not match the application relation owner");
    }
    Ok(())
}

fn validate_relation_privileges_from_catalog(
    relation_oid: u32,
    catalog: &GenerationCatalog,
) -> Result<(), spi::Error> {
    if !catalog
        .relations
        .get(&relation_oid)
        .is_some_and(|relation| relation.privileges_valid)
    {
        pgrx::error!("synchro_owner direct relation privileges do not match the push policy");
    }
    Ok(())
}

fn validate_relation_rls_from_catalog(
    relation_oid: u32,
    catalog: &GenerationCatalog,
) -> Result<(), spi::Error> {
    if !catalog
        .relations
        .get(&relation_oid)
        .is_some_and(|relation| relation.rls_valid)
    {
        pgrx::error!("registered relation row-level security policy is invalid");
    }
    Ok(())
}

fn validate_publication_membership_from_catalog(
    relation_oid: u32,
    catalog: &GenerationCatalog,
) -> Result<(), spi::Error> {
    let publication_is_invalid = catalog
        .publication
        .as_ref()
        .map(|publication| publication.all_tables)
        .unwrap_or(true);
    if publication_is_invalid || !catalog.publication_relations.contains(&relation_oid) {
        pgrx::error!("registered relation is not an exact publication member");
    }
    Ok(())
}

fn validate_capture_triggers_from_catalog(
    registration: &TableRegistration,
    catalog: &GenerationCatalog,
) -> Result<(), spi::Error> {
    if registration.capture_filter.is_some() {
        return Ok(());
    }
    let triggers = catalog
        .triggers
        .get(&registration.physical_relation_oid)
        .map(Vec::as_slice)
        .unwrap_or_default();
    if !capture_triggers_match_catalog(registration, triggers) {
        pgrx::error!("registered relation is missing required capture triggers");
    }
    Ok(())
}

fn capture_triggers_match_catalog(
    registration: &TableRegistration,
    triggers: &[CatalogTrigger],
) -> bool {
    let mut found_guard = false;
    let mut found_fence = false;
    let mut found_truncate = false;
    for trigger in triggers {
        if trigger.enabled != "O" {
            return false;
        }
        match trigger.name.as_str() {
            PRIMARY_KEY_GUARD_TRIGGER
                if trigger.function_name == PRIMARY_KEY_GUARD_TRIGGER
                    && trigger.trigger_type == 19
                    && trigger.argument_count == 1
                    && trigger
                        .definition
                        .contains(&format!("'{}'", registration.pk_column)) =>
            {
                if found_guard {
                    return false;
                }
                found_guard = true;
            }
            CAPTURE_FENCE_TRIGGER
                if trigger.function_name == CAPTURE_FENCE_TRIGGER
                    && trigger.trigger_type == 29
                    && trigger.argument_count == 5
                    && trigger
                        .definition
                        .contains(&format!("'{}'", registration.relation_id))
                    && trigger
                        .definition
                        .contains(&format!("'{}'", registration.registration_kind.as_str()))
                    && trigger.definition.contains(&format!(
                        "'{}'",
                        if registration.is_synced() {
                            registration.table_id.as_str()
                        } else {
                            ""
                        }
                    ))
                    && registration
                        .capture_key_columns
                        .iter()
                        .all(|column| trigger.definition.contains(column))
                    && trigger.definition.contains(&format!(
                        "'{}'",
                        if registration.is_synced() && registration.has_deleted_at {
                            registration.deleted_at_col.as_str()
                        } else {
                            ""
                        }
                    )) =>
            {
                if found_fence {
                    return false;
                }
                found_fence = true;
            }
            CAPTURE_TRUNCATE_TRIGGER
                if trigger.function_name == CAPTURE_TRUNCATE_TRIGGER
                    && trigger.trigger_type == 34
                    && trigger.argument_count == 1
                    && trigger
                        .definition
                        .contains(&format!("'{}'", registration.relation_id)) =>
            {
                if found_truncate {
                    return false;
                }
                found_truncate = true;
            }
            _ => return false,
        }
    }
    found_guard && found_fence && found_truncate
}

/// Return the pending generation whose staged column set owns this relation's
/// live catalog.
fn staged_reconfiguration_owns_live_catalog_from_catalog(
    registration: &TableRegistration,
    catalog: &GenerationCatalog,
) -> Result<Option<i64>, spi::Error> {
    let Some(staged) = catalog
        .staged_reconfigurations
        .get(&registration.relation_id)
    else {
        return Ok(None);
    };
    if staged.sync_columns.is_empty() {
        return Ok(None);
    }
    let staged_generation = staged.generation;
    let actual = catalog
        .columns
        .get(&registration.physical_relation_oid)
        .map(Vec::as_slice)
        .unwrap_or_default()
        .iter()
        .map(|column| column.physical_column.as_str())
        .collect::<std::collections::HashSet<_>>();
    let staged = staged
        .sync_columns
        .iter()
        .chain(staged.exclude_columns.iter())
        .map(String::as_str)
        .collect::<std::collections::HashSet<_>>();
    Ok((staged == actual).then_some(staged_generation))
}

fn validate_registration_metadata_from_catalog(
    registration: &TableRegistration,
    catalog: &GenerationCatalog,
) -> Result<(), spi::Error> {
    validate_persisted_registration_metadata_from_catalog(registration, &catalog.logical_id_kinds)?;
    if registration.is_capture_dependency() {
        let physical = catalog
            .relations
            .get(&registration.physical_relation_oid)
            .map(|relation| &relation.physical)
            .unwrap_or_else(|| pgrx::error!("capture dependency relation no longer exists"));
        if physical.schema != registration.physical_schema
            || physical.relation != registration.physical_relation
            || physical.replica_identity != registration.replica_identity
        {
            pgrx::error!("capture dependency relation has drifted");
        }
        validate_capture_application_ownership_from_catalog(
            registration.physical_relation_oid,
            catalog,
        )?;
        validate_publication_owner_from_catalog(registration.physical_relation_oid, catalog)?;
        validate_relation_privileges_from_catalog(registration.physical_relation_oid, catalog)?;
        validate_relation_rls_from_catalog(registration.physical_relation_oid, catalog)?;
        let primary_key = primary_key_from_catalog(
            catalog,
            registration.physical_relation_oid,
            &registration.pk_column,
        )?;
        if primary_key.sql_type != registration.pk_type
            || primary_key.portable_type != registration.pk_portable_type
        {
            pgrx::error!("capture dependency key metadata has drifted");
        }
        let captured_columns = registration
            .capture_fields
            .iter()
            .filter(|field| !field.capture_key)
            .map(|field| field.physical_column.clone())
            .collect::<Vec<_>>();
        let mut actual = capture_field_registrations_from_catalog(
            catalog
                .columns
                .get(&registration.physical_relation_oid)
                .map(Vec::as_slice)
                .unwrap_or_default(),
            &registration.capture_key_columns,
            &captured_columns,
        )?;
        let mut stored = registration.capture_fields.clone();
        actual.sort_by(|left, right| left.physical_column.cmp(&right.physical_column));
        stored.sort_by(|left, right| left.physical_column.cmp(&right.physical_column));
        if actual != stored {
            pgrx::error!("capture dependency field metadata has drifted");
        }
        return Ok(());
    }
    let physical = catalog
        .relations
        .get(&registration.physical_relation_oid)
        .map(|relation| &relation.physical)
        .unwrap_or_else(|| pgrx::error!("registered physical relation no longer exists"));
    if physical.schema != registration.physical_schema
        || physical.relation != registration.physical_relation
        || physical.replica_identity != registration.replica_identity
    {
        pgrx::error!("registered physical relation has drifted");
    }
    validate_application_ownership_from_catalog(
        registration.physical_relation_oid,
        registration.membership_function.oid,
        catalog,
    )?;
    validate_publication_owner_from_catalog(registration.physical_relation_oid, catalog)?;
    validate_relation_privileges_from_catalog(registration.physical_relation_oid, catalog)?;
    validate_relation_rls_from_catalog(registration.physical_relation_oid, catalog)?;

    let primary_key = primary_key_from_catalog(
        catalog,
        registration.physical_relation_oid,
        &registration.pk_column,
    )?;
    validate_push_policy_key(&registration.push_policy, &primary_key);
    if primary_key.sql_type != registration.pk_type
        || primary_key.portable_type != registration.pk_portable_type
    {
        pgrx::error!("registered primary key metadata has drifted");
    }
    validate_scope_fanout_limit_from_catalog(registration.max_scope_fanout, catalog)?;
    validate_registered_membership_function_from_catalog(
        registration,
        primary_key.type_oid,
        catalog,
    )?;

    let actual_columns = catalog
        .columns
        .get(&registration.physical_relation_oid)
        .map(Vec::as_slice)
        .unwrap_or_default()
        .iter()
        .map(|column| column.physical_column.clone())
        .collect::<Vec<_>>();
    validate_stored_column_partition(&actual_columns, registration)?;
    let mut actual_fields = retained_field_registrations_from_catalog(
        catalog
            .columns
            .get(&registration.physical_relation_oid)
            .map(Vec::as_slice)
            .unwrap_or_default(),
        &registration.sync_columns,
        &registration.pk_column,
        &registration.updated_at_col,
        &registration.deleted_at_col,
        &registration.fields,
    )?;
    let mut stored_fields = registration.fields.clone();
    actual_fields.sort_by(|left, right| left.physical_column.cmp(&right.physical_column));
    stored_fields.sort_by(|left, right| left.physical_column.cmp(&right.physical_column));
    if actual_fields != stored_fields {
        pgrx::error!("registered field metadata has drifted");
    }
    Ok(())
}

fn validate_logical_id_kinds_from_catalog(
    registration: &TableRegistration,
    logical_id_kinds: &std::collections::HashMap<String, String>,
) -> Result<(), spi::Error> {
    let valid = logical_id_kinds
        .get(&registration.relation_id)
        .map(String::as_str)
        == Some("relation")
        && logical_id_kinds
            .get(&registration.table_id)
            .map(String::as_str)
            == Some("table")
        && registration.fields.iter().all(|field| {
            logical_id_kinds.get(&field.field_id).map(String::as_str) == Some("field")
        });
    if !valid {
        pgrx::error!("registry logical identity ledger is invalid");
    }
    Ok(())
}

#[cfg(any(test, feature = "pg_test"))]
pub(crate) fn validate_loaded_registration(
    client: &SpiClient<'_>,
    registration: &TableRegistration,
) -> Result<(), spi::Error> {
    let catalog = load_catalog_for_registrations(
        client,
        registration.registry_generation,
        std::slice::from_ref(registration),
    )?;
    validate_loaded_registration_from_catalog(client, registration, &catalog)
}

/// Validate a stored registration against the live catalog before a
/// registration call reports that nothing changed.
fn validate_unchanged_registration(
    client: &SpiClient<'_>,
    registration: &TableRegistration,
) -> Result<(), spi::Error> {
    let catalog = load_catalog_for_registrations(
        client,
        registration.registry_generation,
        std::slice::from_ref(registration),
    )?;
    validate_loaded_registration_from_catalog(client, registration, &catalog)
}

fn validate_loaded_registration_from_catalog(
    client: &SpiClient<'_>,
    registration: &TableRegistration,
    catalog: &GenerationCatalog,
) -> Result<(), spi::Error> {
    if let Some(staged_generation) =
        staged_reconfiguration_owns_live_catalog_from_catalog(registration, catalog)?
    {
        // A pending validated generation staged this relation's live shape,
        // so the loaded registration mismatches the catalog by design until
        // activation. The staged registration must still match every live
        // identity, privilege, key, trigger, and publication control. Issue #43.
        let staged = load_registry_generation_entries(client, staged_generation, true, false)?
            .registrations
            .into_iter()
            .find(|staged| staged.relation_id == registration.relation_id)
            .unwrap_or_else(|| pgrx::error!("staged registration is missing"));
        let staged_catalog = load_catalog_for_registrations(
            client,
            staged_generation,
            std::slice::from_ref(&staged),
        )?;
        return validate_live_registration_from_catalog(&staged, &staged_catalog);
    }
    validate_live_registration_from_catalog(registration, catalog)
}

fn validate_live_registration_from_catalog(
    registration: &TableRegistration,
    catalog: &GenerationCatalog,
) -> Result<(), spi::Error> {
    validate_registration_metadata_from_catalog(registration, catalog)?;
    validate_capture_triggers_from_catalog(registration, catalog)?;
    validate_publication_membership_from_catalog(registration.physical_relation_oid, catalog)?;
    Ok(())
}

fn capture_triggers_match(
    client: &SpiClient<'_>,
    registration: &TableRegistration,
) -> Result<bool, spi::Error> {
    let rows = client.select(
        "SELECT tg.tgname::text AS trigger_name,
                 tg.tgenabled::text AS trigger_enabled,
                 tg.tgtype::integer AS trigger_type,
                 tg.tgnargs::integer AS argument_count,
                 p.proname::text AS function_name,
                pg_catalog.pg_get_triggerdef(tg.oid, true) AS trigger_definition
         FROM pg_catalog.pg_trigger tg
         JOIN pg_catalog.pg_proc p ON p.oid = tg.tgfoid
         JOIN pg_catalog.pg_namespace pn ON pn.oid = p.pronamespace
         WHERE tg.tgrelid = $1::oid
           AND NOT tg.tgisinternal
           AND pn.nspname = 'synchro'
           AND tg.tgname = ANY($2)",
        None,
        &[
            i64::from(registration.physical_relation_oid).into(),
            vec![
                PRIMARY_KEY_GUARD_TRIGGER.to_string(),
                CAPTURE_FENCE_TRIGGER.to_string(),
                CAPTURE_TRUNCATE_TRIGGER.to_string(),
            ]
            .into(),
        ],
    )?;
    let triggers = rows
        .into_iter()
        .map(|row| {
            Ok(CatalogTrigger {
                name: row
                    .get_by_name::<String, &str>("trigger_name")?
                    .unwrap_or_default(),
                enabled: row
                    .get_by_name::<String, &str>("trigger_enabled")?
                    .unwrap_or_default(),
                trigger_type: row
                    .get_by_name::<i32, &str>("trigger_type")?
                    .unwrap_or_default(),
                argument_count: row
                    .get_by_name::<i32, &str>("argument_count")?
                    .unwrap_or_default(),
                function_name: row
                    .get_by_name::<String, &str>("function_name")?
                    .unwrap_or_default(),
                definition: row
                    .get_by_name::<String, &str>("trigger_definition")?
                    .unwrap_or_default(),
            })
        })
        .collect::<Result<Vec<_>, spi::Error>>()?;
    Ok(capture_triggers_match_catalog(registration, &triggers))
}

fn validate_stored_column_partition(
    actual_columns: &[String],
    registration: &TableRegistration,
) -> Result<(), spi::Error> {
    validate_unique_columns(
        &registration.table_name,
        "sync_columns",
        &registration.sync_columns,
    )
    .unwrap_or_else(|message| pgrx::error!("registry metadata is invalid: {}", message));
    validate_unique_columns(
        &registration.table_name,
        "exclude_columns",
        &registration.exclude_columns,
    )
    .unwrap_or_else(|message| pgrx::error!("registry metadata is invalid: {}", message));

    let actual: std::collections::HashSet<&str> =
        actual_columns.iter().map(String::as_str).collect();
    let sync: std::collections::HashSet<&str> = registration
        .sync_columns
        .iter()
        .map(String::as_str)
        .collect();
    let excluded: std::collections::HashSet<&str> = registration
        .exclude_columns
        .iter()
        .map(String::as_str)
        .collect();
    if sync.is_empty()
        || !sync.contains(registration.pk_column.as_str())
        || !sync.is_disjoint(&excluded)
        || sync
            .union(&excluded)
            .copied()
            .collect::<std::collections::HashSet<_>>()
            != actual
    {
        pgrx::error!("registered synced column metadata has drifted");
    }
    if registration.has_updated_at != actual.contains(registration.updated_at_col.as_str())
        || registration.has_deleted_at != actual.contains(registration.deleted_at_col.as_str())
    {
        pgrx::error!("registered lifecycle column metadata has drifted");
    }
    if registration.has_updated_at && !sync.contains(registration.updated_at_col.as_str()) {
        pgrx::error!("registered updated_at column is not synced");
    }
    if registration.has_deleted_at && !sync.contains(registration.deleted_at_col.as_str()) {
        pgrx::error!("registered deleted_at column is not synced");
    }
    Ok(())
}

fn ordered_table_columns_for_oid_in_client(
    client: &SpiClient<'_>,
    relation_oid: u32,
) -> Result<Vec<String>, spi::Error> {
    let rows = client.select(
        "SELECT a.attname::text AS attname
         FROM pg_catalog.pg_attribute a
         WHERE a.attrelid = $1::oid
           AND a.attnum > 0
           AND NOT a.attisdropped
         ORDER BY a.attnum",
        None,
        &[i64::from(relation_oid).into()],
    )?;
    let mut columns = Vec::new();
    for row in rows {
        let column = row
            .get_by_name::<String, &str>("attname")?
            .unwrap_or_else(|| pgrx::error!("registered relation has an unnamed column"));
        columns.push(column);
    }
    if columns.is_empty() {
        pgrx::error!("registered relation has no columns");
    }
    Ok(columns)
}

fn checked_oid(value: i64) -> u32 {
    u32::try_from(value)
        .unwrap_or_else(|_| pgrx::error!("catalog returned an invalid relation OID"))
}

fn normalize_synced_columns(
    actual_columns: &[String],
    table_name: &str,
    pk_column: &str,
    updated_at_col: &str,
    deleted_at_col: &str,
    requested_sync_columns: &[String],
    requested_exclude_columns: &[String],
) -> Result<(Vec<String>, Vec<String>), String> {
    let has_updated_at = actual_columns.iter().any(|column| column == updated_at_col);
    let has_deleted_at = actual_columns.iter().any(|column| column == deleted_at_col);
    if !requested_sync_columns.is_empty() && !requested_exclude_columns.is_empty() {
        return Err(format!(
            "table {table_name} registration cannot specify both sync_columns and exclude_columns"
        ));
    }

    validate_unique_columns(table_name, "sync_columns", requested_sync_columns)?;
    validate_unique_columns(table_name, "exclude_columns", requested_exclude_columns)?;

    let actual_column_set: std::collections::HashSet<&str> = actual_columns
        .iter()
        .map(|column| column.as_str())
        .collect();
    for column in requested_sync_columns {
        if !actual_column_set.contains(column.as_str()) {
            return Err(format!(
                "table {table_name} sync column {column} does not exist"
            ));
        }
    }
    for column in requested_exclude_columns {
        if !actual_column_set.contains(column.as_str()) {
            return Err(format!(
                "table {table_name} excluded column {column} does not exist"
            ));
        }
    }

    let requested_sync_set: std::collections::HashSet<&str> = requested_sync_columns
        .iter()
        .map(|column| column.as_str())
        .collect();
    let requested_exclude_set: std::collections::HashSet<&str> = requested_exclude_columns
        .iter()
        .map(|column| column.as_str())
        .collect();
    let sync_columns: Vec<String> = if requested_sync_set.is_empty() {
        actual_columns
            .iter()
            .filter(|column| !requested_exclude_set.contains(column.as_str()))
            .cloned()
            .collect()
    } else {
        actual_columns
            .iter()
            .filter(|column| requested_sync_set.contains(column.as_str()))
            .cloned()
            .collect()
    };

    ensure_required_sync_column(table_name, pk_column, &sync_columns, "primary key")?;
    if has_updated_at {
        ensure_required_sync_column(table_name, updated_at_col, &sync_columns, "updated_at")?;
    }
    if has_deleted_at {
        ensure_required_sync_column(table_name, deleted_at_col, &sync_columns, "deleted_at")?;
    }

    let sync_column_set: std::collections::HashSet<&str> =
        sync_columns.iter().map(|column| column.as_str()).collect();
    let exclude_columns = actual_columns
        .iter()
        .filter(|column| !sync_column_set.contains(column.as_str()))
        .cloned()
        .collect();
    Ok((sync_columns, exclude_columns))
}

fn validate_unique_columns(
    table_name: &str,
    label: &str,
    columns: &[String],
) -> Result<(), String> {
    let mut seen = std::collections::HashSet::new();
    for column in columns {
        if !seen.insert(column.as_str()) {
            return Err(format!(
                "table {table_name} {label} contains duplicate column {column}"
            ));
        }
    }
    Ok(())
}

fn ensure_required_sync_column(
    table_name: &str,
    column_name: &str,
    sync_columns: &[String],
    label: &str,
) -> Result<(), String> {
    if sync_columns.iter().any(|column| column == column_name) {
        return Ok(());
    }
    Err(format!(
        "table {table_name} {label} column {column_name} must be part of the synced column set"
    ))
}

const FILTERED_FENCE: &str = "synchro_capture_fence_filtered";

struct FilteredTrigger {
    name: &'static str,
    function: &'static str,
    kind: i32,
    qualification: Option<String>,
    arguments: Vec<String>,
}

fn filtered_triggers(r: &TableRegistration, filter: &CaptureFilter) -> Vec<FilteredTrigger> {
    let pk = crate::pull::pg_quote_ident(&r.pk_column);
    let old = filter.sql("old");
    let new = filter.sql("new");
    let args = vec![
        r.relation_id.clone(),
        "synced".into(),
        r.table_id.clone(),
        serde_json::to_string(&r.capture_key_columns).expect("key columns"),
        if r.has_deleted_at {
            r.deleted_at_col.clone()
        } else {
            String::new()
        },
    ];
    let fence = |name, kind, when| FilteredTrigger {
        name,
        function: FILTERED_FENCE,
        kind,
        qualification: Some(when),
        arguments: args.clone(),
    };
    vec![
        FilteredTrigger {
            name: PRIMARY_KEY_GUARD_TRIGGER,
            function: PRIMARY_KEY_GUARD_TRIGGER,
            kind: 17,
            qualification: Some(format!("old.{pk} IS DISTINCT FROM new.{pk}")),
            arguments: vec![r.pk_column.clone()],
        },
        FilteredTrigger {
            name: CAPTURE_TRUNCATE_TRIGGER,
            function: CAPTURE_TRUNCATE_TRIGGER,
            kind: 34,
            qualification: None,
            arguments: vec![r.relation_id.clone()],
        },
        fence(
            "synchro_capture_fence_insert_in",
            5,
            format!("{new} IS TRUE"),
        ),
        fence(
            "synchro_capture_fence_update_in_in",
            17,
            format!("{old} IS TRUE AND {new} IS TRUE"),
        ),
        fence(
            "synchro_capture_fence_update_in_out",
            17,
            format!("{old} IS TRUE AND {new} IS NOT TRUE"),
        ),
        fence(
            "synchro_capture_fence_update_out_in",
            17,
            format!("{old} IS NOT TRUE AND {new} IS TRUE"),
        ),
        fence(
            "synchro_capture_fence_delete_in",
            9,
            format!("{old} IS TRUE"),
        ),
    ]
}

fn filtered_triggers_match(
    client: &SpiClient<'_>,
    r: &TableRegistration,
    specs: &[FilteredTrigger],
) -> Result<Option<bool>, spi::Error> {
    let names = specs
        .iter()
        .map(|s| s.name.to_owned())
        .chain([CAPTURE_FENCE_TRIGGER.to_owned()])
        .collect::<Vec<_>>();
    let rows = client.select(
        "SELECT tgname::text, tgtype::int, tgargs, tgnargs::int, tgqual::text,
                tgenabled = 'O' AND tgattr = ''::int2vector AND tgconstraint = 0
                AND NOT tgisinternal AND NOT tgdeferrable AND NOT tginitdeferred
                AND p.pronargs=0 AND p.prorettype='pg_catalog.trigger'::regtype AS valid,
                p.proname::text, n.nspname::text
         FROM pg_catalog.pg_trigger t
         JOIN pg_catalog.pg_proc p ON p.oid = t.tgfoid
         JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
         WHERE tgrelid = $1::oid AND (tgname = ANY($2) OR
             (n.nspname = 'synchro' AND p.proname IN ('synchro_capture_fence',
              'synchro_capture_fence_filtered','synchro_primary_key_guard','synchro_capture_truncate_guard')))",
        None,
        &[i64::from(r.physical_relation_oid).into(), names.into()],
    )?;
    if rows.is_empty() {
        return Ok(None);
    }
    if rows.len() != specs.len() {
        return Ok(Some(false));
    }
    let relation = qualified_relation_name(&r.physical_schema, &r.physical_relation);
    for row in rows {
        let name = row.get_by_name::<String, _>("tgname")?.unwrap_or_default();
        let Some(spec) = specs.iter().find(|s| s.name == name) else {
            return Ok(Some(false));
        };
        let args = spec
            .arguments
            .iter()
            .flat_map(|s| s.bytes().chain([0]))
            .collect::<Vec<_>>();
        let qual = row.get_by_name::<String, _>("tgqual")?;
        let matches = match (&spec.qualification, qual) {
            (None, None) => true,
            (Some(expected), Some(actual)) => {
                capture_filter::matches_catalog(&relation, expected, true, &actual)
            }
            _ => false,
        };
        if !matches
            || row.get_by_name::<bool, _>("valid")? != Some(true)
            || row.get_by_name::<String, _>("nspname")?.as_deref() != Some("synchro")
            || row.get_by_name::<String, _>("proname")?.as_deref() != Some(spec.function)
            || row.get_by_name::<i32, _>("tgtype")? != Some(spec.kind)
            || row.get_by_name::<i32, _>("tgnargs")? != Some(spec.arguments.len() as i32)
            || row.get_by_name::<Vec<u8>, _>("tgargs")? != Some(args)
        {
            return Ok(Some(false));
        }
    }
    Ok(Some(true))
}

fn install_filtered_triggers(
    client: &mut SpiClient<'_>,
    r: &TableRegistration,
    filter: &CaptureFilter,
) -> Result<(), spi::Error> {
    let specs = filtered_triggers(r, filter);
    if let Some(valid) = filtered_triggers_match(client, r, &specs)? {
        if !valid {
            pgrx::error!("registered relation has incompatible capture triggers")
        }
        return Ok(());
    }
    let relation = qualified_relation_name(&r.physical_schema, &r.physical_relation);
    for spec in specs {
        let (event, level) = match spec.kind {
            5 => ("AFTER INSERT", "ROW"),
            17 => ("AFTER UPDATE", "ROW"),
            9 => ("AFTER DELETE", "ROW"),
            34 => ("BEFORE TRUNCATE", "STATEMENT"),
            _ => unreachable!(),
        };
        let when = spec
            .qualification
            .map(|q| format!("WHEN ({q})"))
            .unwrap_or_default();
        let args = spec
            .arguments
            .iter()
            .map(|s| capture_filter::literal(s))
            .collect::<Vec<_>>()
            .join(", ");
        client.update(
            &format!(
                "CREATE TRIGGER {} {event} ON {relation} FOR EACH {level} {when}
                 EXECUTE FUNCTION synchro.{}({args})",
                spec.name, spec.function
            ),
            None,
            &[],
        )?;
    }
    Ok(())
}

fn filtered_publication_matches(
    client: &SpiClient<'_>,
    r: &TableRegistration,
    filter: &CaptureFilter,
) -> Result<bool, spi::Error> {
    let rows = client.select(
        "SELECT m.prqual::text FROM pg_catalog.pg_publication p
            JOIN pg_catalog.pg_publication_rel m ON m.prpubid=p.oid
            WHERE p.pubname=$1 AND m.prrelid=$2::oid AND m.prattrs IS NULL
            AND NOT p.puballtables AND p.pubinsert AND p.pubupdate AND p.pubdelete AND p.pubtruncate
            AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_publication_namespace WHERE pnpubid=p.oid)
            AND NOT EXISTS (
                SELECT 1 FROM pg_catalog.pg_publication_rel member
                WHERE member.prpubid = p.oid AND (member.prattrs IS NOT NULL OR NOT EXISTS (
                    SELECT 1 FROM synchro.sync_registry r
                    JOIN synchro.sync_registry_generations g ON g.generation = r.registry_generation
                    WHERE g.state IN ('active', 'pending') AND r.physical_relation_oid = member.prrelid
                ))
            )",
        None,
        &[
            configured_publication_name().into(),
            i64::from(r.physical_relation_oid).into(),
        ],
    )?;
    let Some(row) = rows.into_iter().next() else {
        return Ok(false);
    };
    let relation = qualified_relation_name(&r.physical_schema, &r.physical_relation);
    Ok(row
        .get_by_name::<String, _>("prqual")?
        .is_some_and(|q| capture_filter::matches_catalog(&relation, &filter.sql(""), false, &q)))
}

fn validate_filtered_controls(
    client: &SpiClient<'_>,
    r: &TableRegistration,
    filter: &CaptureFilter,
) -> Result<(), spi::Error> {
    if !filtered_publication_matches(client, r, filter)? {
        pgrx::error!("filtered publication membership mismatch")
    }
    if filtered_triggers_match(client, r, &filtered_triggers(r, filter))? != Some(true) {
        pgrx::error!("filtered capture trigger mismatch")
    }
    Ok(())
}

pub(crate) fn filtered_health(
    client: &SpiClient<'_>,
    generation: i64,
) -> Result<(bool, bool), spi::Error> {
    let registrations =
        load_registry_generation_entries(client, generation, true, false)?.registrations;
    let mut publication = true;
    let mut triggers = true;
    for r in &registrations {
        if let Some(filter) = &r.capture_filter {
            publication &= filtered_publication_matches(client, r, filter)?;
            triggers &=
                filtered_triggers_match(client, r, &filtered_triggers(r, filter))? == Some(true);
        }
    }
    Ok((publication, triggers))
}
