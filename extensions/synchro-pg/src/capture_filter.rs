//! A capture predicate is data. Only a catalog-bound tree can emit SQL.
use crate::pull::pg_quote_ident;
use pgrx::prelude::*;
use pgrx::spi::SpiClient;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::ffi::{CStr, CString};

const MAX_BYTES: usize = 4096;
const MAX_DEPTH: usize = 4;
const MAX_LEAVES: usize = 16;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Predicate {
    All { predicates: Vec<Predicate> },
    Any { predicates: Vec<Predicate> },
    IsNull { column: String },
    IsNotNull { column: String },
    Eq { column: String, value: Value },
    Neq { column: String, value: Value },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CaptureFilter {
    predicate: Predicate,
    bindings: BTreeMap<String, Binding>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Binding {
    attnum: i16,
    type_oid: u32,
    collation: u32,
}

fn invalid() -> ! {
    pgrx::error!("invalid or unsupported capture filter")
}

// The SQL declaration fixes this argument to JSONB. Bound its PostgreSQL
// representation before allowing a recursive deserializer to visit it.
pub(crate) fn input(arg: pgrx::AnyElement) -> Predicate {
    if arg.oid() != pg_sys::JSONBOID {
        invalid()
    }
    // SAFETY: The non-null argument has the exact type accepted by jsonb_out.
    let encoded =
        unsafe { pgrx::direct_function_call::<&CStr>(pg_sys::jsonb_out, &[Some(arg.datum())]) }
            .unwrap_or_else(|| invalid());
    if encoded.to_bytes().len() > MAX_BYTES {
        invalid()
    }
    let value: Value = serde_json::from_slice(encoded.to_bytes()).unwrap_or_else(|_| invalid());
    bounded(&value);
    serde_json::from_value(value).unwrap_or_else(|_| invalid())
}

fn bounded(value: &Value) {
    let mut stack = vec![(value, 1)];
    let mut leaves = 0;
    while let Some((node, depth)) = stack.pop() {
        if !node.is_object() || depth > MAX_DEPTH {
            invalid()
        }
        if let Some(children) = node.get("predicates") {
            let children = children.as_array().unwrap_or_else(|| invalid());
            if children.is_empty()
                || depth == MAX_DEPTH
                || leaves + stack.len() + children.len() > MAX_LEAVES
            {
                invalid()
            }
            stack.extend(children.iter().map(|child| (child, depth + 1)));
        } else {
            leaves += 1;
        }
    }
}

impl CaptureFilter {
    pub(crate) fn bind(
        client: &SpiClient<'_>,
        oid: u32,
        pk: &str,
        deleted: Option<&str>,
        identity: &str,
        mut predicate: Predicate,
    ) -> Result<Self, spi::Error> {
        // SAFETY: Hold the relation stable while validating its attributes
        // and compiling any source reads for this transaction.
        unsafe { pg_sys::LockRelationOid(oid.into(), pg_sys::AccessShareLock as i32) };
        let rows = client.select(
            "SELECT a.attname::text, a.attnum, a.atttypid::bigint AS type_oid,
                    a.attcollation::bigint AS collation, c.collisdeterministic,
                    a.attgenerated <> '' AS generated, a.atttypmod,
                    r.relkind = 'r' AND NOT r.relispartition
                    AND r.relreplident::text = $2
                    AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_inherits
                                    WHERE inhrelid = r.oid OR inhparent = r.oid) AS supported
             FROM pg_catalog.pg_class r JOIN pg_catalog.pg_attribute a ON a.attrelid = r.oid
             LEFT JOIN pg_catalog.pg_collation c ON c.oid = a.attcollation
             WHERE r.oid = $1::oid AND a.attnum > 0 AND NOT a.attisdropped",
            None,
            &[i64::from(oid).into(), identity.into()],
        )?;
        let mut columns = BTreeMap::new();
        for row in rows {
            let type_oid = row.get_by_name::<i64, _>("type_oid")?.unwrap_or_default() as u32;
            let generated = row.get_by_name::<bool, _>("generated")? != Some(false);
            if row.get_by_name::<bool, _>("supported")? != Some(true)
                || !matches!(identity, "d" | "f")
                || (generated && identity == "f")
            {
                pgrx::error!(
                    "filtered capture requires a standalone table and compatible replica identity"
                );
            }
            if generated {
                continue;
            }
            let binding = Binding {
                attnum: row.get_by_name("attnum")?.unwrap_or_else(|| invalid()),
                type_oid,
                collation: row.get_by_name::<i64, _>("collation")?.unwrap_or_default() as u32,
            };
            columns.insert(
                row.get_by_name::<String, _>("attname")?
                    .unwrap_or_else(|| invalid()),
                (
                    binding,
                    row.get_by_name::<i32, _>("atttypmod")?
                        .unwrap_or_else(|| invalid()),
                    row.get_by_name::<bool, _>("collisdeterministic")? == Some(true),
                ),
            );
        }
        let mut bindings = BTreeMap::new();
        let mut stack = vec![&mut predicate];
        while let Some(node) = stack.pop() {
            let (column, value) = match node {
                Predicate::All { predicates } | Predicate::Any { predicates } => {
                    stack.extend(predicates);
                    continue;
                }
                Predicate::IsNull { column } | Predicate::IsNotNull { column } => (column, None),
                Predicate::Eq { column, value } | Predicate::Neq { column, value } => {
                    (column, Some(value))
                }
            };
            if Some(column.as_str()) == deleted {
                invalid()
            }
            if identity == "d" && column != pk {
                pgrx::error!("non-key capture filters require REPLICA IDENTITY FULL");
            }
            let (binding, typmod, deterministic) = columns.get(column).unwrap_or_else(|| invalid());
            if binding.type_oid >= pg_sys::FirstNormalObjectId {
                invalid()
            }
            if let Some(value) = value {
                if *typmod != -1 {
                    invalid()
                }
                match binding.sql_type() {
                    "bool" if value.is_boolean() => (),
                    "int2" if value.as_i64().is_some_and(|x| i16::try_from(x).is_ok()) => (),
                    "int4" if value.as_i64().is_some_and(|x| i32::try_from(x).is_ok()) => (),
                    "int8" if value.is_i64() => (),
                    "text" if *deterministic && value.is_string() => (),
                    "uuid" => {
                        let uuid = value
                            .as_str()
                            .unwrap_or_else(|| invalid())
                            .to_ascii_lowercase();
                        if !crate::spi_helpers::is_lower_uuid(&uuid) {
                            invalid()
                        }
                        *value = Value::String(uuid);
                    }
                    _ => invalid(),
                }
            }
            bindings.insert(column.clone(), binding.clone());
        }
        Ok(Self {
            predicate,
            bindings,
        })
    }

    pub(crate) fn stored(&self) -> pgrx::JsonB {
        pgrx::JsonB(serde_json::to_value(self).expect("serializable capture filter"))
    }

    pub(crate) fn load(
        client: &SpiClient<'_>,
        oid: u32,
        pk: &str,
        deleted: Option<&str>,
        identity: &str,
        stored: pgrx::JsonB,
    ) -> Result<Self, spi::Error> {
        let tree = &stored.0["predicate"];
        if tree.to_string().len() > MAX_BYTES {
            invalid()
        }
        bounded(tree);
        let expected: Self = serde_json::from_value(stored.0).unwrap_or_else(|_| invalid());
        let bound = Self::bind(
            client,
            oid,
            pk,
            deleted,
            identity,
            expected.predicate.clone(),
        )?;
        if bound != expected {
            pgrx::error!("capture filter column binding changed")
        }
        Ok(bound)
    }

    pub(crate) fn sql(&self, alias: &str) -> String {
        self.render(&self.predicate, alias)
    }

    fn render(&self, node: &Predicate, alias: &str) -> String {
        let field = |name: &str| {
            if alias.is_empty() {
                pg_quote_ident(name)
            } else {
                format!("{}.{}", pg_quote_ident(alias), pg_quote_ident(name))
            }
        };
        match node {
            Predicate::All { predicates } | Predicate::Any { predicates } => {
                let join = if matches!(node, Predicate::All { .. }) {
                    " AND "
                } else {
                    " OR "
                };
                format!(
                    "({})",
                    predicates
                        .iter()
                        .map(|p| self.render(p, alias))
                        .collect::<Vec<_>>()
                        .join(join)
                )
            }
            Predicate::IsNull { column } => format!("({} IS NULL)", field(column)),
            Predicate::IsNotNull { column } => format!("({} IS NOT NULL)", field(column)),
            Predicate::Eq { column, value } | Predicate::Neq { column, value } => {
                let op = if matches!(node, Predicate::Eq { .. }) {
                    "="
                } else {
                    "<>"
                };
                let literal = match value {
                    Value::String(s) => literal(s),
                    Value::Bool(b) => literal(&b.to_string()),
                    Value::Number(n) => literal(&n.to_string()),
                    _ => invalid(),
                };
                format!(
                    "({} OPERATOR(pg_catalog.{op}) {literal}::pg_catalog.{})",
                    field(column),
                    self.bindings[column].sql_type()
                )
            }
        }
    }
}

impl Binding {
    fn sql_type(&self) -> &'static str {
        match pg_sys::Oid::from(self.type_oid) {
            pg_sys::BOOLOID => "bool",
            pg_sys::INT2OID => "int2",
            pg_sys::INT4OID => "int4",
            pg_sys::INT8OID => "int8",
            pg_sys::UUIDOID => "uuid",
            pg_sys::TEXTOID => "text",
            _ => invalid(),
        }
    }
}

pub(crate) fn literal(s: &str) -> String {
    let raw = CString::new(s).unwrap_or_else(|_| invalid());
    // SAFETY: PostgreSQL receives a terminated string and returns a quoted C string.
    unsafe { CStr::from_ptr(pg_sys::quote_literal_cstr(raw.as_ptr())) }
        .to_string_lossy()
        .into_owned()
}

// Parse only compiler output, without rewrite, planning or execution. The
// range table indexes match PostgreSQL's publication (1) and OLD/NEW (1,2)
// contexts. equal() compares typed trees and ignores source locations.
pub(crate) fn matches_catalog(
    relation: &str,
    predicate: &str,
    trigger: bool,
    catalog: &str,
) -> bool {
    let from = if trigger {
        format!("{relation} AS old, {relation} AS new")
    } else {
        relation.to_owned()
    };
    let sql = CString::new(format!("SELECT 1 FROM {from} WHERE {predicate}")).unwrap();
    let actual = CString::new(catalog).unwrap();
    // SAFETY: Only pg_catalog.prqual and tgqual are passed to stringToNode.
    // All nodes live in the current PostgreSQL memory context. The compiler
    // produces exactly one SELECT with a nonempty WHERE clause.
    unsafe {
        let statements = pg_sys::pg_parse_query(sql.as_ptr());
        if statements.is_null() || (*statements).length != 1 {
            return false;
        }
        let raw = (*(*statements).elements)
            .ptr_value
            .cast::<pg_sys::RawStmt>();
        let query = pg_sys::parse_analyze_fixedparams(
            raw,
            sql.as_ptr(),
            std::ptr::null(),
            0,
            std::ptr::null_mut(),
        );
        pg_sys::equal(
            (*(*query).jointree).quals.cast(),
            pg_sys::stringToNode(actual.as_ptr()),
        )
    }
}
