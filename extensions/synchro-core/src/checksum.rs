//! Protocol version 3 canonical typed encodings and integrity digests.

use std::collections::{BTreeMap, HashSet};
use std::fmt;

use chrono::NaiveDate;
use serde::ser::SerializeStruct;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::value::RawValue;
use serde_json::Value;
use sha2::{Digest, Sha256};

const ROW_ID_DOMAIN: &[u8] = b"synchro:v3:row-identity:v1\0";
const ROW_DIGEST_DOMAIN: &[u8] = b"synchro:v3:row-digest:v1\0";
const SCOPE_DIGEST_DOMAIN: &[u8] = b"synchro:v3:scope-digest:v1\0";
const SHA256_HEX_LENGTH: usize = 64;
const MAX_JSON_DEPTH: usize = 128;
const MAX_JSON_VALUES_AND_NAMES: usize = 1_000_000;
const MAX_SAFE_JSON_INTEGER: f64 = 9_007_199_254_740_991.0;

/// Reports a canonical encoding or digest contract violation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DigestError {
    message: String,
}

impl DigestError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for DigestError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for DigestError {}

/// The raw 32-octet SHA-256 result used by protocol version 3.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Sha256Digest([u8; 32]);

impl Sha256Digest {
    /// Creates a digest from its raw SHA-256 octets.
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// Decodes exactly 64 lowercase hexadecimal characters.
    pub fn from_lower_hex(value: &str) -> Result<Self, DigestError> {
        let bytes = decode_lower_sha256(value)?;
        Ok(Self(bytes))
    }

    /// Returns the raw SHA-256 octets.
    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    /// Encodes the digest as exactly 64 lowercase hexadecimal characters.
    pub fn to_lower_hex(self) -> String {
        encode_lower_hex(&self.0)
    }
}

/// The immutable raw schema hash used by row and scope digests.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SchemaHash([u8; 32]);

impl SchemaHash {
    /// Creates a schema hash from its verified raw SHA-256 octets.
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// Decodes an exact lowercase hexadecimal schema hash.
    pub fn from_lower_hex(value: &str) -> Result<Self, DigestError> {
        Ok(Self(decode_lower_sha256(value)?))
    }

    /// Returns the raw schema hash octets.
    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    /// Encodes the schema hash as exactly 64 lowercase hexadecimal characters.
    pub fn to_lower_hex(self) -> String {
        encode_lower_hex(&self.0)
    }
}

/// A supported protocol version 3 portable logical type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PortableType {
    String,
    Int,
    Int64,
    Decimal,
    Float,
    Boolean,
    Datetime,
    Date,
    Time,
    Json,
    Bytes,
}

impl PortableType {
    /// Parses one exact protocol portable type name.
    pub fn parse(value: &str) -> Result<Self, DigestError> {
        match value {
            "string" => Ok(Self::String),
            "int" => Ok(Self::Int),
            "int64" => Ok(Self::Int64),
            "decimal" => Ok(Self::Decimal),
            "float" => Ok(Self::Float),
            "boolean" => Ok(Self::Boolean),
            "datetime" => Ok(Self::Datetime),
            "date" => Ok(Self::Date),
            "time" => Ok(Self::Time),
            "json" => Ok(Self::Json),
            "bytes" => Ok(Self::Bytes),
            _ => Err(DigestError::new(format!(
                "unsupported portable type {value:?}"
            ))),
        }
    }

    /// Returns the protocol type name.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::String => "string",
            Self::Int => "int",
            Self::Int64 => "int64",
            Self::Decimal => "decimal",
            Self::Float => "float",
            Self::Boolean => "boolean",
            Self::Datetime => "datetime",
            Self::Date => "date",
            Self::Time => "time",
            Self::Json => "json",
            Self::Bytes => "bytes",
        }
    }

    const fn tag(self) -> u8 {
        match self {
            Self::String => 0x01,
            Self::Int => 0x02,
            Self::Int64 => 0x03,
            Self::Decimal => 0x04,
            Self::Float => 0x05,
            Self::Boolean => 0x06,
            Self::Datetime => 0x07,
            Self::Date => 0x08,
            Self::Time => 0x09,
            Self::Json => 0x0a,
            Self::Bytes => 0x0b,
        }
    }
}

/// The immutable portable type and nullability for one logical field.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FieldSpec {
    portable_type: PortableType,
    nullable: bool,
    precision: Option<u32>,
    scale: Option<u32>,
}

impl FieldSpec {
    /// Creates a validated protocol field specification.
    pub fn new(
        portable_type: PortableType,
        nullable: bool,
        precision: Option<u32>,
        scale: Option<u32>,
    ) -> Result<Self, DigestError> {
        match portable_type {
            PortableType::Decimal => {
                let (precision, scale) = precision.zip(scale).ok_or_else(|| {
                    DigestError::new("decimal field requires precision and scale")
                })?;
                if precision == 0 || scale > precision {
                    return Err(DigestError::new("decimal precision or scale is invalid"));
                }
            }
            _ if precision.is_some() || scale.is_some() => {
                return Err(DigestError::new("non-decimal field has precision or scale"));
            }
            _ => {}
        }

        Ok(Self {
            portable_type,
            nullable,
            precision,
            scale,
        })
    }

    /// Returns the exact portable type.
    pub const fn portable_type(&self) -> PortableType {
        self.portable_type
    }
}

/// One immutable field ID and its protocol field specification.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CanonicalField {
    field_id: String,
    spec: FieldSpec,
}

impl CanonicalField {
    /// Creates one field for a canonical table.
    pub fn new(field_id: impl Into<String>, spec: FieldSpec) -> Result<Self, DigestError> {
        let field_id = field_id.into();
        require_nonempty_text(&field_id, "field_id")?;
        Ok(Self { field_id, spec })
    }

    /// Returns the field specification.
    pub fn spec(&self) -> &FieldSpec {
        &self.spec
    }
}

/// The integrity-relevant immutable table state from a schema manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CanonicalTable {
    table_id: String,
    primary_key_field_id: String,
    primary_index: usize,
    fields: Vec<CanonicalField>,
}

impl CanonicalTable {
    /// Creates a validated logical table for canonical row encoding.
    pub fn new(
        table_id: impl Into<String>,
        primary_key_field_id: impl Into<String>,
        mut fields: Vec<CanonicalField>,
    ) -> Result<Self, DigestError> {
        let table_id = table_id.into();
        let primary_key_field_id = primary_key_field_id.into();
        require_nonempty_text(&table_id, "table_id")?;
        require_nonempty_text(&primary_key_field_id, "primary_key_field_id")?;
        if fields.is_empty() {
            return Err(DigestError::new("table has no fields"));
        }

        let mut seen = HashSet::with_capacity(fields.len());
        for field in &fields {
            if !seen.insert(field.field_id.as_str()) {
                return Err(DigestError::new(format!(
                    "table has duplicate field_id {:?}",
                    field.field_id
                )));
            }
        }

        fields.sort_by(|a, b| a.field_id.cmp(&b.field_id));
        let primary_index = fields
            .iter()
            .position(|field| field.field_id == primary_key_field_id)
            .ok_or_else(|| DigestError::new("primary_key_field_id is unknown"))?;
        let primary = &fields[primary_index];
        if primary.spec.nullable
            || !matches!(
                primary.spec.portable_type,
                PortableType::String | PortableType::Int | PortableType::Int64
            )
        {
            return Err(DigestError::new(
                "primary key type or nullability is invalid",
            ));
        }

        Ok(Self {
            table_id,
            primary_index,
            primary_key_field_id,
            fields,
        })
    }

    fn primary_key_field(&self) -> &CanonicalField {
        &self.fields[self.primary_index]
    }
}

/// One raw JSON value addressed by immutable logical field ID.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowField {
    field_id: String,
    value_json: String,
}

impl RowField {
    /// Creates one raw JSON row field.
    pub fn new(
        field_id: impl Into<String>,
        value_json: impl Into<String>,
    ) -> Result<Self, DigestError> {
        let field_id = field_id.into();
        let value_json = value_json.into();
        require_nonempty_text(&field_id, "row field_id")?;
        parse_json_value(&value_json, false)?;
        Ok(Self {
            field_id,
            value_json,
        })
    }
}

/// A complete authoritative row with its separate primary-key wire value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CanonicalRow {
    primary_key_json: String,
    fields: Vec<RowField>,
}

impl CanonicalRow {
    /// Creates a row from a separate primary key and complete field values.
    pub fn new(
        primary_key_json: impl Into<String>,
        fields: Vec<RowField>,
    ) -> Result<Self, DigestError> {
        let primary_key_json = primary_key_json.into();
        parse_json_value(&primary_key_json, false)?;
        let mut seen = HashSet::with_capacity(fields.len());
        for field in &fields {
            if !seen.insert(field.field_id.as_str()) {
                return Err(DigestError::new(format!(
                    "row has duplicate field_id {:?}",
                    field.field_id
                )));
            }
        }
        Ok(Self {
            primary_key_json,
            fields,
        })
    }

    /// Parses an object row without accepting duplicate JSON member names.
    pub fn from_json(
        primary_key_json: impl Into<String>,
        row_json: &str,
    ) -> Result<Self, DigestError> {
        parse_json_value(row_json, false)?;
        let raw_fields = serde_json::from_str::<BTreeMap<String, Box<RawValue>>>(row_json)
            .map_err(|error| DigestError::new(format!("row is not a JSON object: {error}")))?;
        let fields = raw_fields
            .into_iter()
            .map(|(field_id, value)| RowField::new(field_id, value.get().to_owned()))
            .collect::<Result<Vec<_>, _>>()?;
        Self::new(primary_key_json, fields)
    }

    /// Returns the separate primary-key wire JSON value.
    pub fn primary_key_json(&self) -> &str {
        &self.primary_key_json
    }
}

/// A validated canonical row identity.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RowIdentity(Vec<u8>);

impl RowIdentity {
    /// Validates and stores an encoded row identity.
    pub fn from_bytes(bytes: impl Into<Vec<u8>>) -> Result<Self, DigestError> {
        let bytes = bytes.into();
        validate_row_identity(&bytes)?;
        Ok(Self(bytes))
    }

    /// Decodes lowercase hexadecimal row-identity octets.
    pub fn from_lower_hex(value: &str) -> Result<Self, DigestError> {
        Self::from_bytes(decode_lower_hex(value)?)
    }

    /// Returns the encoded row identity octets.
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// Returns the encoded row identity as lowercase hexadecimal.
    pub fn to_lower_hex(&self) -> String {
        encode_lower_hex(&self.0)
    }

    /// Consumes the identity and returns its encoded octets.
    pub fn into_bytes(self) -> Vec<u8> {
        self.0
    }
}

/// A canonical row identity and its verified row digest for scope hashing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopeDigestEntry {
    pub row_identity: RowIdentity,
    pub row_digest: Sha256Digest,
}

impl ScopeDigestEntry {
    /// Creates one validated scope entry.
    pub const fn new(row_identity: RowIdentity, row_digest: Sha256Digest) -> Self {
        Self {
            row_identity,
            row_digest,
        }
    }
}

/// The exact protocol version 3 checksum object.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChecksumObject {
    digest: Sha256Digest,
}

impl ChecksumObject {
    /// Creates the exact SHA-256 hexadecimal checksum object.
    pub const fn new(digest: Sha256Digest) -> Self {
        Self { digest }
    }

    /// Parses and validates the exact protocol checksum object shape.
    pub fn from_json(value: &str) -> Result<Self, DigestError> {
        serde_json::from_str(value)
            .map_err(|error| DigestError::new(format!("invalid checksum object: {error}")))
    }

    /// Returns the checksum digest.
    pub const fn digest(&self) -> Sha256Digest {
        self.digest
    }

    /// Returns the fixed wire algorithm.
    pub const fn algorithm(&self) -> &'static str {
        "sha256"
    }

    /// Returns the fixed wire object version.
    pub const fn version(&self) -> u8 {
        1
    }

    /// Returns the fixed digest encoding.
    pub const fn encoding(&self) -> &'static str {
        "hex"
    }
}

impl Serialize for ChecksumObject {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut object = serializer.serialize_struct("ChecksumObject", 4)?;
        object.serialize_field("algorithm", self.algorithm())?;
        object.serialize_field("version", &self.version())?;
        object.serialize_field("encoding", self.encoding())?;
        object.serialize_field("digest", &self.digest.to_lower_hex())?;
        object.end()
    }
}

impl<'de> Deserialize<'de> for ChecksumObject {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct WireChecksumObject {
            algorithm: String,
            version: u8,
            encoding: String,
            digest: String,
        }

        let wire = WireChecksumObject::deserialize(deserializer)?;
        if wire.algorithm != "sha256" {
            return Err(serde::de::Error::custom(
                "checksum algorithm must be sha256",
            ));
        }
        if wire.version != 1 {
            return Err(serde::de::Error::custom("checksum version must be 1"));
        }
        if wire.encoding != "hex" {
            return Err(serde::de::Error::custom("checksum encoding must be hex"));
        }
        let digest = Sha256Digest::from_lower_hex(&wire.digest)
            .map_err(|error| serde::de::Error::custom(error.to_string()))?;
        Ok(Self::new(digest))
    }
}

/// Encodes a validated canonical wire value as a protocol typed value.
pub fn encode_typed_value(spec: &FieldSpec, raw_json: &str) -> Result<Vec<u8>, DigestError> {
    let mut out = Vec::new();
    encode_typed_value_into(&mut out, spec, raw_json)?;
    Ok(out)
}

fn encode_typed_value_into(
    out: &mut Vec<u8>,
    spec: &FieldSpec,
    raw_json: &str,
) -> Result<(), DigestError> {
    let raw_json = raw_json.trim();
    if raw_json.is_empty() {
        return Err(DigestError::new("typed value is empty"));
    }

    let value = parse_json_value(raw_json, false)?;
    // Only the serialized API can check the original float spelling.
    if spec.portable_type == PortableType::Float {
        let canonical = serde_json_canonicalizer::to_vec(&value)
            .map_err(|error| DigestError::new(format!("canonicalize float wire value: {error}")))?;
        if canonical != raw_json.as_bytes() {
            return Err(DigestError::new("float wire value is not canonical"));
        }
    }
    encode_typed_value_ref_into(out, spec, &value)
}

fn encode_typed_value_ref(spec: &FieldSpec, value: &Value) -> Result<Vec<u8>, DigestError> {
    let mut out = Vec::new();
    encode_typed_value_ref_into(&mut out, spec, value)?;
    Ok(out)
}

fn encode_typed_value_ref_into(
    out: &mut Vec<u8>,
    spec: &FieldSpec,
    value: &Value,
) -> Result<(), DigestError> {
    if value.is_null() && !spec.nullable {
        return Err(DigestError::new("non-nullable field contains null"));
    }
    out.extend_from_slice(&[spec.portable_type.tag(), u8::from(!value.is_null())]);
    if !value.is_null() {
        typed_payload(out, spec, value)?;
    }
    Ok(())
}

/// Computes the canonical row identity from the table's typed primary key.
pub fn row_identity(
    table: &CanonicalTable,
    primary_key_json: &str,
) -> Result<RowIdentity, DigestError> {
    let encoded_primary_key =
        encode_typed_value(table.primary_key_field().spec(), primary_key_json)
            .map_err(|error| DigestError::new(format!("encode primary key: {error}")))?;
    row_identity_from_key(table, &encoded_primary_key)
}

/// Encodes a decoded primary key with the table's validated key specification.
pub fn row_identity_from_value(
    table: &CanonicalTable,
    primary_key: &Value,
) -> Result<RowIdentity, DigestError> {
    let key = encode_typed_value_ref(table.primary_key_field().spec(), primary_key)?;
    row_identity_from_key(table, &key)
}

fn row_identity_from_key(
    table: &CanonicalTable,
    encoded_primary_key: &[u8],
) -> Result<RowIdentity, DigestError> {
    if encoded_primary_key.get(1) != Some(&0x01) {
        return Err(DigestError::new("primary key is null"));
    }

    let mut identity = Vec::with_capacity(
        ROW_ID_DOMAIN.len()
            + table.table_id.len()
            + table.primary_key_field_id.len()
            + encoded_primary_key.len()
            + 16,
    );
    identity.extend_from_slice(ROW_ID_DOMAIN);
    append_text(&mut identity, &table.table_id)?;
    append_text(&mut identity, &table.primary_key_field_id)?;
    identity.extend_from_slice(encoded_primary_key);
    RowIdentity::from_bytes(identity)
}

/// Returns the exact SHA-256 preimage for a canonical row digest.
pub fn row_digest_preimage(
    schema_hash: SchemaHash,
    table: &CanonicalTable,
    row: &CanonicalRow,
    server_version: &str,
) -> Result<Vec<u8>, DigestError> {
    let mut bytes = Vec::new();
    row_digest_canonical(schema_hash, table, row, server_version, |part| {
        bytes.extend_from_slice(part)
    })?;
    Ok(bytes)
}

fn row_digest_canonical(
    schema_hash: SchemaHash,
    table: &CanonicalTable,
    row: &CanonicalRow,
    server_version: &str,
    write: impl FnMut(&[u8]),
) -> Result<(), DigestError> {
    require_nonempty_text(server_version, "server_version")?;
    let key = encode_typed_value(table.primary_key_field().spec(), row.primary_key_json())?;
    let mut body = Vec::new();
    encode_row_body(&mut body, table, row.fields.len(), &key, |out, field| {
        let raw = row
            .fields
            .iter()
            .find(|v| v.field_id == field.field_id)
            .ok_or_else(|| DigestError::new("row field missing"))?;
        encode_typed_value_into(out, field.spec(), &raw.value_json)
    })?;
    row_digest_frame(
        schema_hash,
        &row_identity_from_key(table, &key)?,
        &body,
        server_version,
        write,
    )
}

/// Computes identity and digest together for an already decoded, duplicate-free
/// wire row. Nested JSON strings still require strict RFC 8785 validation.
pub fn row_digest_from_value(
    schema_hash: SchemaHash,
    table: &CanonicalTable,
    primary_key: &Value,
    row: &Value,
    server_version: &str,
) -> Result<(RowIdentity, Sha256Digest), DigestError> {
    let mut hash = Sha256::new();
    let identity = row_digest_value(
        schema_hash,
        table,
        primary_key,
        row,
        server_version,
        |part| hash.update(part),
    )?;
    Ok((identity, Sha256Digest::from_bytes(hash.finalize().into())))
}

fn row_digest_value(
    schema_hash: SchemaHash,
    table: &CanonicalTable,
    primary_key: &Value,
    row: &Value,
    server_version: &str,
    write: impl FnMut(&[u8]),
) -> Result<RowIdentity, DigestError> {
    let fields = row
        .as_object()
        .ok_or_else(|| DigestError::new("row is not a JSON object"))?;
    let mut scratch = RowDigestScratch::default();
    let identity = scratch.encode(
        table,
        primary_key,
        server_version,
        fields.len(),
        |out, field| {
            let value = fields
                .get(&field.field_id)
                .ok_or_else(|| DigestError::new("row field missing"))?;
            encode_typed_value_ref_into(out, field.spec(), value)
        },
    )?;
    row_digest_frame(schema_hash, &identity, &scratch.body, server_version, write)?;
    Ok(identity)
}

#[cfg(test)]
fn row_digest_value_preimage(
    schema_hash: SchemaHash,
    table: &CanonicalTable,
    primary_key: &Value,
    row: &Value,
    server_version: &str,
) -> Result<(RowIdentity, Vec<u8>), DigestError> {
    let mut bytes = Vec::new();
    let id = row_digest_value(
        schema_hash,
        table,
        primary_key,
        row,
        server_version,
        |part| bytes.extend_from_slice(part),
    )?;
    Ok((id, bytes))
}

/// Normalize nested JSON from storage and hash exactly the bytes installed
/// into the row. Wire verification still rejects noncanonical input.
pub fn normalize_and_digest_row(
    schema_hash: SchemaHash,
    table: &CanonicalTable,
    primary_key: &Value,
    row: &mut Value,
    server_version: &str,
) -> Result<(RowIdentity, Sha256Digest), DigestError> {
    RowDigestScratch::default().normalize_and_digest_row(
        schema_hash,
        table,
        primary_key,
        row,
        server_version,
    )
}

/// Reusable storage for the typed key and length-prefixed row body.
#[derive(Default)]
pub struct RowDigestScratch {
    key: Vec<u8>,
    body: Vec<u8>,
}

impl RowDigestScratch {
    fn encode(
        &mut self,
        table: &CanonicalTable,
        primary_key: &Value,
        server_version: &str,
        count: usize,
        encode: impl FnMut(&mut Vec<u8>, &CanonicalField) -> Result<(), DigestError>,
    ) -> Result<RowIdentity, DigestError> {
        require_nonempty_text(server_version, "server_version")?;
        self.key.clear();
        encode_typed_value_ref_into(&mut self.key, table.primary_key_field().spec(), primary_key)?;
        self.body.clear();
        encode_row_body(&mut self.body, table, count, &self.key, encode)?;
        row_identity_from_key(table, &self.key)
    }

    /// Normalize stored JSON while producing the same typed frame as wire verification.
    pub fn normalize_and_digest_row(
        &mut self,
        schema_hash: SchemaHash,
        table: &CanonicalTable,
        primary_key: &Value,
        row: &mut Value,
        server_version: &str,
    ) -> Result<(RowIdentity, Sha256Digest), DigestError> {
        let fields = row
            .as_object_mut()
            .ok_or_else(|| DigestError::new("row is not a JSON object"))?;
        let identity = self.encode(
            table,
            primary_key,
            server_version,
            fields.len(),
            |out, field| {
                let value = fields
                    .get_mut(&field.field_id)
                    .ok_or_else(|| DigestError::new("row field missing"))?;
                let spec = field.spec();
                if spec.portable_type != PortableType::Json || value.is_null() {
                    return encode_typed_value_ref_into(out, spec, value);
                }
                let canonical = canonicalize_json(decode_json_string(value)?)?;
                out.extend_from_slice(&[spec.portable_type.tag(), 0x01]);
                append_blob(out, &canonical)?;
                *value = Value::String(
                    String::from_utf8(canonical)
                        .map_err(|_| DigestError::new("invalid UTF-8 in canonical JSON"))?,
                );
                Ok(())
            },
        )?;
        let mut hash = Sha256::new();
        row_digest_frame(schema_hash, &identity, &self.body, server_version, |part| {
            hash.update(part)
        })?;
        Ok((identity, Sha256Digest::from_bytes(hash.finalize().into())))
    }
}

fn row_digest_frame(
    schema_hash: SchemaHash,
    identity: &RowIdentity,
    row_body: &[u8],
    server_version: &str,
    mut write: impl FnMut(&[u8]),
) -> Result<(), DigestError> {
    write(ROW_DIGEST_DOMAIN);
    write(schema_hash.as_bytes());
    for part in [identity.as_bytes(), row_body, server_version.as_bytes()] {
        let len = u64::try_from(part.len()).map_err(|_| DigestError::new("blob exceeds u64"))?;
        write(&len.to_be_bytes());
        write(part);
    }
    Ok(())
}

/// Computes the canonical SHA-256 row digest.
pub fn row_digest(
    schema_hash: SchemaHash,
    table: &CanonicalTable,
    row: &CanonicalRow,
    server_version: &str,
) -> Result<Sha256Digest, DigestError> {
    let mut hash = Sha256::new();
    row_digest_canonical(schema_hash, table, row, server_version, |part| {
        hash.update(part)
    })?;
    Ok(Sha256Digest::from_bytes(hash.finalize().into()))
}

/// Returns the exact SHA-256 preimage for one ordered scope digest.
pub fn scope_digest_preimage(
    schema_hash: SchemaHash,
    scope_id: &str,
    entries: &[ScopeDigestEntry],
) -> Result<Vec<u8>, DigestError> {
    require_nonempty_text(scope_id, "scope_id")?;
    let ordered = ordered_scope_entries(entries)?;
    let mut preimage = Vec::with_capacity(
        SCOPE_DIGEST_DOMAIN.len()
            + schema_hash.as_bytes().len()
            + scope_id.len()
            + ordered
                .iter()
                .map(|entry| entry.row_identity.as_bytes().len() + 40)
                .sum::<usize>()
            + 16,
    );
    preimage.extend_from_slice(SCOPE_DIGEST_DOMAIN);
    preimage.extend_from_slice(schema_hash.as_bytes());
    append_text(&mut preimage, scope_id)?;
    append_u64(
        &mut preimage,
        u64::try_from(ordered.len())
            .map_err(|_| DigestError::new("scope cardinality exceeds u64"))?,
    );
    for entry in ordered {
        append_blob(&mut preimage, entry.row_identity.as_bytes())?;
        preimage.extend_from_slice(entry.row_digest.as_bytes());
    }
    Ok(preimage)
}

/// Computes the standard ordered streaming SHA-256 scope digest.
pub fn scope_digest(
    schema_hash: SchemaHash,
    scope_id: &str,
    entries: &[ScopeDigestEntry],
) -> Result<Sha256Digest, DigestError> {
    let preimage = scope_digest_preimage(schema_hash, scope_id, entries)?;
    let mut hasher = Sha256::new();
    hasher.update(preimage);
    let digest = hasher.finalize();
    let mut bytes = [0_u8; 32];
    bytes.copy_from_slice(&digest);
    Ok(Sha256Digest::from_bytes(bytes))
}

/// Streams a canonical scope digest in ascending unsigned-byte row_identity
/// order without allocating the full scope preimage in memory.
pub struct ScopeDigestWriter {
    hasher: Sha256,
    expected_cardinality: u64,
    pushed: u64,
    last_identity: Option<Vec<u8>>,
}

impl ScopeDigestWriter {
    /// Initializes a streaming scope digest for the exact expected cardinality.
    pub fn new(
        schema_hash: SchemaHash,
        scope_id: &str,
        cardinality: u64,
    ) -> Result<Self, DigestError> {
        require_nonempty_text(scope_id, "scope_id")?;
        let mut header = Vec::with_capacity(
            SCOPE_DIGEST_DOMAIN.len() + schema_hash.as_bytes().len() + scope_id.len() + 16,
        );
        header.extend_from_slice(SCOPE_DIGEST_DOMAIN);
        header.extend_from_slice(schema_hash.as_bytes());
        append_text(&mut header, scope_id)?;
        append_u64(&mut header, cardinality);
        let mut hasher = Sha256::new();
        hasher.update(&header);
        Ok(Self {
            hasher,
            expected_cardinality: cardinality,
            pushed: 0,
            last_identity: None,
        })
    }

    /// Feeds the next row identity and 32-byte row digest in strict ascending byte order.
    pub fn push(
        &mut self,
        row_identity: &[u8],
        row_digest: Sha256Digest,
    ) -> Result<(), DigestError> {
        if row_identity.is_empty() {
            return Err(DigestError::new("row identity is empty"));
        }
        if let Some(previous) = self.last_identity.as_deref() {
            if row_identity <= previous {
                return Err(DigestError::new(
                    "streaming scope digest received duplicate or out-of-order row identity",
                ));
            }
        }
        if self.pushed >= self.expected_cardinality {
            return Err(DigestError::new(
                "streaming scope digest exceeded declared cardinality",
            ));
        }
        let len =
            u64::try_from(row_identity.len()).map_err(|_| DigestError::new("blob exceeds u64"))?;
        self.hasher.update(len.to_be_bytes());
        self.hasher.update(row_identity);
        self.hasher.update(row_digest.as_bytes());
        let previous = self.last_identity.get_or_insert_with(Vec::new);
        previous.clear();
        previous.extend_from_slice(row_identity);
        self.pushed += 1;
        Ok(())
    }

    /// Finalizes the scope digest after verifying exact declared cardinality.
    pub fn finish(self) -> Result<Sha256Digest, DigestError> {
        if self.pushed != self.expected_cardinality {
            return Err(DigestError::new(
                "streaming scope digest cardinality does not match declared count",
            ));
        }
        let digest = self.hasher.finalize();
        let mut bytes = [0_u8; 32];
        bytes.copy_from_slice(&digest);
        Ok(Sha256Digest::from_bytes(bytes))
    }
}

fn encode_row_body(
    body: &mut Vec<u8>,
    table: &CanonicalTable,
    count: usize,
    key: &[u8],
    mut encode: impl FnMut(&mut Vec<u8>, &CanonicalField) -> Result<(), DigestError>,
) -> Result<(), DigestError> {
    // Both input representations guarantee unique names. Equal cardinality and
    // a successful lookup for every manifest field also exclude extra fields.
    if count != table.fields.len() {
        return Err(DigestError::new("row field count does not match table"));
    }
    let field_count =
        u32::try_from(count).map_err(|_| DigestError::new("row field count exceeds u32"))?;
    append_u32(body, field_count);
    for field in &table.fields {
        append_text(body, &field.field_id)?;
        let start = body.len();
        encode(body, field).map_err(|error| {
            DigestError::new(format!("encode row field {:?}: {error}", field.field_id))
        })?;
        if field.field_id == table.primary_key_field_id && &body[start..] != key {
            return Err(DigestError::new(
                "row primary key does not match separate primary key",
            ));
        }
    }
    Ok(())
}

fn ordered_scope_entries(
    entries: &[ScopeDigestEntry],
) -> Result<Vec<&ScopeDigestEntry>, DigestError> {
    let mut ordered = entries.iter().collect::<Vec<_>>();
    ordered.sort_by(|left, right| {
        left.row_identity
            .as_bytes()
            .cmp(right.row_identity.as_bytes())
    });
    for pair in ordered.windows(2) {
        if pair[0].row_identity == pair[1].row_identity {
            return Err(DigestError::new("scope contains a duplicate row identity"));
        }
    }
    Ok(ordered)
}

fn typed_payload(out: &mut Vec<u8>, spec: &FieldSpec, input: &Value) -> Result<(), DigestError> {
    match spec.portable_type {
        PortableType::String => {
            let value = decode_json_string(input)?;
            append_blob(out, value.as_bytes())
        }
        PortableType::Int => {
            let value = input
                .as_i64()
                .and_then(|v| i32::try_from(v).ok())
                .ok_or_else(|| DigestError::new("int wire value is outside int32"))?;
            out.extend_from_slice(&value.to_be_bytes());
            Ok(())
        }
        PortableType::Int64 => {
            let value = decode_json_string(input)?;
            if !is_canonical_integer(value) {
                return Err(DigestError::new("int64 wire value is not canonical"));
            }
            let value = value
                .parse::<i64>()
                .map_err(|_| DigestError::new("int64 wire value is outside int64"))?;
            out.extend_from_slice(&value.to_be_bytes());
            Ok(())
        }
        PortableType::Decimal => {
            let value = decode_json_string(input)?;
            if !is_canonical_decimal(value) {
                return Err(DigestError::new("decimal wire value is not canonical"));
            }
            validate_decimal_bounds(
                value,
                spec.precision.expect("decimal FieldSpec has precision"),
                spec.scale.expect("decimal FieldSpec has scale"),
            )?;
            append_blob(out, value.as_bytes())
        }
        PortableType::Float => {
            let number = input
                .as_f64()
                .filter(|n| n.is_finite())
                .ok_or_else(|| DigestError::new("float wire value is not finite binary64"))?;
            let bits = if number == 0.0 { 0.0 } else { number }.to_bits();
            out.extend_from_slice(&bits.to_be_bytes());
            Ok(())
        }
        PortableType::Boolean => match input.as_bool() {
            Some(value) => {
                out.push(u8::from(value));
                Ok(())
            }
            _ => Err(DigestError::new("boolean wire value is not true or false")),
        },
        PortableType::Datetime => {
            let value = decode_json_string(input)?;
            validate_datetime(value)?;
            append_blob(out, value.as_bytes())
        }
        PortableType::Date => {
            let value = decode_json_string(input)?;
            validate_date(value)?;
            append_blob(out, value.as_bytes())
        }
        PortableType::Time => {
            let value = decode_json_string(input)?;
            validate_time(value)?;
            append_blob(out, value.as_bytes())
        }
        PortableType::Json => {
            let value = decode_json_string(input)?;
            let canonical = canonicalize_json(value)?;
            if canonical != value.as_bytes() {
                return Err(DigestError::new("nested JSON wire value is not canonical"));
            }
            append_blob(out, &canonical)
        }
        PortableType::Bytes => {
            let value = decode_json_string(input)?;
            let decoded = decode_base64url(value)?;
            append_blob(out, &decoded)
        }
    }
}

fn decode_json_string(value: &Value) -> Result<&str, DigestError> {
    value
        .as_str()
        .ok_or_else(|| DigestError::new("wire value is not a JSON string"))
}

fn canonicalize_json(value: &str) -> Result<Vec<u8>, DigestError> {
    let parsed = parse_json_value(value, true)?;
    serde_json_canonicalizer::to_vec(&parsed)
        .map_err(|error| DigestError::new(format!("canonicalize RFC 8785 JSON: {error}")))
}

fn parse_json_value(raw_json: &str, i_json: bool) -> Result<Value, DigestError> {
    if raw_json.is_empty() {
        return Err(DigestError::new("JSON value is empty"));
    }
    let mut deserializer = serde_json::Deserializer::from_str(raw_json);
    let value = crate::contract::deserialize_strict_json_value(&mut deserializer)
        .map_err(|error| DigestError::new(format!("decode JSON value: {error}")))?;
    deserializer
        .end()
        .map_err(|error| DigestError::new(format!("decode trailing JSON: {error}")))?;
    if i_json {
        let mut values_and_names = 0;
        validate_i_json(&value, 0, &mut values_and_names)?;
    }
    Ok(value)
}

fn validate_i_json(
    value: &Value,
    depth: usize,
    values_and_names: &mut usize,
) -> Result<(), DigestError> {
    *values_and_names += 1;
    if *values_and_names > MAX_JSON_VALUES_AND_NAMES {
        return Err(DigestError::new(
            "JSON exceeds the value and member name limit",
        ));
    }

    match value {
        Value::Null | Value::Bool(_) => Ok(()),
        Value::Number(number) => {
            let number = number
                .as_f64()
                .filter(|n| n.is_finite())
                .ok_or_else(|| DigestError::new("JSON number is outside finite binary64"))?;
            if number.fract() == 0.0 && number.abs() > MAX_SAFE_JSON_INTEGER {
                return Err(DigestError::new("JSON integer is outside the safe range"));
            }
            Ok(())
        }
        Value::String(value) => validate_i_json_string(value),
        Value::Array(values) => {
            if depth >= MAX_JSON_DEPTH {
                return Err(DigestError::new("JSON exceeds the nesting limit"));
            }
            for value in values {
                validate_i_json(value, depth + 1, values_and_names)?;
            }
            Ok(())
        }
        Value::Object(entries) => {
            if depth >= MAX_JSON_DEPTH {
                return Err(DigestError::new("JSON exceeds the nesting limit"));
            }
            for (name, value) in entries {
                *values_and_names += 1;
                validate_i_json_string(name)?;
                validate_i_json(value, depth + 1, values_and_names)?;
            }
            Ok(())
        }
    }
}

fn validate_i_json_string(value: &str) -> Result<(), DigestError> {
    if value.chars().any(is_unicode_noncharacter) {
        return Err(DigestError::new(
            "I-JSON string contains a Unicode noncharacter",
        ));
    }
    Ok(())
}

fn is_unicode_noncharacter(character: char) -> bool {
    matches!(character as u32, 0xfdd0..=0xfdef)
        || matches!(character as u32 & 0xffff, 0xfffe | 0xffff)
}

fn is_canonical_integer(value: &str) -> bool {
    if value == "0" {
        return true;
    }
    let digits = value.strip_prefix('-').unwrap_or(value);
    !digits.is_empty()
        && digits.as_bytes()[0] != b'0'
        && digits.bytes().all(|byte| byte.is_ascii_digit())
        && !(value.starts_with('-') && digits == "0")
}

fn is_canonical_decimal(value: &str) -> bool {
    if value == "0" {
        return true;
    }
    let unsigned = value.strip_prefix('-').unwrap_or(value);
    let (integer, fraction) = match unsigned.split_once('.') {
        Some((integer, fraction)) => (integer, Some(fraction)),
        None => (unsigned, None),
    };
    if integer.is_empty() || !integer.bytes().all(|byte| byte.is_ascii_digit()) {
        return false;
    }
    match fraction {
        None => integer.as_bytes()[0] != b'0',
        Some(fraction) => {
            !fraction.is_empty()
                && fraction.bytes().all(|byte| byte.is_ascii_digit())
                && fraction.as_bytes().last() != Some(&b'0')
                && (integer == "0" || integer.as_bytes()[0] != b'0')
        }
    }
}

fn validate_decimal_bounds(value: &str, precision: u32, scale: u32) -> Result<(), DigestError> {
    let unsigned = value.strip_prefix('-').unwrap_or(value);
    let (integer, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    let integer_digits = integer.trim_start_matches('0').len() as u32;
    let fraction_digits = fraction.len() as u32;
    if integer_digits > precision - scale
        || fraction_digits > scale
        || integer_digits + fraction_digits > precision
    {
        return Err(DigestError::new(
            "decimal wire value exceeds declared precision or scale",
        ));
    }
    Ok(())
}

fn validate_datetime(value: &str) -> Result<(), DigestError> {
    if value.len() != 27 || value.as_bytes()[10] != b'T' || value.as_bytes()[26] != b'Z' {
        return Err(DigestError::new(
            "datetime wire value has an invalid format",
        ));
    }
    validate_date(&value[..10])?;
    validate_time(&value[11..26])
}

fn validate_date(value: &str) -> Result<(), DigestError> {
    if value.len() != 10
        || value.as_bytes()[4] != b'-'
        || value.as_bytes()[7] != b'-'
        || !value
            .bytes()
            .enumerate()
            .filter(|(index, _)| !matches!(index, 4 | 7))
            .all(|(_, byte)| byte.is_ascii_digit())
    {
        return Err(DigestError::new("date wire value has an invalid format"));
    }
    let year = value[..4]
        .parse::<i32>()
        .map_err(|_| DigestError::new("date wire value is invalid"))?;
    let month = value[5..7]
        .parse::<u32>()
        .map_err(|_| DigestError::new("date wire value is invalid"))?;
    let day = value[8..10]
        .parse::<u32>()
        .map_err(|_| DigestError::new("date wire value is invalid"))?;
    if NaiveDate::from_ymd_opt(year, month, day).is_none() {
        return Err(DigestError::new("date wire value is invalid"));
    }
    Ok(())
}

fn validate_time(value: &str) -> Result<(), DigestError> {
    if value.len() != 15
        || value.as_bytes()[2] != b':'
        || value.as_bytes()[5] != b':'
        || value.as_bytes()[8] != b'.'
        || !value
            .bytes()
            .enumerate()
            .filter(|(index, _)| !matches!(index, 2 | 5 | 8))
            .all(|(_, byte)| byte.is_ascii_digit())
    {
        return Err(DigestError::new("time wire value has an invalid format"));
    }
    let hours = value[..2]
        .parse::<u8>()
        .map_err(|_| DigestError::new("time wire value is invalid"))?;
    let minutes = value[3..5]
        .parse::<u8>()
        .map_err(|_| DigestError::new("time wire value is invalid"))?;
    let seconds = value[6..8]
        .parse::<u8>()
        .map_err(|_| DigestError::new("time wire value is invalid"))?;
    if hours > 23 || minutes > 59 || seconds > 59 {
        return Err(DigestError::new("time wire value is invalid"));
    }
    Ok(())
}

fn decode_base64url(value: &str) -> Result<Vec<u8>, DigestError> {
    let input = value.as_bytes();
    if input.len() % 4 == 1 {
        return Err(DigestError::new(
            "bytes wire value is not canonical base64url",
        ));
    }
    let mut output = Vec::with_capacity(input.len() / 4 * 3 + 2);
    let complete = input.len() / 4 * 4;
    for chunk in input[..complete].as_chunks::<4>().0 {
        let a = base64url_value(chunk[0])?;
        let b = base64url_value(chunk[1])?;
        let c = base64url_value(chunk[2])?;
        let d = base64url_value(chunk[3])?;
        output.push((a << 2) | (b >> 4));
        output.push((b << 4) | (c >> 2));
        output.push((c << 6) | d);
    }
    match input.len() - complete {
        0 => {}
        2 => {
            let a = base64url_value(input[complete])?;
            let b = base64url_value(input[complete + 1])?;
            if b & 0x0f != 0 {
                return Err(DigestError::new(
                    "bytes wire value is not canonical base64url",
                ));
            }
            output.push((a << 2) | (b >> 4));
        }
        3 => {
            let a = base64url_value(input[complete])?;
            let b = base64url_value(input[complete + 1])?;
            let c = base64url_value(input[complete + 2])?;
            if c & 0x03 != 0 {
                return Err(DigestError::new(
                    "bytes wire value is not canonical base64url",
                ));
            }
            output.push((a << 2) | (b >> 4));
            output.push((b << 4) | (c >> 2));
        }
        _ => unreachable!("base64url remainder is in 0..4"),
    }
    Ok(output)
}

fn base64url_value(value: u8) -> Result<u8, DigestError> {
    match value {
        b'A'..=b'Z' => Ok(value - b'A'),
        b'a'..=b'z' => Ok(value - b'a' + 26),
        b'0'..=b'9' => Ok(value - b'0' + 52),
        b'-' => Ok(62),
        b'_' => Ok(63),
        _ => Err(DigestError::new(
            "bytes wire value is not canonical base64url",
        )),
    }
}

fn validate_row_identity(identity: &[u8]) -> Result<(), DigestError> {
    let mut position = 0;
    if !consume_exact(identity, &mut position, ROW_ID_DOMAIN) {
        return Err(DigestError::new("row identity has an invalid domain"));
    }
    consume_nonempty_text(identity, &mut position, "table_id")?;
    consume_nonempty_text(identity, &mut position, "primary_key_field_id")?;
    let tag = *identity
        .get(position)
        .ok_or_else(|| DigestError::new("row identity primary key is truncated"))?;
    position += 1;
    let presence = *identity
        .get(position)
        .ok_or_else(|| DigestError::new("row identity primary key is truncated"))?;
    position += 1;
    if presence != 0x01 {
        return Err(DigestError::new(
            "row identity primary key has invalid presence",
        ));
    }
    match tag {
        0x01 => {
            let text = consume_blob(identity, &mut position, "primary key")?;
            std::str::from_utf8(text)
                .map_err(|_| DigestError::new("row identity primary key is not valid UTF-8"))?;
        }
        0x02 => consume_fixed(identity, &mut position, 4, "int primary key")?,
        0x03 => consume_fixed(identity, &mut position, 8, "int64 primary key")?,
        _ => {
            return Err(DigestError::new(
                "row identity primary key has an invalid type tag",
            ))
        }
    }
    if position != identity.len() {
        return Err(DigestError::new("row identity has trailing bytes"));
    }
    Ok(())
}

fn consume_exact(input: &[u8], position: &mut usize, expected: &[u8]) -> bool {
    match input.get(*position..position.saturating_add(expected.len())) {
        Some(actual) if actual == expected => {
            *position += expected.len();
            true
        }
        _ => false,
    }
}

fn consume_nonempty_text(
    input: &[u8],
    position: &mut usize,
    name: &str,
) -> Result<(), DigestError> {
    let text = consume_blob(input, position, name)?;
    if text.is_empty() {
        return Err(DigestError::new(format!("row identity {name} is empty")));
    }
    std::str::from_utf8(text)
        .map_err(|_| DigestError::new(format!("row identity {name} is not valid UTF-8")))?;
    Ok(())
}

fn consume_blob<'a>(
    input: &'a [u8],
    position: &mut usize,
    name: &str,
) -> Result<&'a [u8], DigestError> {
    let length_bytes = input
        .get(*position..position.saturating_add(8))
        .ok_or_else(|| DigestError::new(format!("row identity {name} length is truncated")))?;
    let length = u64::from_be_bytes(length_bytes.try_into().expect("slice length is eight"));
    *position += 8;
    let available = input.len() - *position;
    if length > u64::try_from(available).expect("usize fits u64 on supported targets") {
        return Err(DigestError::new(format!(
            "row identity {name} length exceeds available bytes"
        )));
    }
    let length = usize::try_from(length).expect("validated length fits usize");
    let end = *position + length;
    let payload = &input[*position..end];
    *position = end;
    Ok(payload)
}

fn consume_fixed(
    input: &[u8],
    position: &mut usize,
    length: usize,
    name: &str,
) -> Result<(), DigestError> {
    if input.len().saturating_sub(*position) < length {
        return Err(DigestError::new(format!(
            "row identity {name} payload is truncated"
        )));
    }
    *position += length;
    Ok(())
}

fn require_nonempty_text(value: &str, name: &str) -> Result<(), DigestError> {
    if value.is_empty() {
        return Err(DigestError::new(format!("{name} is empty")));
    }
    Ok(())
}

fn append_u32(output: &mut Vec<u8>, value: u32) {
    output.extend_from_slice(&value.to_be_bytes());
}

fn append_u64(output: &mut Vec<u8>, value: u64) {
    output.extend_from_slice(&value.to_be_bytes());
}

fn append_blob(output: &mut Vec<u8>, value: &[u8]) -> Result<(), DigestError> {
    let length = u64::try_from(value.len()).map_err(|_| DigestError::new("blob exceeds u64"))?;
    append_u64(output, length);
    output.extend_from_slice(value);
    Ok(())
}

fn append_text(output: &mut Vec<u8>, value: &str) -> Result<(), DigestError> {
    append_blob(output, value.as_bytes())
}

#[cfg(test)]
fn sha256_digest(input: &[u8]) -> Sha256Digest {
    let digest = Sha256::digest(input);
    let mut bytes = [0_u8; 32];
    bytes.copy_from_slice(&digest);
    Sha256Digest::from_bytes(bytes)
}

fn decode_lower_sha256(value: &str) -> Result<[u8; 32], DigestError> {
    if value.len() != SHA256_HEX_LENGTH {
        return Err(DigestError::new("digest must contain 64 characters"));
    }
    let bytes = decode_lower_hex(value)?;
    let mut digest = [0_u8; 32];
    digest.copy_from_slice(&bytes);
    Ok(digest)
}

fn decode_lower_hex(value: &str) -> Result<Vec<u8>, DigestError> {
    if !value.len().is_multiple_of(2) {
        return Err(DigestError::new("hexadecimal value has odd length"));
    }
    let mut output = Vec::with_capacity(value.len() / 2);
    for pair in value.as_bytes().as_chunks::<2>().0 {
        let high = lower_hex_value(pair[0])?;
        let low = lower_hex_value(pair[1])?;
        output.push(high << 4 | low);
    }
    Ok(output)
}

fn lower_hex_value(value: u8) -> Result<u8, DigestError> {
    match value {
        b'0'..=b'9' => Ok(value - b'0'),
        b'a'..=b'f' => Ok(value - b'a' + 10),
        _ => Err(DigestError::new("value is not lowercase hexadecimal")),
    }
}

fn encode_lower_hex(value: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(value.len() * 2);
    for byte in value {
        output.push(HEX[usize::from(byte >> 4)] as char);
        output.push(HEX[usize::from(byte & 0x0f)] as char);
    }
    output
}

#[cfg(test)]
mod tests {
    use super::*;

    fn conformance_fixture(relative_path: &str) -> Value {
        let path = std::env::var_os("SYNCHRO_REPO_ROOT")
            .map(std::path::PathBuf::from)
            .unwrap_or_else(|| std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../.."))
            .join("conformance")
            .join(relative_path);
        let input = std::fs::read_to_string(&path)
            .unwrap_or_else(|error| panic!("reading {}: {error}", path.display()));
        serde_json::from_str(&input).expect("fixture must be valid JSON")
    }

    fn authored_vectors() -> Vec<Value> {
        let vectors = conformance_fixture("vectors/canonical-v1.json");
        vectors["vectors"]
            .as_array()
            .expect("canonical vectors must be an array")
            .clone()
    }

    fn field_spec(value: &Value) -> FieldSpec {
        let portable_type =
            PortableType::parse(value["type"].as_str().expect("field type must be a string"))
                .expect("authored field type must be portable");
        FieldSpec::new(
            portable_type,
            value["nullable"]
                .as_bool()
                .expect("field nullability must be boolean"),
            value["precision"].as_u64().map(|value| value as u32),
            value["scale"].as_u64().map(|value| value as u32),
        )
        .expect("authored field specification must be valid")
    }

    fn table_from_manifest(manifest_json: &str, table_id: &str) -> CanonicalTable {
        let manifest: Value = serde_json::from_str(manifest_json).expect("manifest must parse");
        let table = manifest["tables"]
            .as_array()
            .expect("manifest tables must be an array")
            .iter()
            .find(|table| table["table_id"] == table_id)
            .expect("manifest table must exist");
        let fields = table["fields"]
            .as_array()
            .expect("manifest fields must be an array")
            .iter()
            .map(|field| {
                CanonicalField::new(
                    field["field_id"]
                        .as_str()
                        .expect("field ID must be a string"),
                    field_spec(field),
                )
            })
            .collect::<Result<Vec<_>, _>>()
            .expect("manifest fields must be valid");
        CanonicalTable::new(
            table["table_id"]
                .as_str()
                .expect("table ID must be a string"),
            table["primary_key_field_id"]
                .as_str()
                .expect("primary key field ID must be a string"),
            fields,
        )
        .expect("manifest table must be valid")
    }

    /// Returns the selected families and requires a valid vector in each, so a
    /// removed family fails its consumer instead of passing with no input.
    fn authored_vectors_of(kinds: &[&str]) -> Vec<Value> {
        let vectors: Vec<Value> = authored_vectors()
            .into_iter()
            .filter(|vector| kinds.iter().any(|kind| vector["kind"] == *kind))
            .collect();
        for kind in kinds {
            assert!(
                vectors
                    .iter()
                    .any(|vector| vector["kind"] == *kind && vector["valid"] == true),
                "{kind} has no valid authored vector"
            );
        }
        vectors
    }

    fn assert_expected_bytes(vector: &Value, bytes: &[u8]) {
        let expected = vector["expected"]["canonical_bytes_hex"]
            .as_str()
            .expect("valid vector requires canonical bytes");
        assert_eq!(encode_lower_hex(bytes), expected, "{}", vector["vector_id"]);
        let expected_hash = vector["expected"]["expected_bytes_sha256"]
            .as_str()
            .expect("valid vector requires canonical byte digest");
        assert_eq!(sha256_digest(bytes).to_lower_hex(), expected_hash);
    }

    #[test]
    fn int_wire_values_require_canonical_int32_numbers() {
        let spec = FieldSpec::new(PortableType::Int, false, None, None).unwrap();
        for raw in [
            "-0",
            "1.0",
            "1e0",
            "1e2",
            "01",
            "+1",
            r#""1""#,
            "2147483648",
            "-2147483649",
            "9223372036854775808",
        ] {
            assert!(encode_typed_value(&spec, raw).is_err(), "accepted {raw}");
        }
        for value in [i32::MIN, -1, 0, 1, i32::MAX] {
            let encoded = encode_typed_value(&spec, &value.to_string()).unwrap();
            assert_eq!(&encoded[2..], &value.to_be_bytes());
        }
    }

    #[test]
    fn typed_values_match_authored_canonical_vectors() {
        for vector in authored_vectors_of(&["typed_value"]) {
            let input = &vector["input"];
            let result = encode_typed_value(
                &field_spec(&input["field_spec"]),
                input["raw_json"]
                    .as_str()
                    .expect("raw JSON must be a string"),
            );
            if vector["valid"].as_bool().expect("valid must be boolean") {
                let encoded = result.expect("valid vector must encode");
                assert_expected_bytes(&vector, &encoded);
                let value = serde_json::from_str(input["raw_json"].as_str().unwrap()).unwrap();
                assert_eq!(
                    encode_typed_value_ref(&field_spec(&input["field_spec"]), &value).unwrap(),
                    encoded
                );
            } else {
                assert!(result.is_err(), "{}", vector["vector_id"]);
            }
        }
    }

    #[test]
    fn row_identity_and_digest_match_authored_canonical_vectors() {
        for vector in authored_vectors_of(&["row_identity", "row_digest"]) {
            let input = &vector["input"];
            let table = table_from_manifest(
                input["manifest_json"]
                    .as_str()
                    .expect("manifest JSON must be a string"),
                input["table_id"]
                    .as_str()
                    .expect("table ID must be a string"),
            );
            let result = if vector["kind"] == "row_identity" {
                row_identity(
                    &table,
                    input["pk_json"].as_str().expect("PK JSON must be a string"),
                )
                .map(|identity| (identity.into_bytes(), None))
            } else {
                let row = CanonicalRow::from_json(
                    input["pk_json"].as_str().expect("PK JSON must be a string"),
                    input["row_json"]
                        .as_str()
                        .expect("row JSON must be a string"),
                );
                row.and_then(|row| {
                    let schema_hash = SchemaHash::from_lower_hex(
                        &serde_json::from_str::<Value>(
                            input["manifest_json"]
                                .as_str()
                                .expect("manifest JSON must be a string"),
                        )
                        .expect("manifest must parse")["schema_hash"]
                            .as_str()
                            .expect("schema hash must be a string"),
                    )?;
                    let preimage = row_digest_preimage(
                        schema_hash,
                        &table,
                        &row,
                        input["server_version"]
                            .as_str()
                            .expect("server version must be a string"),
                    )?;
                    let digest = row_digest(
                        schema_hash,
                        &table,
                        &row,
                        input["server_version"]
                            .as_str()
                            .expect("server version must be a string"),
                    )?;
                    let key = serde_json::from_str(row.primary_key_json()).unwrap();
                    let value = serde_json::from_str(input["row_json"].as_str().unwrap()).unwrap();
                    let version = input["server_version"].as_str().unwrap();
                    let identity = row_identity(&table, row.primary_key_json())?;
                    let (direct_id, direct_preimage) =
                        row_digest_value_preimage(schema_hash, &table, &key, &value, version)
                            .unwrap();
                    assert_eq!(direct_id, identity);
                    assert_eq!(direct_preimage, preimage);
                    assert_eq!(
                        row_digest_from_value(schema_hash, &table, &key, &value, version).unwrap(),
                        (identity, digest)
                    );
                    Ok((preimage, Some(digest)))
                })
            };
            if vector["valid"].as_bool().expect("valid must be boolean") {
                let (bytes, digest) = result.expect("valid vector must encode");
                if vector["kind"] == "row_identity" {
                    let key = serde_json::from_str(input["pk_json"].as_str().unwrap()).unwrap();
                    assert_eq!(
                        row_identity_from_value(&table, &key).unwrap().as_bytes(),
                        bytes
                    );
                }
                assert_expected_bytes(&vector, &bytes);
                if let Some(digest) = digest {
                    assert_eq!(
                        digest.to_lower_hex(),
                        vector["expected"]["expected_sha256"]
                            .as_str()
                            .expect("digest vector requires SHA-256"),
                    );
                }
            } else {
                assert!(result.is_err(), "{}", vector["vector_id"]);
            }
        }
    }

    #[test]
    fn direct_binary64_encoding_matches_frozen_wire_boundaries() {
        let cases = conformance_fixture("protocol/float-wire-boundaries-v1.json");
        let spec = FieldSpec::new(PortableType::Float, false, None, None).unwrap();
        for case in cases["cases"].as_array().unwrap() {
            let value = Value::from(case["source"].as_str().unwrap().parse::<f64>().unwrap());
            assert_eq!(
                encode_typed_value_ref(&spec, &value).unwrap(),
                encode_typed_value(&spec, case["canonical"].as_str().unwrap()).unwrap()
            );
        }
    }

    #[test]
    fn direct_rows_match_serialized_validation_and_framing() {
        let table = CanonicalTable::new(
            "t",
            "id",
            [
                ("z", PortableType::Float, true),
                ("id", PortableType::Int, false),
                ("a", PortableType::Json, false),
            ]
            .into_iter()
            .map(|(name, kind, nullable)| {
                CanonicalField::new(name, FieldSpec::new(kind, nullable, None, None).unwrap())
                    .unwrap()
            })
            .collect(),
        )
        .unwrap();
        let hash = SchemaHash::from_bytes([17; 32]);
        let mut stored =
            serde_json::json!({"id":-1,"z":1e-7,"a":"{ \"z\": [true, null, 1.0], \"a\": 2 }"});
        let key = Value::from(-1);
        let (identity, digest) =
            normalize_and_digest_row(hash, &table, &key, &mut stored, "v").unwrap();
        assert_eq!(stored["a"], r#"{"a":2,"z":[true,null,1]}"#);
        let wire =
            CanonicalRow::from_json("-1", &serde_json_canonicalizer::to_string(&stored).unwrap())
                .unwrap();
        assert_eq!(identity, row_identity(&table, "-1").unwrap());
        assert_eq!(digest, row_digest(hash, &table, &wire, "v").unwrap());
        assert_ne!(digest, row_digest(hash, &table, &wire, "v2").unwrap());
        stored["a"] = Value::from(r#"{"x":1,"x":2}"#);
        assert!(normalize_and_digest_row(hash, &table, &key, &mut stored, "v").is_err());
        for row in [
            serde_json::json!({"id":-1,"z":-0.0,"a":"{}"}),
            serde_json::json!({"id":-1,"z":1e-7,"a":"[true]"}),
            serde_json::json!({"id":-1,"z":null,"a":"{}"}),
            serde_json::json!({"id":0,"z":null,"a":"{}"}),
            serde_json::json!({"id":-1,"z":false,"a":"{}"}),
            serde_json::json!({"id":-1,"z":null,"a":"[ 1 ]"}),
            serde_json::json!({"id":-1,"z":null,"a":"[9007199254740992]"}),
            serde_json::json!({"id":-1,"extra":null,"a":"{}"}),
            serde_json::json!({"id":-1,"a":"{}"}),
        ] {
            let wire =
                CanonicalRow::from_json("-1", &serde_json_canonicalizer::to_string(&row).unwrap())
                    .unwrap();
            let reference = row_digest_preimage(hash, &table, &wire, "v");
            let direct = row_digest_value_preimage(hash, &table, &Value::from(-1), &row, "v");
            assert_eq!(reference.ok(), direct.ok().map(|(_, bytes)| bytes));
        }
    }

    #[test]
    fn scope_digests_match_authored_canonical_vectors() {
        for vector in authored_vectors_of(&["scope_digest"]) {
            let input = &vector["input"];
            let result: Result<(Vec<u8>, Sha256Digest), DigestError> = (|| {
                let schema_hash = SchemaHash::from_lower_hex(
                    input["schema_hash"]
                        .as_str()
                        .expect("schema hash must be a string"),
                )?;
                let entries = input["entries"]
                    .as_array()
                    .expect("entries must be an array")
                    .iter()
                    .map(|entry| {
                        Ok(ScopeDigestEntry::new(
                            RowIdentity::from_lower_hex(
                                entry["row_identity_hex"]
                                    .as_str()
                                    .expect("row identity must be a string"),
                            )?,
                            Sha256Digest::from_lower_hex(
                                entry["row_digest_hex"]
                                    .as_str()
                                    .expect("row digest must be a string"),
                            )?,
                        ))
                    })
                    .collect::<Result<Vec<_>, DigestError>>()?;
                let scope_id = input["scope_id"]
                    .as_str()
                    .expect("scope ID must be a string");
                let preimage = scope_digest_preimage(schema_hash, scope_id, &entries)?;
                let digest = scope_digest(schema_hash, scope_id, &entries)?;
                Ok((preimage, digest))
            })();
            if vector["valid"].as_bool().expect("valid must be boolean") {
                let (preimage, digest) = result.expect("valid vector must encode");
                assert_expected_bytes(&vector, &preimage);
                assert_eq!(
                    digest.to_lower_hex(),
                    vector["expected"]["expected_sha256"]
                        .as_str()
                        .expect("scope digest vector requires SHA-256"),
                );
            } else {
                assert!(result.is_err(), "{}", vector["vector_id"]);
            }
        }
    }

    #[test]
    fn checksum_object_requires_the_exact_wire_shape() {
        let digest = Sha256Digest::from_lower_hex(
            "bed4f60fde120d654081554f43b1a2a561a654f2ef11a8d05f2efea522a5a1e1",
        )
        .expect("authored digest must decode");
        let object = ChecksumObject::new(digest);
        assert_eq!(
            serde_json::to_string(&object).expect("checksum object must serialize"),
            "{\"algorithm\":\"sha256\",\"version\":1,\"encoding\":\"hex\",\"digest\":\"bed4f60fde120d654081554f43b1a2a561a654f2ef11a8d05f2efea522a5a1e1\"}"
        );
        assert_eq!(
            ChecksumObject::from_json(
                "{\"algorithm\":\"sha256\",\"version\":1,\"encoding\":\"hex\",\"digest\":\"bed4f60fde120d654081554f43b1a2a561a654f2ef11a8d05f2efea522a5a1e1\"}"
            )
            .expect("exact checksum object must parse")
            .digest(),
            digest
        );
        for invalid in [
            "{\"algorithm\":\"sha-256\",\"version\":1,\"encoding\":\"hex\",\"digest\":\"bed4f60fde120d654081554f43b1a2a561a654f2ef11a8d05f2efea522a5a1e1\"}",
            "{\"algorithm\":\"sha256\",\"version\":2,\"encoding\":\"hex\",\"digest\":\"bed4f60fde120d654081554f43b1a2a561a654f2ef11a8d05f2efea522a5a1e1\"}",
            "{\"algorithm\":\"sha256\",\"version\":1,\"encoding\":\"base64\",\"digest\":\"bed4f60fde120d654081554f43b1a2a561a654f2ef11a8d05f2efea522a5a1e1\"}",
            "{\"algorithm\":\"sha256\",\"version\":1,\"encoding\":\"hex\",\"digest\":\"BED4F60FDE120D654081554F43B1A2A561A654F2EF11A8D05F2EFEA522A5A1E1\"}",
            "{\"algorithm\":\"sha256\",\"version\":1,\"encoding\":\"hex\",\"digest\":\"00\"}",
            "{\"algorithm\":\"sha256\",\"version\":1,\"encoding\":\"hex\",\"digest\":\"bed4f60fde120d654081554f43b1a2a561a654f2ef11a8d05f2efea522a5a1e1\",\"extra\":true}",
        ] {
            assert!(ChecksumObject::from_json(invalid).is_err());
        }
    }

    #[test]
    fn changing_bound_row_and_scope_inputs_changes_the_digest() {
        let vector = authored_vectors()
            .into_iter()
            .find(|vector| vector["vector_id"] == "VEC-ROW-DIGEST-FULL-ROW-001")
            .expect("full row vector must exist");
        let input = &vector["input"];
        let manifest: Value = serde_json::from_str(
            input["manifest_json"]
                .as_str()
                .expect("manifest JSON must be a string"),
        )
        .expect("manifest must parse");
        let schema_hash = SchemaHash::from_lower_hex(
            manifest["schema_hash"]
                .as_str()
                .expect("schema hash must be a string"),
        )
        .expect("schema hash must decode");
        let table = table_from_manifest(
            input["manifest_json"]
                .as_str()
                .expect("manifest JSON must be a string"),
            "tbl_records",
        );
        let row = CanonicalRow::from_json(
            input["pk_json"].as_str().expect("PK JSON must be a string"),
            input["row_json"]
                .as_str()
                .expect("row JSON must be a string"),
        )
        .expect("full row must parse");
        let original = row_digest(schema_hash, &table, &row, "server-version-001")
            .expect("full row must digest");
        assert_ne!(
            original,
            row_digest(schema_hash, &table, &row, "server-version-002")
                .expect("changed version must digest"),
        );
        assert_ne!(
            original,
            row_digest(
                SchemaHash::from_bytes([0_u8; 32]),
                &table,
                &row,
                "server-version-001"
            )
            .expect("changed schema must digest"),
        );

        let identity = row_identity(&table, row.primary_key_json()).expect("identity must encode");
        let first_scope = scope_digest(
            schema_hash,
            "scope-a",
            &[ScopeDigestEntry::new(identity.clone(), original)],
        )
        .expect("scope must digest");
        assert_ne!(
            first_scope,
            scope_digest(
                schema_hash,
                "scope-b",
                &[ScopeDigestEntry::new(identity.clone(), original)],
            )
            .expect("changed scope ID must digest"),
        );
        assert_ne!(
            first_scope,
            scope_digest(schema_hash, "scope-a", &[]).expect("changed cardinality must digest"),
        );
        assert!(scope_digest(
            schema_hash,
            "scope-a",
            &[
                ScopeDigestEntry::new(identity.clone(), original),
                ScopeDigestEntry::new(identity, original),
            ],
        )
        .is_err(),);
    }

    #[test]
    fn portable_type_names_and_digest_hex_round_trip_exactly() {
        let types = [
            (PortableType::String, "string"),
            (PortableType::Int, "int"),
            (PortableType::Int64, "int64"),
            (PortableType::Decimal, "decimal"),
            (PortableType::Float, "float"),
            (PortableType::Boolean, "boolean"),
            (PortableType::Datetime, "datetime"),
            (PortableType::Date, "date"),
            (PortableType::Time, "time"),
            (PortableType::Json, "json"),
            (PortableType::Bytes, "bytes"),
        ];
        for (portable_type, name) in types {
            assert_eq!(portable_type.as_str(), name);
            assert_eq!(
                PortableType::parse(name).expect("type name must parse"),
                portable_type
            );
        }

        let hex = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";
        let schema_hash = SchemaHash::from_lower_hex(hex).expect("schema hash must decode");
        assert_eq!(schema_hash.to_lower_hex(), hex);
        assert_eq!(
            schema_hash.as_bytes(),
            &std::array::from_fn(|index| index as u8)
        );
    }

    #[test]
    fn i_json_validation_enforces_counts_depth_and_noncharacters() {
        let mut count = 2;
        validate_i_json(&Value::Null, 0, &mut count).expect("one value must be valid");
        assert_eq!(count, 3);

        let mut count = MAX_JSON_VALUES_AND_NAMES - 1;
        validate_i_json(&Value::Null, 0, &mut count).expect("limit must be inclusive");
        assert_eq!(count, MAX_JSON_VALUES_AND_NAMES);
        assert!(validate_i_json(&Value::Null, 0, &mut count).is_err());

        let array = Value::Array(vec![Value::Null]);
        let mut count = 0;
        validate_i_json(&array, MAX_JSON_DEPTH - 1, &mut count)
            .expect("last supported nesting level must be valid");
        let mut count = 0;
        assert!(validate_i_json(&array, MAX_JSON_DEPTH, &mut count).is_err());

        let object = serde_json::json!({"name": [null]});
        let mut count = 0;
        validate_i_json(&object, 0, &mut count).expect("object must be valid I-JSON");
        assert_eq!(count, 4);

        let mut count = 0;
        validate_i_json(&Value::from(MAX_SAFE_JSON_INTEGER), 0, &mut count)
            .expect("largest safe integer must be valid");
        let mut count = 0;
        assert!(validate_i_json(&Value::from(MAX_SAFE_JSON_INTEGER + 1.0), 0, &mut count).is_err());

        let mut nested_array = Value::Null;
        for _ in 0..MAX_JSON_DEPTH {
            nested_array = Value::Array(vec![nested_array]);
        }
        let mut count = 0;
        validate_i_json(&nested_array, 0, &mut count).expect("maximum array depth must be valid");
        nested_array = Value::Array(vec![nested_array]);
        let mut count = 0;
        assert!(validate_i_json(&nested_array, 0, &mut count).is_err());

        let mut nested_object = Value::Null;
        for _ in 0..MAX_JSON_DEPTH {
            nested_object =
                Value::Object(serde_json::Map::from_iter([("name".into(), nested_object)]));
        }
        let mut count = 0;
        validate_i_json(&nested_object, 0, &mut count).expect("maximum object depth must be valid");
        nested_object = Value::Object(serde_json::Map::from_iter([("name".into(), nested_object)]));
        let mut count = 0;
        assert!(validate_i_json(&nested_object, 0, &mut count).is_err());

        let object = serde_json::json!({"name": null});
        let mut count = MAX_JSON_VALUES_AND_NAMES - 3;
        validate_i_json(&object, 0, &mut count).expect("object count limit must be inclusive");
        assert_eq!(count, MAX_JSON_VALUES_AND_NAMES);
        let mut count = MAX_JSON_VALUES_AND_NAMES - 2;
        assert!(validate_i_json(&object, 0, &mut count).is_err());

        for character in ['\u{fdd0}', '\u{fffe}', '\u{1fffe}', '\u{10ffff}'] {
            assert!(validate_i_json_string(&character.to_string()).is_err());
        }
        validate_i_json_string("\u{fdcf}\u{1fffd}").expect("nearby characters are valid");
    }

    #[test]
    fn decimal_validation_covers_canonical_and_declared_boundaries() {
        for valid in ["0", "1", "-1", "0.1", "1.01", "10.01", "-999.99"] {
            assert!(is_canonical_decimal(valid), "{valid}");
        }
        for invalid in ["", "-0", "00", "01", ".1", "1.", "1.0", "1.10", "01.1"] {
            assert!(!is_canonical_decimal(invalid), "{invalid}");
        }

        for valid in ["0", "0.01", "1", "999", "999.99", "-999.99"] {
            validate_decimal_bounds(valid, 5, 2).unwrap_or_else(|error| panic!("{valid}: {error}"));
        }
        for invalid in ["1000", "1000.0", "1.234", "9999.99"] {
            assert!(validate_decimal_bounds(invalid, 5, 2).is_err(), "{invalid}");
        }
    }

    #[test]
    fn temporal_validation_requires_every_separator_and_range() {
        let datetime = "2024-02-29T23:59:58.123456Z";
        validate_datetime(datetime).expect("leap-day datetime must be valid");
        for index in [4, 7, 10, 13, 16, 19, 26] {
            let mut invalid = datetime.as_bytes().to_vec();
            invalid[index] = b'X';
            assert!(validate_datetime(std::str::from_utf8(&invalid).unwrap()).is_err());
        }

        let date = "2024-02-29";
        validate_date(date).expect("leap day must be valid");
        for index in [4, 7] {
            let mut invalid = date.as_bytes().to_vec();
            invalid[index] = b'X';
            assert!(validate_date(std::str::from_utf8(&invalid).unwrap()).is_err());
        }
        for invalid in ["2023-02-29", "2024-00-01", "2024-13-01", "2024-01-00"] {
            assert!(validate_date(invalid).is_err(), "{invalid}");
        }

        let time = "23:59:58.123456";
        validate_time(time).expect("last full second must be valid");
        for index in [2, 5, 8] {
            let mut invalid = time.as_bytes().to_vec();
            invalid[index] = b'X';
            assert!(validate_time(std::str::from_utf8(&invalid).unwrap()).is_err());
        }
        for invalid in ["24:00:00.000000", "00:60:00.000000", "00:00:60.000000"] {
            assert!(validate_time(invalid).is_err(), "{invalid}");
        }
    }

    #[test]
    fn base64url_and_hex_decoders_cover_alphabet_and_quantum_boundaries() {
        let alphabet = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
        for (expected, encoded) in alphabet.iter().copied().enumerate() {
            assert_eq!(base64url_value(encoded).unwrap(), expected as u8);
        }
        for invalid in [b'=', b'+', b'/', b' '] {
            assert!(base64url_value(invalid).is_err());
        }

        for (encoded, expected) in [
            ("", &b""[..]),
            ("AA", &b"\0"[..]),
            ("_w", &[0xff][..]),
            ("AAA", &[0, 0][..]),
            ("__8", &[0xff, 0xff][..]),
            ("AAAA", &[0, 0, 0][..]),
            ("____", &[0xff, 0xff, 0xff][..]),
            ("AQIDBAU", &[1, 2, 3, 4, 5][..]),
            ("Zm9vYmFy", &b"foobar"[..]),
        ] {
            assert_eq!(decode_base64url(encoded).unwrap(), expected, "{encoded}");
        }
        for invalid in ["A", "_x", "__9", "AA=", "AA+"] {
            assert!(decode_base64url(invalid).is_err(), "{invalid}");
        }

        assert_eq!(decode_lower_hex("00abff").unwrap(), [0x00, 0xab, 0xff]);
        assert!(decode_lower_hex("0").is_err());
        assert!(decode_lower_hex("AB").is_err());
    }

    #[test]
    fn row_identity_parser_rejects_wrong_domains_and_truncation() {
        let mut position = 0;
        assert!(consume_exact(b"prefix-rest", &mut position, b"prefix-"));
        assert_eq!(position, 7);
        let mut position = 0;
        assert!(!consume_exact(b"wrong", &mut position, b"right"));
        assert_eq!(position, 0);

        let mut position = 0;
        consume_fixed(&[0, 1], &mut position, 2, "value").expect("exact payload must fit");
        assert_eq!(position, 2);
        let mut position = 0;
        assert!(consume_fixed(&[0], &mut position, 2, "value").is_err());

        let vector = authored_vectors()
            .into_iter()
            .find(|vector| vector["kind"] == "row_identity" && vector["valid"] == true)
            .expect("valid row identity vector must exist");
        let input = &vector["input"];
        let table = table_from_manifest(
            input["manifest_json"].as_str().unwrap(),
            input["table_id"].as_str().unwrap(),
        );
        let identity = row_identity(&table, input["pk_json"].as_str().unwrap()).unwrap();
        assert_eq!(
            identity.to_lower_hex(),
            encode_lower_hex(identity.as_bytes())
        );
        let mut wrong_domain = identity.as_bytes().to_vec();
        wrong_domain[0] ^= 1;
        assert!(RowIdentity::from_bytes(wrong_domain).is_err());
        assert!(
            RowIdentity::from_bytes(&identity.as_bytes()[..identity.as_bytes().len() - 1]).is_err()
        );
    }

    #[test]
    fn scope_digest_writer_matches_batch_scope_digest_and_rejects_out_of_order() {
        let schema_hash = SchemaHash::from_bytes([0xaa; 32]);
        let scope_id = "user:42";
        let mut entries = Vec::new();
        for (table_id, pk_val, byte) in [
            ("notes", "\"a\"", 0x11u8),
            ("notes", "\"b\"", 0x22u8),
            ("tasks", "\"1\"", 0x33u8),
        ] {
            let table = CanonicalTable::new(
                table_id,
                "id",
                vec![CanonicalField::new(
                    "id",
                    FieldSpec::new(PortableType::String, false, None, None).unwrap(),
                )
                .unwrap()],
            )
            .unwrap();
            let id = row_identity(&table, pk_val).unwrap();
            let digest = Sha256Digest::from_bytes([byte; 32]);
            entries.push(ScopeDigestEntry::new(id, digest));
        }

        let batch = scope_digest(schema_hash, scope_id, &entries).unwrap();

        let mut sorted = entries.clone();
        sorted.sort_by(|a, b| a.row_identity.as_bytes().cmp(b.row_identity.as_bytes()));
        let mut writer =
            ScopeDigestWriter::new(schema_hash, scope_id, sorted.len() as u64).unwrap();
        for entry in &sorted {
            writer
                .push(entry.row_identity.as_bytes(), entry.row_digest)
                .unwrap();
        }
        assert_eq!(writer.finish().unwrap(), batch);

        // Rejects duplicate or out-of-order identities
        assert!(ScopeDigestWriter::new(schema_hash, "", 0).is_err());
        let mut invalid = ScopeDigestWriter::new(schema_hash, scope_id, 1).unwrap();
        assert!(invalid.push(&[], sorted[0].row_digest).is_err());
        let mut dup_writer = ScopeDigestWriter::new(schema_hash, scope_id, 2).unwrap();
        dup_writer
            .push(sorted[0].row_identity.as_bytes(), sorted[0].row_digest)
            .unwrap();
        assert!(dup_writer
            .push(sorted[0].row_identity.as_bytes(), sorted[0].row_digest)
            .is_err());

        let mut ooo_writer = ScopeDigestWriter::new(schema_hash, scope_id, 2).unwrap();
        ooo_writer
            .push(sorted[1].row_identity.as_bytes(), sorted[1].row_digest)
            .unwrap();
        assert!(ooo_writer
            .push(sorted[0].row_identity.as_bytes(), sorted[0].row_digest)
            .is_err());

        // Rejects cardinality mismatch (underfeed and overfeed)
        let under_writer = ScopeDigestWriter::new(schema_hash, scope_id, 1).unwrap();
        assert!(under_writer.finish().is_err());

        let mut over_writer = ScopeDigestWriter::new(schema_hash, scope_id, 1).unwrap();
        over_writer
            .push(sorted[0].row_identity.as_bytes(), sorted[0].row_digest)
            .unwrap();
        assert!(over_writer
            .push(sorted[1].row_identity.as_bytes(), sorted[1].row_digest)
            .is_err());

        // Empty scope matches batch scope_digest
        let empty_batch = scope_digest(schema_hash, "empty:scope", &[]).unwrap();
        let empty_writer = ScopeDigestWriter::new(schema_hash, "empty:scope", 0).unwrap();
        assert_eq!(empty_writer.finish().unwrap(), empty_batch);

        // Mixed primary key types (string with non-ASCII + long value, int32 min/max/neg, int64 min/max/neg)
        let str_table = CanonicalTable::new(
            "t_str",
            "id",
            vec![CanonicalField::new(
                "id",
                FieldSpec::new(PortableType::String, false, None, None).unwrap(),
            )
            .unwrap()],
        )
        .unwrap();
        let int_table = CanonicalTable::new(
            "t_int",
            "id",
            vec![CanonicalField::new(
                "id",
                FieldSpec::new(PortableType::Int, false, None, None).unwrap(),
            )
            .unwrap()],
        )
        .unwrap();
        let int64_table = CanonicalTable::new(
            "t_i64",
            "id",
            vec![CanonicalField::new(
                "id",
                FieldSpec::new(PortableType::Int64, false, None, None).unwrap(),
            )
            .unwrap()],
        )
        .unwrap();
        let long_id = format!("\"{}\"", "x".repeat(512));
        let mut mixed_entries = vec![
            ScopeDigestEntry::new(
                row_identity(&str_table, "\"héllo-世界-🚀\"").unwrap(),
                Sha256Digest::from_bytes([0x01; 32]),
            ),
            ScopeDigestEntry::new(
                row_identity(&str_table, &long_id).unwrap(),
                Sha256Digest::from_bytes([0x02; 32]),
            ),
            ScopeDigestEntry::new(
                row_identity(&int_table, "-2147483648").unwrap(),
                Sha256Digest::from_bytes([0x03; 32]),
            ),
            ScopeDigestEntry::new(
                row_identity(&int_table, "-1").unwrap(),
                Sha256Digest::from_bytes([0x04; 32]),
            ),
            ScopeDigestEntry::new(
                row_identity(&int_table, "2147483647").unwrap(),
                Sha256Digest::from_bytes([0x05; 32]),
            ),
            ScopeDigestEntry::new(
                row_identity(&int64_table, "\"-9223372036854775808\"").unwrap(),
                Sha256Digest::from_bytes([0x06; 32]),
            ),
            ScopeDigestEntry::new(
                row_identity(&int64_table, "\"-1\"").unwrap(),
                Sha256Digest::from_bytes([0x07; 32]),
            ),
            ScopeDigestEntry::new(
                row_identity(&int64_table, "\"9223372036854775807\"").unwrap(),
                Sha256Digest::from_bytes([0x08; 32]),
            ),
        ];
        let mixed_batch = scope_digest(schema_hash, "mixed:boundary", &mixed_entries).unwrap();
        mixed_entries.sort_by(|a, b| a.row_identity.as_bytes().cmp(b.row_identity.as_bytes()));
        let mut mixed_writer =
            ScopeDigestWriter::new(schema_hash, "mixed:boundary", mixed_entries.len() as u64)
                .unwrap();
        for entry in &mixed_entries {
            mixed_writer
                .push(entry.row_identity.as_bytes(), entry.row_digest)
                .unwrap();
        }
        assert_eq!(mixed_writer.finish().unwrap(), mixed_batch);
    }
}
