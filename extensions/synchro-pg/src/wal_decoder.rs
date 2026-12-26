use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};
use synchro_core::change::ChangeOperation;

/// pgoutput message types (the first byte of a logical message).
pub const RELATION_MSG: u8 = b'R';
pub const INSERT_MSG: u8 = b'I';
pub const UPDATE_MSG: u8 = b'U';
pub const DELETE_MSG: u8 = b'D';
pub const BEGIN_MSG: u8 = b'B';
pub const COMMIT_MSG: u8 = b'C';
pub const TYPE_MSG: u8 = b'Y';
pub const ORIGIN_MSG: u8 = b'O';
pub const LOGICAL_MSG: u8 = b'M';
pub const TRUNCATE_MSG: u8 = b'T';

pub(crate) const MAX_TRANSACTION_BYTES: usize = 16 * 1024 * 1024;
const MAX_TRANSACTION_RECORDS: usize = 10_000;
const MAX_SPILLED_TRANSACTION_BYTES: usize = 64 * 1024 * 1024;
const MAX_SPILLED_TRANSACTION_RECORDS: usize = 100_000;
const MAX_SPILL_FRAME_BYTES: usize = 32 * 1024 * 1024;

static SPILL_FILE_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Tuple value tags used by pgoutput.
pub const COL_NULL: u8 = b'n';
pub const COL_TEXT: u8 = b't';
pub const COL_BINARY: u8 = b'b';
pub const COL_UNCHANGED: u8 = b'u';

/// A schema-qualified physical relation identity.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct RelationKey {
    pub namespace: String,
    pub name: String,
    pub oid: u32,
}

impl RelationKey {
    pub fn new(namespace: impl Into<String>, name: impl Into<String>, oid: u32) -> Self {
        Self {
            namespace: namespace.into(),
            name: name.into(),
            oid,
        }
    }
}

/// A tuple value. Bytes are retained exactly, including invalid UTF-8.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum TupleValue {
    Null,
    Text(Vec<u8>),
    Binary(Vec<u8>),
    Unchanged,
}

pub type TupleImage = HashMap<String, TupleValue>;

/// Relation layout from a pgoutput Relation message that row decoding uses.
#[derive(Clone)]
pub struct RelationInfo {
    pub relation_name: String,
    pub namespace: String,
    pub relation_oid: u32,
    pub columns: Vec<ColumnInfo>,
}

#[derive(Clone)]
pub struct ColumnInfo {
    pub name: String,
    pub is_key: bool,
}

/// One decoded row-change event. Its ordinal is assigned before filtering.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WalEvent {
    pub operation: ChangeOperation,
    pub relation: RelationKey,
    pub event_ordinal: u64,
    pub before: Option<TupleImage>,
    pub after: Option<TupleImage>,
}

/// A registered TRUNCATE record. Truncate is intentionally not a row operation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WalTruncate {
    pub relation: RelationKey,
    pub event_ordinal: u64,
}

/// One transactional logical message retained in its source order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WalLogicalMessage {
    pub prefix: String,
    pub content: Vec<u8>,
    pub message_lsn: u64,
    /// Row and truncate ordinals below this value precede the message in the
    /// source transaction. Registry activation uses it as its cutover point.
    pub event_boundary: u64,
}

/// One complete, committed source transaction.
#[derive(Debug, Clone, Serialize)]
pub struct WalTransaction {
    pub xid: u32,
    pub final_lsn: u64,
    pub commit_lsn: u64,
    pub end_lsn: u64,
    /// PostgreSQL commit timestamp in microseconds since 2000-01-01 UTC.
    pub commit_timestamp: i64,
    pub events: Vec<WalEvent>,
    pub truncates: Vec<WalTruncate>,
    pub messages: Vec<WalLogicalMessage>,
}

type DecodedTransactionRecords = (Vec<WalEvent>, Vec<WalTruncate>, Vec<WalLogicalMessage>);

enum SpillRecord {
    Event(WalEvent),
    Truncate(WalTruncate),
    Message(WalLogicalMessage),
}

// Each private frame starts with a pgoutput tag. Integers use network byte
// order, names and tuple bytes use u32 lengths, and images use u16 counts.
fn malformed_spill() -> DecodeError {
    DecodeError::SpillIo("invalid WAL spill frame".to_string())
}

#[derive(Default)]
struct SpillFrame(Vec<u8>);

impl SpillFrame {
    fn put(&mut self, bytes: &[u8]) -> Result<(), DecodeError> {
        if bytes.len() > MAX_SPILL_FRAME_BYTES - self.0.len() {
            return Err(DecodeError::SpillFrameLimitExceeded);
        }
        self.0.extend_from_slice(bytes);
        Ok(())
    }

    fn blob(&mut self, bytes: &[u8]) -> Result<(), DecodeError> {
        let len = u32::try_from(bytes.len()).map_err(|_| malformed_spill())?;
        self.put(&len.to_be_bytes())?;
        self.put(bytes)
    }

    fn relation(&mut self, key: &RelationKey, ordinal: u64) -> Result<(), DecodeError> {
        self.put(&ordinal.to_be_bytes())?;
        self.put(&key.oid.to_be_bytes())?;
        self.blob(key.namespace.as_bytes())?;
        self.blob(key.name.as_bytes())
    }

    fn image(&mut self, image: &Option<TupleImage>) -> Result<(), DecodeError> {
        let Some(image) = image else {
            return self.put(&[0]);
        };
        self.put(&[1])?;
        let count = u16::try_from(image.len()).map_err(|_| malformed_spill())?;
        self.put(&count.to_be_bytes())?;
        for (name, value) in image {
            self.blob(name.as_bytes())?;
            match value {
                TupleValue::Null => self.put(&[COL_NULL])?,
                TupleValue::Unchanged => self.put(&[COL_UNCHANGED])?,
                TupleValue::Text(bytes) => {
                    self.put(&[COL_TEXT])?;
                    self.blob(bytes)?;
                }
                TupleValue::Binary(bytes) => {
                    self.put(&[COL_BINARY])?;
                    self.blob(bytes)?;
                }
            }
        }
        Ok(())
    }

    fn encode(&mut self, record: &SpillRecord) -> Result<&[u8], DecodeError> {
        self.0.clear();
        match record {
            SpillRecord::Event(event) => {
                self.put(&[match event.operation {
                    ChangeOperation::Insert => INSERT_MSG,
                    ChangeOperation::Update => UPDATE_MSG,
                    ChangeOperation::Delete => DELETE_MSG,
                }])?;
                self.relation(&event.relation, event.event_ordinal)?;
                self.image(&event.before)?;
                self.image(&event.after)?;
            }
            SpillRecord::Truncate(truncate) => {
                self.put(&[TRUNCATE_MSG])?;
                self.relation(&truncate.relation, truncate.event_ordinal)?;
            }
            SpillRecord::Message(message) => {
                self.put(&[LOGICAL_MSG])?;
                self.put(&message.message_lsn.to_be_bytes())?;
                self.put(&message.event_boundary.to_be_bytes())?;
                self.blob(message.prefix.as_bytes())?;
                self.blob(&message.content)?;
            }
        }
        Ok(&self.0)
    }
}

impl Cursor<'_> {
    fn spill_name(&mut self) -> Result<String, DecodeError> {
        let name = std::str::from_utf8(self.read_len_bytes()?).map_err(|_| malformed_spill())?;
        if name.contains('\0') {
            return Err(malformed_spill());
        }
        Ok(name.to_owned())
    }

    fn spill_image(&mut self) -> Result<Option<TupleImage>, DecodeError> {
        match self.read_u8()? {
            0 => return Ok(None),
            1 => (),
            _ => return Err(malformed_spill()),
        }
        let count = usize::from(self.read_u16()?);
        // Even a zero-length name needs a length and a value tag.
        if count > self.remaining() / 5 {
            return Err(malformed_spill());
        }
        let mut image = TupleImage::new();
        for _ in 0..count {
            let name = self.spill_name()?;
            let value = self.read_tuple_value()?;
            if image.insert(name, value).is_some() {
                return Err(malformed_spill());
            }
        }
        Ok(Some(image))
    }

    fn spill_record(&mut self) -> Result<SpillRecord, DecodeError> {
        let tag = self.read_u8()?;
        let record = match tag {
            LOGICAL_MSG => SpillRecord::Message(WalLogicalMessage {
                message_lsn: self.read_u64()?,
                event_boundary: self.read_u64()?,
                prefix: self.spill_name()?,
                content: self.read_len_bytes()?.to_vec(),
            }),
            TRUNCATE_MSG | INSERT_MSG | UPDATE_MSG | DELETE_MSG => {
                let event_ordinal = self.read_u64()?;
                let oid = self.read_u32()?;
                let relation = RelationKey::new(self.spill_name()?, self.spill_name()?, oid);
                if tag == TRUNCATE_MSG {
                    SpillRecord::Truncate(WalTruncate {
                        relation,
                        event_ordinal,
                    })
                } else {
                    let before = self.spill_image()?;
                    let after = self.spill_image()?;
                    let operation = match (tag, before.is_some(), after.is_some()) {
                        (INSERT_MSG, false, true) => ChangeOperation::Insert,
                        (UPDATE_MSG, _, true) => ChangeOperation::Update,
                        (DELETE_MSG, true, false) => ChangeOperation::Delete,
                        _ => return Err(malformed_spill()),
                    };
                    SpillRecord::Event(WalEvent {
                        operation,
                        relation,
                        event_ordinal,
                        before,
                        after,
                    })
                }
            }
            _ => return Err(malformed_spill()),
        };
        self.finish()?;
        Ok(record)
    }
}

struct SpillLog {
    frame: SpillFrame,
    writer: BufWriter<File>,
    record_count: usize,
    framed_bytes: usize,
    write_time: std::time::Duration,
}

impl SpillLog {
    fn create() -> Result<Self, DecodeError> {
        let dir = std::env::temp_dir();
        let pid = std::process::id();
        for _ in 0..32 {
            let seq = SPILL_FILE_COUNTER.fetch_add(1, Ordering::Relaxed);
            let path = dir.join(format!("synchro-wal-spill-{pid}-{seq}.bin"));
            let mut options = OpenOptions::new();
            options.create_new(true).read(true).write(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            match options.open(&path) {
                Ok(file) => {
                    // Fail closed if immediate unlink fails on Unix so captured data cannot orphan on disk.
                    #[cfg(unix)]
                    if let Err(error) = std::fs::remove_file(&path) {
                        drop(file);
                        let _ = std::fs::remove_file(&path);
                        return Err(DecodeError::SpillIo(format!(
                            "unlinking WAL spill file: {error}"
                        )));
                    }
                    return Ok(Self {
                        writer: BufWriter::new(file),
                        frame: SpillFrame::default(),
                        record_count: 0,
                        framed_bytes: 0,
                        write_time: std::time::Duration::ZERO,
                    });
                }
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(error) => {
                    return Err(DecodeError::SpillIo(format!(
                        "creating WAL spill file: {error}"
                    )))
                }
            }
        }
        Err(DecodeError::SpillIo(
            "exhausted unique WAL spill file names".to_string(),
        ))
    }

    fn append(&mut self, record: &SpillRecord) -> Result<(), DecodeError> {
        let started = std::time::Instant::now();
        let payload = self.frame.encode(record)?;
        let total = self
            .framed_bytes
            .checked_add(4 + payload.len())
            .ok_or_else(malformed_spill)?;
        let len = u32::try_from(payload.len())
            .map_err(|_| DecodeError::SpillIo("WAL spill record exceeds u32".to_string()))?;
        self.writer
            .write_all(&len.to_be_bytes())
            .and_then(|()| self.writer.write_all(payload))
            .map_err(|error| DecodeError::SpillIo(format!("writing WAL spill file: {error}")))?;
        self.write_time += started.elapsed();
        self.framed_bytes = total;
        self.record_count += 1;
        Ok(())
    }

    fn try_clone(&mut self) -> Result<Self, DecodeError> {
        self.writer
            .flush()
            .map_err(|error| DecodeError::SpillIo(format!("flushing WAL spill file: {error}")))?;
        let mut cloned = Self::create()?;
        let src = self.writer.get_mut();
        let end_pos = src.stream_position().map_err(|error| {
            DecodeError::SpillIo(format!("positioning WAL spill file: {error}"))
        })?;
        src.seek(SeekFrom::Start(0))
            .map_err(|error| DecodeError::SpillIo(format!("rewinding WAL spill file: {error}")))?;
        let copy_result = std::io::copy(src, &mut cloned.writer);
        let restore_result = src.seek(SeekFrom::Start(end_pos));
        copy_result
            .map_err(|error| DecodeError::SpillIo(format!("cloning WAL spill file: {error}")))?;
        restore_result.map_err(|error| {
            DecodeError::SpillIo(format!("restoring WAL spill position: {error}"))
        })?;
        cloned.record_count = self.record_count;
        cloned.framed_bytes = self.framed_bytes;
        cloned.write_time = self.write_time;
        Ok(cloned)
    }

    fn read_all(mut self) -> Result<DecodedTransactionRecords, DecodeError> {
        self.writer
            .flush()
            .map_err(|error| DecodeError::SpillIo(format!("flushing WAL spill file: {error}")))?;
        let mut file = self
            .writer
            .into_inner()
            .map_err(|error| DecodeError::SpillIo(format!("finishing WAL spill file: {error}")))?;
        file.seek(SeekFrom::Start(0))
            .map_err(|error| DecodeError::SpillIo(format!("rewinding WAL spill file: {error}")))?;
        if file.metadata().map_err(|_| malformed_spill())?.len() != self.framed_bytes as u64 {
            return Err(malformed_spill());
        }
        let mut remaining = self.framed_bytes;
        let mut buf = self.frame.0;
        let mut reader = BufReader::new(file);
        let mut events = Vec::new();
        let mut truncates = Vec::new();
        let mut messages = Vec::new();
        let mut len_buf = [0u8; 4];
        for _ in 0..self.record_count {
            reader.read_exact(&mut len_buf).map_err(|error| {
                DecodeError::SpillIo(format!("reading WAL spill frame: {error}"))
            })?;
            let len = u32::from_be_bytes(len_buf) as usize;
            if len == 0 || len > MAX_SPILL_FRAME_BYTES {
                return Err(DecodeError::SpillIo(
                    "WAL spill frame exceeds maximum bounded size".to_string(),
                ));
            }
            remaining = remaining.checked_sub(4 + len).ok_or_else(malformed_spill)?;
            buf.resize(len, 0);
            reader.read_exact(&mut buf).map_err(|error| {
                DecodeError::SpillIo(format!("reading WAL spill payload: {error}"))
            })?;
            match Cursor::new(&buf)
                .spill_record()
                .map_err(|_| malformed_spill())?
            {
                SpillRecord::Event(event) => events.push(event),
                SpillRecord::Truncate(truncate) => truncates.push(truncate),
                SpillRecord::Message(message) => messages.push(message),
            }
        }
        if remaining != 0 {
            return Err(malformed_spill());
        }
        Ok((events, truncates, messages))
    }
}

enum TransactionStorage {
    InMemory {
        events: Vec<WalEvent>,
        truncates: Vec<WalTruncate>,
        messages: Vec<WalLogicalMessage>,
    },
    Spilled(SpillLog),
}

impl TransactionStorage {
    fn new() -> Self {
        Self::InMemory {
            events: Vec::new(),
            truncates: Vec::new(),
            messages: Vec::new(),
        }
    }

    fn spill_if_in_memory(&mut self) -> Result<(), DecodeError> {
        if matches!(self, Self::Spilled(_)) {
            return Ok(());
        }
        let Self::InMemory {
            events,
            truncates,
            messages,
        } = std::mem::replace(self, Self::new())
        else {
            unreachable!()
        };
        let mut spill = SpillLog::create()?;
        for event in events {
            spill.append(&SpillRecord::Event(event))?;
        }
        for truncate in truncates {
            spill.append(&SpillRecord::Truncate(truncate))?;
        }
        for message in messages {
            spill.append(&SpillRecord::Message(message))?;
        }
        *self = Self::Spilled(spill);
        Ok(())
    }

    fn push_event(&mut self, event: WalEvent) -> Result<(), DecodeError> {
        match self {
            Self::InMemory { events, .. } => {
                events.push(event);
                Ok(())
            }
            Self::Spilled(spill) => spill.append(&SpillRecord::Event(event)),
        }
    }

    fn push_truncate(&mut self, truncate: WalTruncate) -> Result<(), DecodeError> {
        match self {
            Self::InMemory { truncates, .. } => {
                truncates.push(truncate);
                Ok(())
            }
            Self::Spilled(spill) => spill.append(&SpillRecord::Truncate(truncate)),
        }
    }

    fn push_message(&mut self, message: WalLogicalMessage) -> Result<(), DecodeError> {
        match self {
            Self::InMemory { messages, .. } => {
                messages.push(message);
                Ok(())
            }
            Self::Spilled(spill) => spill.append(&SpillRecord::Message(message)),
        }
    }

    #[cfg(test)]
    fn is_spilled(&self) -> bool {
        matches!(self, Self::Spilled(_))
    }

    fn try_clone(&mut self) -> Result<Self, DecodeError> {
        match self {
            Self::InMemory {
                events,
                truncates,
                messages,
            } => Ok(Self::InMemory {
                events: events.clone(),
                truncates: truncates.clone(),
                messages: messages.clone(),
            }),
            Self::Spilled(spill) => Ok(Self::Spilled(spill.try_clone()?)),
        }
    }

    fn into_vecs(self) -> Result<DecodedTransactionRecords, DecodeError> {
        match self {
            Self::InMemory {
                events,
                truncates,
                messages,
            } => Ok((events, truncates, messages)),
            Self::Spilled(spill) => spill.read_all(),
        }
    }
}

struct PendingTransaction {
    xid: u32,
    final_lsn: u64,
    commit_timestamp: i64,
    next_ordinal: u64,
    buffered_bytes: usize,
    buffered_records: usize,
    storage: TransactionStorage,
}

impl PendingTransaction {
    fn try_clone(&mut self) -> Result<Self, DecodeError> {
        Ok(Self {
            xid: self.xid,
            final_lsn: self.final_lsn,
            commit_timestamp: self.commit_timestamp,
            next_ordinal: self.next_ordinal,
            buffered_bytes: self.buffered_bytes,
            buffered_records: self.buffered_records,
            storage: self.storage.try_clone()?,
        })
    }
}

/// Stateful strict decoder for pgoutput protocol version 1.
pub struct WalDecoder {
    relations: HashMap<u32, RelationInfo>,
    transaction: Option<PendingTransaction>,
    failed: bool,
    spill_threshold_bytes: usize,
    spill_threshold_records: usize,
    max_spilled_bytes: usize,
    max_spilled_records: usize,
}

impl Default for WalDecoder {
    fn default() -> Self {
        Self::new()
    }
}

impl WalDecoder {
    pub fn new() -> Self {
        Self {
            relations: HashMap::new(),
            transaction: None,
            failed: false,
            spill_threshold_bytes: MAX_TRANSACTION_BYTES,
            spill_threshold_records: MAX_TRANSACTION_RECORDS,
            max_spilled_bytes: MAX_SPILLED_TRANSACTION_BYTES,
            max_spilled_records: MAX_SPILLED_TRANSACTION_RECORDS,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_spill_limits(
        spill_threshold_bytes: usize,
        spill_threshold_records: usize,
        max_spilled_bytes: usize,
        max_spilled_records: usize,
    ) -> Self {
        Self {
            relations: HashMap::new(),
            transaction: None,
            failed: false,
            spill_threshold_bytes,
            spill_threshold_records,
            max_spilled_bytes,
            max_spilled_records,
        }
    }

    pub(crate) fn try_clone(&mut self) -> Result<Self, DecodeError> {
        let transaction = match self.transaction.as_mut() {
            Some(tx) => Some(tx.try_clone()?),
            None => None,
        };
        Ok(Self {
            relations: self.relations.clone(),
            transaction,
            failed: self.failed,
            spill_threshold_bytes: self.spill_threshold_bytes,
            spill_threshold_records: self.spill_threshold_records,
            max_spilled_bytes: self.max_spilled_bytes,
            max_spilled_records: self.max_spilled_records,
        })
    }

    #[cfg(test)]
    pub(crate) fn is_pending_spilled(&self) -> bool {
        self.transaction
            .as_ref()
            .is_some_and(|tx| tx.storage.is_spilled())
    }

    /// Preload relation metadata from the catalog.
    pub fn preload_relations(&mut self, relations: Vec<(RelationKey, Vec<ColumnInfo>)>) {
        for (key, columns) in relations {
            self.relations.insert(
                key.oid,
                RelationInfo {
                    relation_name: key.name,
                    namespace: key.namespace,
                    relation_oid: key.oid,
                    columns,
                },
            );
        }
    }

    pub(crate) fn pending_spill(&self) -> Option<(usize, usize, u128)> {
        match &self.transaction.as_ref()?.storage {
            TransactionStorage::Spilled(log) => Some((
                log.record_count,
                log.framed_bytes,
                log.write_time.as_micros(),
            )),
            TransactionStorage::InMemory { .. } => None,
        }
    }

    pub(crate) fn pending_commit_timestamp(&self) -> Option<i64> {
        self.transaction
            .as_ref()
            .map(|transaction| transaction.commit_timestamp)
    }

    pub(crate) fn pending_failure_context(&self) -> Option<(u64, i64)> {
        self.transaction
            .as_ref()
            .map(|transaction| (transaction.final_lsn, transaction.commit_timestamp))
    }

    /// Consume one complete pgoutput message.
    ///
    /// A result is non-empty only when COMMIT completes a transaction. Empty
    /// transactions are returned because they are required replay units.
    pub fn feed(&mut self, wal_data: &[u8]) -> Result<Vec<WalTransaction>, DecodeError> {
        if self.failed {
            return Err(DecodeError::InvalidMessage(
                "decoder is poisoned by a prior malformed message".to_string(),
            ));
        }
        let result = self
            .charge_pending_transaction(wal_data)
            .and_then(|()| self.feed_inner(wal_data));
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    fn charge_pending_transaction(&mut self, wal_data: &[u8]) -> Result<(), DecodeError> {
        if wal_data.first() == Some(&COMMIT_MSG) {
            return Ok(());
        }
        let max_bytes = self.max_spilled_bytes;
        let max_records = self.max_spilled_records;
        let spill_bytes = self.spill_threshold_bytes;
        let spill_records = self.spill_threshold_records;
        let Some(transaction) = self.transaction.as_mut() else {
            return Ok(());
        };
        let buffered_bytes = transaction
            .buffered_bytes
            .checked_add(wal_data.len())
            .ok_or(DecodeError::TransactionTooLarge {
                max_bytes,
                max_records,
            })?;
        let retained_records = match wal_data {
            [TRUNCATE_MSG, count @ ..] if count.len() >= 4 => {
                u32::from_be_bytes(count[..4].try_into().unwrap_or([0; 4])) as usize
            }
            _ => 1,
        };
        let buffered_records = transaction
            .buffered_records
            .checked_add(retained_records)
            .ok_or(DecodeError::TransactionTooLarge {
                max_bytes,
                max_records,
            })?;
        if buffered_bytes > max_bytes || buffered_records > max_records {
            return Err(DecodeError::TransactionTooLarge {
                max_bytes,
                max_records,
            });
        }
        if buffered_bytes > spill_bytes || buffered_records > spill_records {
            transaction.storage.spill_if_in_memory()?;
        }
        transaction.buffered_bytes = buffered_bytes;
        transaction.buffered_records = buffered_records;
        Ok(())
    }

    fn feed_inner(&mut self, wal_data: &[u8]) -> Result<Vec<WalTransaction>, DecodeError> {
        let (&tag, data) = wal_data
            .split_first()
            .ok_or_else(|| DecodeError::InvalidMessage("empty logical message".to_string()))?;

        match tag {
            RELATION_MSG => {
                self.handle_relation(data)?;
                Ok(Vec::new())
            }
            BEGIN_MSG => {
                self.handle_begin(data)?;
                Ok(Vec::new())
            }
            COMMIT_MSG => self.handle_commit(data),
            INSERT_MSG => {
                self.handle_insert(data)?;
                Ok(Vec::new())
            }
            UPDATE_MSG => {
                self.handle_update(data)?;
                Ok(Vec::new())
            }
            DELETE_MSG => {
                self.handle_delete(data)?;
                Ok(Vec::new())
            }
            TRUNCATE_MSG => {
                self.handle_truncate(data)?;
                Ok(Vec::new())
            }
            LOGICAL_MSG => {
                self.handle_logical_message(data)?;
                Ok(Vec::new())
            }
            TYPE_MSG => {
                self.handle_type(data)?;
                Ok(Vec::new())
            }
            ORIGIN_MSG => {
                self.handle_origin(data)?;
                Ok(Vec::new())
            }
            _ => Err(DecodeError::InvalidMessage(format!(
                "unknown logical message tag {:?}",
                tag as char
            ))),
        }
    }

    fn handle_begin(&mut self, data: &[u8]) -> Result<(), DecodeError> {
        if self.transaction.is_some() {
            return Err(DecodeError::InvalidMessage(
                "BEGIN encountered inside an open transaction".to_string(),
            ));
        }
        let mut cursor = Cursor::new(data);
        let final_lsn = cursor.read_u64()?;
        let commit_timestamp = cursor.read_i64()?;
        let xid = cursor.read_u32()?;
        cursor.finish()?;
        self.transaction = Some(PendingTransaction {
            xid,
            final_lsn,
            commit_timestamp,
            next_ordinal: 0,
            buffered_bytes: data.len() + 1,
            buffered_records: 0,
            storage: TransactionStorage::new(),
        });
        Ok(())
    }

    fn handle_commit(&mut self, data: &[u8]) -> Result<Vec<WalTransaction>, DecodeError> {
        let pending = self.transaction.take().ok_or_else(|| {
            DecodeError::InvalidMessage("COMMIT encountered without BEGIN".to_string())
        })?;
        let mut cursor = Cursor::new(data);
        let flags = cursor.read_u8()?;
        if flags != 0 {
            return Err(DecodeError::InvalidMessage(
                "COMMIT contains unsupported flags".to_string(),
            ));
        }
        let commit_lsn = cursor.read_u64()?;
        let end_lsn = cursor.read_u64()?;
        let commit_timestamp = cursor.read_i64()?;
        cursor.finish()?;
        if end_lsn < commit_lsn {
            return Err(DecodeError::InvalidMessage(
                "COMMIT end_lsn precedes commit_lsn".to_string(),
            ));
        }
        if pending.final_lsn != commit_lsn {
            return Err(DecodeError::InvalidMessage(
                "BEGIN final_lsn differs from COMMIT commit_lsn".to_string(),
            ));
        }
        if pending.commit_timestamp != commit_timestamp {
            return Err(DecodeError::InvalidMessage(
                "BEGIN and COMMIT timestamps differ".to_string(),
            ));
        }
        let (events, truncates, messages) = pending.storage.into_vecs()?;
        Ok(vec![WalTransaction {
            xid: pending.xid,
            final_lsn: pending.final_lsn,
            commit_lsn,
            end_lsn,
            commit_timestamp,
            events,
            truncates,
            messages,
        }])
    }

    fn handle_relation(&mut self, data: &[u8]) -> Result<(), DecodeError> {
        let mut cursor = Cursor::new(data);
        let relation_oid = cursor.read_u32()?;
        let namespace = cursor.read_string()?;
        let relation_name = cursor.read_string()?;
        // These are the pg_class.relreplident values that pgoutput can send.
        // Key tuples are filtered by column key flags, so the byte is not kept.
        if !matches!(cursor.read_u8()?, b'd' | b'n' | b'f' | b'i') {
            return Err(DecodeError::InvalidMessage(
                "RELATION contains an unsupported replica identity".to_string(),
            ));
        }
        let ncols = cursor.read_u16()? as usize;
        let mut columns = Vec::with_capacity(ncols);
        for _ in 0..ncols {
            let flags = cursor.read_u8()?;
            let name = cursor.read_string()?;
            // Tuple values stay in their text or binary wire form, so the type OID
            // and type modifier are consumed but not kept.
            cursor.read_u32()?;
            cursor.read_i32()?;
            if flags & !1 != 0 {
                return Err(DecodeError::InvalidMessage(
                    "RELATION column contains unsupported flags".to_string(),
                ));
            }
            columns.push(ColumnInfo {
                name,
                is_key: flags & 1 == 1,
            });
        }
        cursor.finish()?;

        // pgoutput resends Relation metadata after a definition change. The new
        // entry applies to later rows. Buffered rows keep their decoded columns.
        self.relations.insert(
            relation_oid,
            RelationInfo {
                relation_name,
                namespace,
                relation_oid,
                columns,
            },
        );
        Ok(())
    }

    fn handle_insert(&mut self, data: &[u8]) -> Result<(), DecodeError> {
        let mut cursor = Cursor::new(data);
        let relation_oid = cursor.read_u32()?;
        let tuple_type = cursor.read_u8()?;
        if tuple_type != b'N' {
            return Err(DecodeError::InvalidMessage(
                "INSERT must contain a new tuple".to_string(),
            ));
        }
        let rel = self.relation(relation_oid)?.clone();
        let after = self.read_tuple(&mut cursor, &rel.columns)?;
        cursor.finish()?;
        self.add_dml(rel, ChangeOperation::Insert, None, Some(after))
    }

    fn handle_update(&mut self, data: &[u8]) -> Result<(), DecodeError> {
        let mut cursor = Cursor::new(data);
        let relation_oid = cursor.read_u32()?;
        let rel = self.relation(relation_oid)?.clone();
        let first_type = cursor.read_u8()?;
        let before = match first_type {
            b'K' => Some(self.read_key_tuple(&mut cursor, &rel)?),
            b'O' => Some(self.read_tuple(&mut cursor, &rel.columns)?),
            b'N' => None,
            _ => {
                return Err(DecodeError::InvalidMessage(
                    "UPDATE contains an invalid tuple kind".to_string(),
                ))
            }
        };
        let new_type = if before.is_some() {
            cursor.read_u8()?
        } else {
            b'N'
        };
        if new_type != b'N' {
            return Err(DecodeError::InvalidMessage(
                "UPDATE must contain a new tuple".to_string(),
            ));
        }
        let after = self.read_tuple(&mut cursor, &rel.columns)?;
        cursor.finish()?;
        self.add_dml(rel, ChangeOperation::Update, before, Some(after))
    }

    fn handle_delete(&mut self, data: &[u8]) -> Result<(), DecodeError> {
        let mut cursor = Cursor::new(data);
        let relation_oid = cursor.read_u32()?;
        let rel = self.relation(relation_oid)?.clone();
        let tuple_type = cursor.read_u8()?;
        if tuple_type != b'K' && tuple_type != b'O' {
            return Err(DecodeError::InvalidMessage(
                "DELETE must contain an old or key tuple".to_string(),
            ));
        }
        let before = match tuple_type {
            b'K' => self.read_key_tuple(&mut cursor, &rel)?,
            b'O' => self.read_tuple(&mut cursor, &rel.columns)?,
            _ => unreachable!(),
        };
        cursor.finish()?;
        self.add_dml(rel, ChangeOperation::Delete, Some(before), None)
    }

    fn handle_truncate(&mut self, data: &[u8]) -> Result<(), DecodeError> {
        let mut cursor = Cursor::new(data);
        let count = cursor.read_u32()? as usize;
        let options = cursor.read_u8()?;
        if options & !3 != 0 {
            return Err(DecodeError::InvalidMessage(
                "TRUNCATE contains unsupported option bits".to_string(),
            ));
        }
        let mut relations = Vec::with_capacity(count);
        for _ in 0..count {
            let oid = cursor.read_u32()?;
            relations.push(self.relation(oid)?.clone());
        }
        cursor.finish()?;
        let transaction = self.transaction.as_mut().ok_or_else(|| {
            DecodeError::InvalidMessage("TRUNCATE encountered without BEGIN".to_string())
        })?;
        for rel in relations {
            let event_ordinal = next_event_ordinal(transaction)?;
            transaction.storage.push_truncate(WalTruncate {
                relation: RelationKey::new(&rel.namespace, &rel.relation_name, rel.relation_oid),
                event_ordinal,
            })?;
        }
        Ok(())
    }

    fn handle_logical_message(&mut self, data: &[u8]) -> Result<(), DecodeError> {
        let mut cursor = Cursor::new(data);
        let flags = cursor.read_u8()?;
        if flags > 1 {
            return Err(DecodeError::InvalidMessage(
                "logical message contains unsupported flags".to_string(),
            ));
        }
        let message_lsn = cursor.read_u64()?;
        let prefix = cursor.read_string()?;
        let content = cursor.read_len_bytes()?.to_vec();
        cursor.finish()?;

        if flags == 0 {
            return Ok(());
        }

        let transaction = self.transaction.as_mut().ok_or_else(|| {
            DecodeError::InvalidMessage("logical message encountered without BEGIN".to_string())
        })?;
        let event_boundary = transaction.next_ordinal;
        transaction.storage.push_message(WalLogicalMessage {
            prefix,
            content,
            message_lsn,
            event_boundary,
        })?;
        Ok(())
    }

    fn handle_type(&self, data: &[u8]) -> Result<(), DecodeError> {
        let mut cursor = Cursor::new(data);
        let _type_oid = cursor.read_u32()?;
        let _namespace = cursor.read_string()?;
        let _name = cursor.read_string()?;
        cursor.finish()
    }

    fn handle_origin(&self, data: &[u8]) -> Result<(), DecodeError> {
        let mut cursor = Cursor::new(data);
        let _origin_lsn = cursor.read_u64()?;
        let _name = cursor.read_string()?;
        cursor.finish()
    }

    fn add_dml(
        &mut self,
        rel: RelationInfo,
        operation: ChangeOperation,
        before: Option<TupleImage>,
        after: Option<TupleImage>,
    ) -> Result<(), DecodeError> {
        let transaction = self.transaction.as_mut().ok_or_else(|| {
            DecodeError::InvalidMessage("row message encountered without BEGIN".to_string())
        })?;
        let ordinal = next_event_ordinal(transaction)?;
        transaction.storage.push_event(WalEvent {
            operation,
            relation: RelationKey::new(&rel.namespace, &rel.relation_name, rel.relation_oid),
            event_ordinal: ordinal,
            before,
            after,
        })?;
        Ok(())
    }

    fn relation(&self, oid: u32) -> Result<&RelationInfo, DecodeError> {
        self.relations.get(&oid).ok_or_else(|| {
            DecodeError::InvalidMessage(format!(
                "unknown relation OID {} for logical row message",
                oid
            ))
        })
    }

    fn read_tuple(
        &self,
        cursor: &mut Cursor<'_>,
        columns: &[ColumnInfo],
    ) -> Result<TupleImage, DecodeError> {
        let ncols = cursor.read_u16()? as usize;
        if ncols != columns.len() {
            return Err(DecodeError::InvalidMessage(format!(
                "tuple contains {} columns but relation has {}",
                ncols,
                columns.len()
            )));
        }
        let mut image = HashMap::with_capacity(ncols);
        for column in columns.iter().take(ncols) {
            let value = cursor.read_tuple_value()?;
            image.insert(column.name.clone(), value);
        }
        Ok(image)
    }

    fn read_key_tuple(
        &self,
        cursor: &mut Cursor<'_>,
        relation: &RelationInfo,
    ) -> Result<TupleImage, DecodeError> {
        // PostgreSQL encodes K tuples with every published column.
        let mut image = self.read_tuple(cursor, &relation.columns)?;
        image.retain(|name, _| {
            relation
                .columns
                .iter()
                .any(|column| column.is_key && column.name == *name)
        });
        Ok(image)
    }
}

fn next_event_ordinal(transaction: &mut PendingTransaction) -> Result<u64, DecodeError> {
    let ordinal = transaction.next_ordinal;
    transaction.next_ordinal = transaction
        .next_ordinal
        .checked_add(1)
        .ok_or_else(|| DecodeError::InvalidMessage("event ordinal overflow".to_string()))?;
    Ok(ordinal)
}

struct Cursor<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn new(data: &'a [u8]) -> Self {
        Self { data, pos: 0 }
    }

    fn remaining(&self) -> usize {
        self.data.len().saturating_sub(self.pos)
    }

    fn read_tuple_value(&mut self) -> Result<TupleValue, DecodeError> {
        let col_type = self.read_u8()?;
        Ok(match col_type {
            COL_NULL => TupleValue::Null,
            COL_UNCHANGED => TupleValue::Unchanged,
            COL_TEXT => TupleValue::Text(self.read_len_bytes()?.to_vec()),
            COL_BINARY => TupleValue::Binary(self.read_len_bytes()?.to_vec()),
            _ => {
                return Err(DecodeError::InvalidMessage(format!(
                    "unknown tuple value tag {:?}",
                    col_type as char
                )))
            }
        })
    }

    fn read_u8(&mut self) -> Result<u8, DecodeError> {
        if self.remaining() < 1 {
            return Err(DecodeError::UnexpectedEof);
        }
        let value = self.data[self.pos];
        self.pos += 1;
        Ok(value)
    }

    fn read_u16(&mut self) -> Result<u16, DecodeError> {
        let bytes = self.read_bytes(2)?;
        Ok(u16::from_be_bytes([bytes[0], bytes[1]]))
    }

    fn read_u32(&mut self) -> Result<u32, DecodeError> {
        let bytes = self.read_bytes(4)?;
        Ok(u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
    }

    fn read_u64(&mut self) -> Result<u64, DecodeError> {
        let bytes = self.read_bytes(8)?;
        Ok(u64::from_be_bytes([
            bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
        ]))
    }

    fn read_i64(&mut self) -> Result<i64, DecodeError> {
        Ok(self.read_u64()? as i64)
    }

    fn read_i32(&mut self) -> Result<i32, DecodeError> {
        Ok(self.read_u32()? as i32)
    }

    fn read_bytes(&mut self, count: usize) -> Result<&'a [u8], DecodeError> {
        if self.remaining() < count {
            return Err(DecodeError::UnexpectedEof);
        }
        let value = &self.data[self.pos..self.pos + count];
        self.pos += count;
        Ok(value)
    }

    fn read_len_bytes(&mut self) -> Result<&'a [u8], DecodeError> {
        let length = self.read_u32()? as usize;
        self.read_bytes(length)
    }

    fn read_string(&mut self) -> Result<String, DecodeError> {
        let start = self.pos;
        while self.pos < self.data.len() && self.data[self.pos] != 0 {
            self.pos += 1;
        }
        if self.pos == self.data.len() {
            return Err(DecodeError::UnexpectedEof);
        }
        let value = std::str::from_utf8(&self.data[start..self.pos])
            .map_err(|_| DecodeError::InvalidMessage("relation string is not UTF-8".to_string()))?
            .to_string();
        self.pos += 1;
        Ok(value)
    }

    fn finish(&self) -> Result<(), DecodeError> {
        if self.remaining() != 0 {
            return Err(DecodeError::InvalidMessage(
                "trailing bytes after logical message".to_string(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug)]
pub enum DecodeError {
    UnexpectedEof,
    InvalidMessage(String),
    TransactionTooLarge {
        max_bytes: usize,
        max_records: usize,
    },
    SpillFrameLimitExceeded,
    SpillIo(String),
}

impl std::fmt::Display for DecodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::UnexpectedEof => write!(f, "unexpected end of WAL data"),
            Self::InvalidMessage(message) => write!(f, "invalid WAL message: {message}"),
            Self::TransactionTooLarge {
                max_bytes,
                max_records,
            } => write!(
                f,
                "WAL transaction exceeds the {max_bytes}-byte or {max_records}-record decode limit"
            ),
            Self::SpillFrameLimitExceeded => write!(
                f,
                "WAL record exceeds the {MAX_SPILL_FRAME_BYTES}-byte spill frame limit"
            ),
            Self::SpillIo(message) => write!(f, "WAL spill storage error: {message}"),
        }
    }
}

impl std::error::Error for DecodeError {}

#[cfg(test)]
mod tests {
    use super::*;

    fn relation(oid: u32, namespace: &str, name: &str, identity: u8) -> Vec<u8> {
        relation_with_columns(
            oid,
            namespace,
            name,
            identity,
            &[("id", 23, true), ("value", 25, false)],
        )
    }

    fn relation_with_columns(
        oid: u32,
        namespace: &str,
        name: &str,
        identity: u8,
        columns: &[(&str, u32, bool)],
    ) -> Vec<u8> {
        let mut value = vec![RELATION_MSG];
        value.extend_from_slice(&oid.to_be_bytes());
        value.extend_from_slice(namespace.as_bytes());
        value.push(0);
        value.extend_from_slice(name.as_bytes());
        value.push(0);
        value.push(identity);
        value.extend_from_slice(&(columns.len() as u16).to_be_bytes());
        for (name, type_oid, is_key) in columns {
            value.push(u8::from(*is_key));
            value.extend_from_slice(name.as_bytes());
            value.push(0);
            value.extend_from_slice(&type_oid.to_be_bytes());
            value.extend_from_slice(&(-1i32).to_be_bytes());
        }
        value
    }

    fn image(values: &[(&str, TupleValue)]) -> TupleImage {
        values
            .iter()
            .map(|(name, value)| (name.to_string(), value.clone()))
            .collect()
    }

    fn logical_message(transactional: bool, lsn: u64, prefix: &str, content: &[u8]) -> Vec<u8> {
        let mut value = vec![LOGICAL_MSG, u8::from(transactional)];
        value.extend_from_slice(&lsn.to_be_bytes());
        value.extend_from_slice(prefix.as_bytes());
        value.push(0);
        value.extend_from_slice(&(content.len() as u32).to_be_bytes());
        value.extend_from_slice(content);
        value
    }

    fn tuple(values: &[TupleValue]) -> Vec<u8> {
        let mut value = (values.len() as u16).to_be_bytes().to_vec();
        for item in values {
            match item {
                TupleValue::Null => value.push(COL_NULL),
                TupleValue::Unchanged => value.push(COL_UNCHANGED),
                TupleValue::Text(bytes) => {
                    value.push(COL_TEXT);
                    value.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
                    value.extend_from_slice(bytes);
                }
                TupleValue::Binary(bytes) => {
                    value.push(COL_BINARY);
                    value.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
                    value.extend_from_slice(bytes);
                }
            }
        }
        value
    }

    fn begin(xid: u32, final_lsn: u64, timestamp: i64) -> Vec<u8> {
        let mut value = vec![BEGIN_MSG];
        value.extend_from_slice(&final_lsn.to_be_bytes());
        value.extend_from_slice(&timestamp.to_be_bytes());
        value.extend_from_slice(&xid.to_be_bytes());
        value
    }

    fn commit(commit_lsn: u64, end_lsn: u64, timestamp: i64) -> Vec<u8> {
        let mut value = vec![COMMIT_MSG, 0];
        value.extend_from_slice(&commit_lsn.to_be_bytes());
        value.extend_from_slice(&end_lsn.to_be_bytes());
        value.extend_from_slice(&timestamp.to_be_bytes());
        value
    }

    fn dml(
        tag: u8,
        oid: u32,
        before: Option<&[TupleValue]>,
        after: Option<&[TupleValue]>,
    ) -> Vec<u8> {
        let mut value = vec![tag];
        value.extend_from_slice(&oid.to_be_bytes());
        match tag {
            INSERT_MSG => {
                value.push(b'N');
                value.extend(tuple(after.unwrap()));
            }
            DELETE_MSG => {
                value.push(b'K');
                value.extend(tuple(before.unwrap()));
            }
            UPDATE_MSG => {
                if let Some(old) = before {
                    value.push(b'O');
                    value.extend(tuple(old));
                }
                value.push(b'N');
                value.extend(tuple(after.unwrap()));
            }
            _ => unreachable!(),
        }
        value
    }

    fn decoder(_oid: u32, _namespace: &str, _name: &str) -> WalDecoder {
        WalDecoder::new()
    }

    #[test]
    fn emits_complete_transaction_with_begin_and_commit_metadata() {
        let mut decoder = decoder(7, "public", "items");
        decoder.feed(&relation(7, "public", "items", b'd')).unwrap();
        decoder.feed(&begin(9, 41, 123)).unwrap();
        assert_eq!(decoder.pending_commit_timestamp(), Some(123));
        decoder
            .feed(&dml(
                INSERT_MSG,
                7,
                None,
                Some(&[
                    TupleValue::Text(b"a".to_vec()),
                    TupleValue::Text(b"v".to_vec()),
                ]),
            ))
            .unwrap();
        let transactions = decoder.feed(&commit(41, 45, 123)).unwrap();
        assert_eq!(decoder.pending_commit_timestamp(), None);
        assert_eq!(transactions.len(), 1);
        let transaction = &transactions[0];
        assert_eq!((transaction.xid, transaction.final_lsn), (9, 41));
        assert_eq!((transaction.commit_lsn, transaction.end_lsn), (41, 45));
        assert_eq!(transaction.events[0].event_ordinal, 0);
    }

    #[test]
    fn preserves_state_across_split_batches_and_two_transactions() {
        let mut decoder = decoder(7, "public", "items");
        decoder.feed(&relation(7, "public", "items", b'd')).unwrap();
        decoder.feed(&begin(1, 11, 5)).unwrap();
        decoder
            .feed(&dml(
                INSERT_MSG,
                7,
                None,
                Some(&[TupleValue::Text(b"a".to_vec()), TupleValue::Null]),
            ))
            .unwrap();
        assert!(decoder.feed(&commit(11, 12, 5)).unwrap().len() == 1);
        decoder.feed(&begin(2, 21, 6)).unwrap();
        decoder
            .feed(&dml(
                DELETE_MSG,
                7,
                Some(&[
                    TupleValue::Text(b"b".to_vec()),
                    TupleValue::Text(b"discarded".to_vec()),
                ]),
                None,
            ))
            .unwrap();
        let second = decoder.feed(&commit(21, 22, 6)).unwrap();
        assert_eq!(second[0].xid, 2);
        assert_eq!(second[0].events[0].operation, ChangeOperation::Delete);
    }

    #[test]
    fn retains_all_events_with_source_ordinals() {
        let mut decoder = decoder(7, "public", "items");
        decoder.feed(&relation(8, "public", "other", b'd')).unwrap();
        decoder.feed(&relation(7, "public", "items", b'd')).unwrap();
        decoder.feed(&begin(1, 2, 1)).unwrap();
        decoder
            .feed(&dml(
                INSERT_MSG,
                8,
                None,
                Some(&[TupleValue::Text(b"x".to_vec()), TupleValue::Null]),
            ))
            .unwrap();
        decoder
            .feed(&dml(
                INSERT_MSG,
                7,
                None,
                Some(&[TupleValue::Text(b"y".to_vec()), TupleValue::Null]),
            ))
            .unwrap();
        let result = decoder.feed(&commit(2, 3, 1)).unwrap();
        assert_eq!(result[0].events.len(), 2);
        assert_eq!(result[0].events[0].event_ordinal, 0);
        assert_eq!(result[0].events[1].event_ordinal, 1);
    }

    #[test]
    fn binary_spill_preserves_images_ordinals_and_message_boundaries() {
        let relation = RelationKey::new("public", "items", 23);
        let image = TupleImage::from([
            ("a".into(), TupleValue::Text(vec![0, 255])),
            ("b".into(), TupleValue::Binary(vec![0, 254, 128])),
            ("c".into(), TupleValue::Null),
            ("d".into(), TupleValue::Unchanged),
        ]);
        let message = WalLogicalMessage {
            prefix: "synchro_fence".into(),
            content: vec![0, 255, 1],
            message_lsn: u64::MAX,
            event_boundary: 8,
        };
        let mut log = SpillLog::create().unwrap();
        log.append(&SpillRecord::Event(WalEvent {
            operation: ChangeOperation::Update,
            relation: relation.clone(),
            event_ordinal: 7,
            before: Some(image.clone()),
            after: Some(image.clone()),
        }))
        .unwrap();
        log.append(&SpillRecord::Message(message.clone())).unwrap();
        let copy = log.try_clone().unwrap();
        log.append(&SpillRecord::Truncate(WalTruncate {
            relation: relation.clone(),
            event_ordinal: 8,
        }))
        .unwrap();
        assert!(copy.read_all().unwrap().1.is_empty());
        let (events, truncates, messages) = log.read_all().unwrap();
        assert_eq!(events[0].before.as_ref(), Some(&image));
        assert_eq!(events[0].after, Some(image));
        assert_eq!(events[0].event_ordinal, 7);
        assert_eq!(events[0].relation, relation);
        assert_eq!(truncates[0].relation, relation);
        assert_eq!(truncates[0].event_ordinal, 8);
        assert_eq!(messages, vec![message]);
    }

    #[test]
    fn binary_spill_rejects_malformed_frames() {
        let mut frame = SpillFrame::default();
        let valid = frame
            .encode(&SpillRecord::Message(WalLogicalMessage {
                prefix: "x".into(),
                content: vec![0, 1],
                message_lsn: 10,
                event_boundary: 2,
            }))
            .unwrap()
            .to_vec();
        for end in 0..valid.len() {
            assert!(Cursor::new(&valid[..end]).spill_record().is_err());
        }
        for (index, byte) in [(0, 0), (17, 255), (21, 255), (22, 255)] {
            let mut bad = valid.clone();
            bad[index] = byte;
            assert!(Cursor::new(&bad).spill_record().is_err());
        }
        let mut trailing = valid;
        trailing.push(0);
        assert!(Cursor::new(&trailing).spill_record().is_err());
        for image in [
            &[2][..],
            &[1, 255, 255],
            &[1, 0, 1, 0, 0, 0, 0, 42],
            &[1, 0, 2, 0, 0, 0, 0, COL_NULL, 0, 0, 0, 0, COL_NULL],
        ] {
            assert!(Cursor::new(image).spill_image().is_err());
        }
        for len in [0, 1, MAX_SPILL_FRAME_BYTES as u32 + 1, u32::MAX] {
            let mut log = SpillLog::create().unwrap();
            log.writer.write_all(&len.to_be_bytes()).unwrap();
            log.record_count = 1;
            log.framed_bytes = 4;
            assert!(log.read_all().is_err());
        }
    }

    #[test]
    fn oversized_wal_record_exceeds_frame_limit_before_transaction_limit() {
        let mut decoder = WalDecoder::new();
        decoder.feed(&relation(7, "public", "items", b'd')).unwrap();
        decoder.feed(&begin(10, 20, 1)).unwrap();
        let insert = dml(
            INSERT_MSG,
            7,
            None,
            Some(&[
                TupleValue::Text(b"a".to_vec()),
                TupleValue::Text(vec![b'x'; 33 * 1024 * 1024]),
            ]),
        );
        assert!(matches!(
            decoder.feed(&insert),
            Err(DecodeError::SpillFrameLimitExceeded)
        ));
    }

    #[test]
    fn spills_oversized_transactions_above_in_memory_threshold_and_decodes_on_commit() {
        let mut decoder = WalDecoder::with_spill_limits(
            1024,
            5,
            MAX_SPILLED_TRANSACTION_BYTES,
            MAX_SPILLED_TRANSACTION_RECORDS,
        );
        decoder.feed(&relation(7, "public", "items", b'd')).unwrap();
        decoder.feed(&begin(10, 20, 1)).unwrap();
        let message = dml(
            INSERT_MSG,
            7,
            None,
            Some(&[
                TupleValue::Text(b"a".to_vec()),
                TupleValue::Text(vec![b'x'; 256]),
            ]),
        );
        for _ in 0..12 {
            decoder.feed(&message).unwrap();
        }
        assert!(decoder.is_pending_spilled());

        // Cloning a spilled decoder must produce an independent copy.
        let mut cloned = decoder.try_clone().unwrap();
        let txs = cloned.feed(&commit(20, 30, 1)).unwrap();
        assert_eq!(txs.len(), 1);
        assert_eq!(txs[0].events.len(), 12);

        let orig_txs = decoder.feed(&commit(20, 30, 1)).unwrap();
        assert_eq!(orig_txs.len(), 1);
        assert_eq!(orig_txs[0].events.len(), 12);
    }

    #[test]
    fn rejects_transaction_larger_than_decode_limit() {
        let max_bytes = 2048;
        let max_records = 100;
        let mut decoder = WalDecoder::with_spill_limits(512, 10, max_bytes, max_records);
        decoder.feed(&relation(7, "public", "items", b'd')).unwrap();
        decoder.feed(&begin(1, 2, 1)).unwrap();
        let message = dml(
            INSERT_MSG,
            7,
            None,
            Some(&[
                TupleValue::Text(b"a".to_vec()),
                TupleValue::Text(vec![b'x'; 512]),
            ]),
        );
        let accepted = (max_bytes - 22) / message.len();
        for _ in 0..accepted {
            decoder.feed(&message).unwrap();
        }

        assert!(matches!(
            decoder.feed(&message),
            Err(DecodeError::TransactionTooLarge {
                max_bytes: mb,
                max_records: mr,
            }) if mb == max_bytes && mr == max_records
        ));
        assert!(decoder.feed(&commit(2, 3, 1)).is_err());
    }

    #[test]
    fn rejects_transaction_with_too_many_records() {
        let max_records = 25;
        let mut decoder = WalDecoder::with_spill_limits(
            MAX_TRANSACTION_BYTES,
            5,
            MAX_SPILLED_TRANSACTION_BYTES,
            max_records,
        );
        decoder.feed(&relation(7, "public", "items", b'd')).unwrap();
        decoder.feed(&begin(1, 2, 1)).unwrap();
        let message = dml(
            INSERT_MSG,
            7,
            None,
            Some(&[TupleValue::Text(b"a".to_vec()), TupleValue::Null]),
        );
        for _ in 0..max_records {
            decoder.feed(&message).unwrap();
        }
        assert!(decoder.is_pending_spilled());

        assert!(matches!(
            decoder.feed(&message),
            Err(DecodeError::TransactionTooLarge {
                max_bytes: MAX_SPILLED_TRANSACTION_BYTES,
                max_records: mr,
            }) if mr == max_records
        ));
        assert!(decoder.feed(&commit(2, 3, 1)).is_err());
    }

    #[test]
    fn rejects_large_truncate_before_relation_allocation() {
        let mut decoder = decoder(7, "public", "items");
        decoder.feed(&begin(1, 2, 1)).unwrap();
        let mut truncate = vec![TRUNCATE_MSG];
        truncate.extend_from_slice(&((MAX_SPILLED_TRANSACTION_RECORDS + 1) as u32).to_be_bytes());
        truncate.push(0);
        truncate.resize(6 + 16, 0);

        assert!(matches!(
            decoder.feed(&truncate),
            Err(DecodeError::TransactionTooLarge {
                max_bytes: MAX_SPILLED_TRANSACTION_BYTES,
                max_records: MAX_SPILLED_TRANSACTION_RECORDS,
            })
        ));
    }

    #[test]
    fn same_named_relations_require_exact_identity() {
        let mut decoder = decoder(7, "public", "items");
        decoder.feed(&relation(8, "other", "items", b'd')).unwrap();
        decoder.feed(&relation(7, "public", "items", b'd')).unwrap();
        decoder.feed(&begin(1, 2, 1)).unwrap();
        decoder
            .feed(&dml(
                INSERT_MSG,
                8,
                None,
                Some(&[TupleValue::Text(b"x".to_vec()), TupleValue::Null]),
            ))
            .unwrap();
        let result = decoder.feed(&commit(2, 3, 1)).unwrap();
        assert_eq!(
            result[0].events[0].relation,
            RelationKey::new("other", "items", 8)
        );
    }

    #[test]
    fn full_old_tuple_uses_relation_column_layout() {
        let mut decoder = decoder(7, "public", "items");
        decoder.feed(&relation(7, "public", "items", b'f')).unwrap();
        decoder.feed(&begin(1, 2, 1)).unwrap();
        decoder
            .feed(&dml(
                UPDATE_MSG,
                7,
                Some(&[
                    TupleValue::Text(b"a".to_vec()),
                    TupleValue::Binary(vec![0xff]),
                ]),
                Some(&[TupleValue::Text(b"a".to_vec()), TupleValue::Unchanged]),
            ))
            .unwrap();
        let event = &decoder.feed(&commit(2, 3, 1)).unwrap()[0].events[0];
        assert_eq!(
            event.before.as_ref().unwrap()["value"],
            TupleValue::Binary(vec![0xff])
        );
        assert_eq!(
            event.after.as_ref().unwrap()["value"],
            TupleValue::Unchanged
        );
    }

    #[test]
    fn default_identity_delete_key_tuple_maps_only_key_columns() {
        let mut decoder = decoder(7, "public", "items");
        decoder.feed(&relation(7, "public", "items", b'd')).unwrap();
        decoder.feed(&begin(1, 2, 1)).unwrap();
        decoder
            .feed(&dml(
                DELETE_MSG,
                7,
                Some(&[
                    TupleValue::Text(b"a".to_vec()),
                    TupleValue::Text(b"discarded".to_vec()),
                ]),
                None,
            ))
            .unwrap();

        let event = &decoder.feed(&commit(2, 3, 1)).unwrap()[0].events[0];
        let before = event.before.as_ref().unwrap();
        assert_eq!(before.len(), 1);
        assert_eq!(before["id"], TupleValue::Text(b"a".to_vec()));
        assert!(!before.contains_key("value"));
    }

    #[test]
    fn update_key_tuple_and_new_tuple_use_distinct_layouts() {
        let mut decoder = decoder(7, "public", "items");
        decoder.feed(&relation(7, "public", "items", b'd')).unwrap();
        decoder.feed(&begin(1, 2, 1)).unwrap();
        let mut update = vec![UPDATE_MSG];
        update.extend_from_slice(&7u32.to_be_bytes());
        update.push(b'K');
        update.extend(tuple(&[
            TupleValue::Text(b"a".to_vec()),
            TupleValue::Text(b"old".to_vec()),
        ]));
        update.push(b'N');
        update.extend(tuple(&[
            TupleValue::Text(b"a".to_vec()),
            TupleValue::Text(b"new".to_vec()),
        ]));
        decoder.feed(&update).unwrap();

        let event = &decoder.feed(&commit(2, 3, 1)).unwrap()[0].events[0];
        let before = event.before.as_ref().unwrap();
        let after = event.after.as_ref().unwrap();
        assert_eq!(before.len(), 1);
        assert_eq!(before["id"], TupleValue::Text(b"a".to_vec()));
        assert_eq!(after.len(), 2);
        assert_eq!(after["value"], TupleValue::Text(b"new".to_vec()));
    }

    #[test]
    fn rejects_key_tuple_with_incomplete_column_width() {
        let mut decoder = decoder(7, "public", "items");
        decoder.feed(&relation(7, "public", "items", b'd')).unwrap();
        decoder.feed(&begin(1, 2, 1)).unwrap();

        let result = decoder.feed(&dml(
            DELETE_MSG,
            7,
            Some(&[TupleValue::Text(b"a".to_vec())]),
            None,
        ));

        assert!(matches!(result, Err(DecodeError::InvalidMessage(_))));
    }

    #[test]
    fn registered_truncate_is_retained_as_transaction_record() {
        let mut decoder = decoder(7, "public", "items");
        decoder.feed(&relation(7, "public", "items", b'd')).unwrap();
        let mut truncate = vec![TRUNCATE_MSG];
        truncate.extend_from_slice(&1u32.to_be_bytes());
        truncate.push(0);
        truncate.extend_from_slice(&7u32.to_be_bytes());
        decoder.feed(&begin(1, 2, 1)).unwrap();
        decoder.feed(&truncate).unwrap();
        let result = decoder.feed(&commit(2, 3, 1)).unwrap();
        assert_eq!(result[0].truncates[0].relation.oid, 7);
    }

    #[test]
    fn replaces_relation_metadata_without_rewriting_buffered_records() {
        let text = |value: &str| TupleValue::Text(value.as_bytes().to_vec());
        let items = RelationKey::new("public", "items", 7);
        let mut decoder = decoder(7, "public", "items");
        decoder
            .feed(&relation_with_columns(
                7,
                "public",
                "items",
                b'd',
                &[("id", 23, true), ("value", 25, false)],
            ))
            .unwrap();
        decoder.feed(&begin(1, 11, 5)).unwrap();
        decoder
            .feed(&dml(INSERT_MSG, 7, None, Some(&[text("1"), text("first")])))
            .unwrap();
        let first = decoder.feed(&commit(11, 12, 5)).unwrap();
        assert_eq!(first.len(), 1);
        assert_eq!(
            (
                first[0].xid,
                first[0].final_lsn,
                first[0].commit_lsn,
                first[0].end_lsn,
                first[0].commit_timestamp,
            ),
            (1, 11, 11, 12, 5)
        );
        assert_eq!(first[0].events.len(), 1);
        assert_eq!(
            first[0].events[0].after,
            Some(image(&[("id", text("1")), ("value", text("first"))]))
        );

        // The same decoder buffers old-layout rows and a transactional message
        // before the replacement Relation message arrives. The replacement adds
        // a column and moves the replica identity key from id to value.
        decoder.feed(&begin(2, 21, 6)).unwrap();
        decoder
            .feed(&dml(
                INSERT_MSG,
                7,
                None,
                Some(&[text("2"), text("before")]),
            ))
            .unwrap();
        decoder
            .feed(&dml(
                DELETE_MSG,
                7,
                Some(&[text("1"), TupleValue::Null]),
                None,
            ))
            .unwrap();
        decoder
            .feed(&logical_message(true, 15, "synchro", b"before-refresh"))
            .unwrap();
        decoder
            .feed(&relation_with_columns(
                7,
                "public",
                "items",
                b'i',
                &[
                    ("id", 23, false),
                    ("value", 25, true),
                    ("added_value", 25, false),
                ],
            ))
            .unwrap();
        decoder
            .feed(&dml(
                UPDATE_MSG,
                7,
                None,
                Some(&[text("2"), text("before"), text("wp05-nonnull")]),
            ))
            .unwrap();
        decoder
            .feed(&logical_message(true, 19, "synchro", b"after-refresh"))
            .unwrap();
        decoder
            .feed(&dml(
                DELETE_MSG,
                7,
                Some(&[TupleValue::Null, text("before"), TupleValue::Null]),
                None,
            ))
            .unwrap();
        let second = decoder.feed(&commit(21, 22, 6)).unwrap();

        assert_eq!(second.len(), 1);
        let transaction = &second[0];
        assert_eq!(
            (
                transaction.xid,
                transaction.final_lsn,
                transaction.commit_lsn,
                transaction.end_lsn,
                transaction.commit_timestamp,
            ),
            (2, 21, 21, 22, 6)
        );
        assert!(transaction.truncates.is_empty());
        assert_eq!(
            transaction.messages,
            vec![
                WalLogicalMessage {
                    prefix: "synchro".to_string(),
                    content: b"before-refresh".to_vec(),
                    message_lsn: 15,
                    event_boundary: 2,
                },
                WalLogicalMessage {
                    prefix: "synchro".to_string(),
                    content: b"after-refresh".to_vec(),
                    message_lsn: 19,
                    event_boundary: 3,
                },
            ]
        );
        let expected = [
            (
                ChangeOperation::Insert,
                None,
                Some(image(&[("id", text("2")), ("value", text("before"))])),
            ),
            (
                ChangeOperation::Delete,
                Some(image(&[("id", text("1"))])),
                None,
            ),
            (
                ChangeOperation::Update,
                None,
                Some(image(&[
                    ("id", text("2")),
                    ("value", text("before")),
                    ("added_value", text("wp05-nonnull")),
                ])),
            ),
            (
                ChangeOperation::Delete,
                Some(image(&[("value", text("before"))])),
                None,
            ),
        ];
        assert_eq!(transaction.events.len(), expected.len());
        for (ordinal, (event, (operation, before, after))) in
            transaction.events.iter().zip(expected).enumerate()
        {
            assert_eq!(event.operation, operation);
            assert_eq!(event.event_ordinal, ordinal as u64);
            assert_eq!(event.relation, items);
            assert_eq!(event.before, before);
            assert_eq!(event.after, after);
        }
    }

    #[test]
    fn malformed_relation_replacement_poisons_decoder() {
        let mut truncated = relation_with_columns(
            7,
            "public",
            "items",
            b'd',
            &[
                ("id", 23, true),
                ("value", 25, false),
                ("added_value", 25, false),
            ],
        );
        truncated.pop();
        let undefined_identity = relation(7, "public", "items", b'x');
        let row = dml(
            INSERT_MSG,
            7,
            None,
            Some(&[TupleValue::Text(b"1".to_vec()), TupleValue::Null]),
        );
        for replacement in [truncated, undefined_identity] {
            let mut decoder = decoder(7, "public", "items");
            decoder.feed(&relation(7, "public", "items", b'd')).unwrap();
            decoder.feed(&begin(1, 2, 1)).unwrap();
            decoder.feed(&row).unwrap();
            assert!(decoder.feed(&replacement).is_err());
            // The old entry must not keep decoding after a rejected replacement.
            assert!(decoder.feed(&row).is_err());
            assert!(decoder.feed(&commit(2, 3, 1)).is_err());
        }
    }

    #[test]
    fn refreshes_each_replica_identity_and_rejects_unknown_messages() {
        let text = |value: &str| TupleValue::Text(value.as_bytes().to_vec());
        let mut first = decoder(7, "public", "items");
        first.preload_relations(vec![(
            RelationKey::new("public", "items", 7),
            vec![
                ColumnInfo {
                    name: "id".to_string(),
                    is_key: true,
                },
                ColumnInfo {
                    name: "value".to_string(),
                    is_key: false,
                },
            ],
        )]);
        let refresh = |identity: u8, id_key: bool, value_key: bool| {
            relation_with_columns(
                7,
                "public",
                "items",
                identity,
                &[("id", 23, id_key), ("value", 25, value_key)],
            )
        };
        first.feed(&begin(1, 30, 7)).unwrap();
        // FULL flags every column and sends the complete old tuple.
        first.feed(&refresh(b'f', true, true)).unwrap();
        first
            .feed(&dml(
                UPDATE_MSG,
                7,
                Some(&[text("1"), text("old")]),
                Some(&[text("1"), text("new")]),
            ))
            .unwrap();
        // NOTHING flags no column, so only an insert is published.
        first.feed(&refresh(b'n', false, false)).unwrap();
        first
            .feed(&dml(
                INSERT_MSG,
                7,
                None,
                Some(&[text("2"), text("inserted")]),
            ))
            .unwrap();
        // INDEX flags the index column, and DEFAULT flags the primary key.
        first.feed(&refresh(b'i', false, true)).unwrap();
        first
            .feed(&dml(
                DELETE_MSG,
                7,
                Some(&[TupleValue::Null, text("inserted")]),
                None,
            ))
            .unwrap();
        first.feed(&refresh(b'd', true, false)).unwrap();
        first
            .feed(&dml(
                DELETE_MSG,
                7,
                Some(&[text("1"), TupleValue::Null]),
                None,
            ))
            .unwrap();
        let transactions = first.feed(&commit(30, 31, 7)).unwrap();
        assert_eq!(transactions.len(), 1);
        let expected = [
            (
                ChangeOperation::Update,
                Some(image(&[("id", text("1")), ("value", text("old"))])),
                Some(image(&[("id", text("1")), ("value", text("new"))])),
            ),
            (
                ChangeOperation::Insert,
                None,
                Some(image(&[("id", text("2")), ("value", text("inserted"))])),
            ),
            (
                ChangeOperation::Delete,
                Some(image(&[("value", text("inserted"))])),
                None,
            ),
            (
                ChangeOperation::Delete,
                Some(image(&[("id", text("1"))])),
                None,
            ),
        ];
        assert_eq!(transactions[0].events.len(), expected.len());
        for (ordinal, (event, (operation, before, after))) in
            transactions[0].events.iter().zip(expected).enumerate()
        {
            assert_eq!(event.operation, operation);
            assert_eq!(event.event_ordinal, ordinal as u64);
            assert_eq!(event.before, before);
            assert_eq!(event.after, after);
        }
        for tag in [b'S', b'Z'] {
            let mut fresh = decoder(7, "public", "items");
            assert!(fresh.feed(&[tag]).is_err());
        }
    }

    #[test]
    fn rejects_unknown_oid_and_malformed_boundaries() {
        let mut first = decoder(7, "public", "items");
        first.feed(&begin(1, 2, 1)).unwrap();
        let error = first.feed(&dml(
            INSERT_MSG,
            99,
            None,
            Some(&[TupleValue::Text(b"x".to_vec()), TupleValue::Null]),
        ));
        assert!(error.is_err());
        let mut second = decoder(7, "public", "items");
        assert!(second.feed(&commit(1, 2, 1)).is_err());
        let mut third = decoder(7, "public", "items");
        assert!(third.feed(&[]).is_err());
        let mut fourth = decoder(7, "public", "items");
        fourth.feed(&begin(1, 2, 10)).unwrap();
        assert!(fourth.feed(&commit(2, 3, 11)).is_err());
    }

    #[test]
    fn ignores_nontransactional_logical_messages() {
        let mut decoder = decoder(7, "public", "items");
        let message = logical_message(false, 1, "foreign", b"abc");
        assert!(decoder.feed(&message).unwrap().is_empty());

        decoder.feed(&relation(7, "public", "items", b'd')).unwrap();
        decoder.feed(&begin(1, 2, 1)).unwrap();
        let transaction = decoder.feed(&commit(2, 3, 1)).unwrap();
        assert_eq!(transaction.len(), 1);
    }
}
