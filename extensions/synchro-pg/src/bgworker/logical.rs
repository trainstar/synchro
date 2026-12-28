//! One backend owns one pgoutput session. Only the reader and logical decoding
//! state survive a poll. Historic catalog entries and the writer do not.
use super::*;
use pg_sys::{LogicalDecodingContext, XLogReaderState};
use std::cell::Cell;
use std::ffi::{c_char, CStr};
use std::ptr;

// pgrx omits replication/decode.h. The reader needs PostgreSQL's raw C
// callbacks, since the pg_sys wrappers translate errors into Rust panics.
unsafe extern "C-unwind" {
    fn LogicalDecodingProcessRecord(ctx: *mut LogicalDecodingContext, reader: *mut XLogReaderState);
    fn read_local_xlog_page(
        state: *mut XLogReaderState,
        page: u64,
        len: i32,
        record: u64,
        buf: *mut c_char,
    ) -> i32;
    fn wal_segment_open(
        state: *mut XLogReaderState,
        seg: pg_sys::XLogSegNo,
        tli: *mut pg_sys::TimeLineID,
    );
    fn wal_segment_close(state: *mut XLogReaderState);
}

#[derive(Clone, Copy)]
struct Session {
    root: pg_sys::MemoryContext,
    ctx: *mut LogicalDecodingContext,
}

thread_local! {
    static SESSION: Cell<Option<Session>> = const { Cell::new(None) };
}

pub(super) fn register_cleanup() {
    // Registered after PostgreSQL's slot exit hook so we run first.
    unsafe { pg_sys::before_shmem_exit(Some(shutdown), 0usize.into()) };
}

#[pg_guard]
unsafe extern "C-unwind" fn shutdown(_code: i32, _arg: pg_sys::Datum) {
    unsafe { pg_sys::MemoryContextSwitchTo(pg_sys::TopMemoryContext) };
    close();
}

pub(super) fn close() {
    let Some(session) = SESSION.take() else {
        return;
    };
    unsafe {
        let slot = pg_sys::MyReplicationSlot;
        if !session.ctx.is_null() {
            if !slot.is_null() && (*session.ctx).slot == slot {
                // ReorderBufferFree uses MyReplicationSlot to remove spill files.
                pg_sys::FreeDecodingContext(session.ctx);
            } else {
                // Never clean another owner's spill directory. pgoutput registers
                // its cache cleanup on context reset. The reader owns a raw fd.
                pg_sys::XLogReaderFree((*session.ctx).reader);
            }
        }
        pg_sys::MemoryContextDelete(session.root);
        if !slot.is_null() {
            pg_sys::ReplicationSlotRelease();
        }
    }
}

fn acquire(name: &str, expected: u64) -> Result<(), ()> {
    unsafe {
        pg_sys::CheckSlotPermissions();
        pg_sys::CheckLogicalDecodingRequirements();
        if pg_sys::RecoveryInProgress() {
            return Err(());
        }
        if SESSION.get().is_none() {
            if !pg_sys::MyReplicationSlot.is_null() {
                return Err(());
            }
            let name = CString::new(name).map_err(|_| ())?;
            let root = pg_sys::AllocSetContextCreateInternal(
                pg_sys::TopMemoryContext,
                c"synchro_wal_decoder".as_ptr(),
                pg_sys::ALLOCSET_DEFAULT_MINSIZE as usize,
                pg_sys::ALLOCSET_DEFAULT_INITSIZE as usize,
                pg_sys::ALLOCSET_DEFAULT_MAXSIZE as usize,
            );
            SESSION.set(Some(Session {
                root,
                ctx: ptr::null_mut(),
            }));
            #[cfg(feature = "pg18")]
            pg_sys::ReplicationSlotAcquire(name.as_ptr(), true, true);
            #[cfg(not(feature = "pg18"))]
            pg_sys::ReplicationSlotAcquire(name.as_ptr(), true);
        }
        // Check again under exclusive ownership before loading any plugin.
        let slot = pg_sys::MyReplicationSlot;
        if slot.is_null()
            || (*slot).active_pid != pg_sys::MyProcPid
            || name_data_to_str(&(*slot).data.name) != name
            || name_data_to_str(&(*slot).data.plugin) != "pgoutput"
            || (*slot).data.database != pg_sys::MyDatabaseId
            || (*slot).data.persistency != pg_sys::ReplicationSlotPersistency::RS_PERSISTENT
            || (*slot).data.invalidated != pg_sys::ReplicationSlotInvalidationCause::RS_INVAL_NONE
            || (*slot).data.restart_lsn == 0
            || (*slot).data.confirmed_flush != expected
        {
            return Err(());
        }
        Ok(())
    }
}

fn context(publication: &CStr, start: u64) -> Result<*mut LogicalDecodingContext, PeekDecodeError> {
    let mut session = SESSION.get().ok_or(PeekDecodeError::Read)?;
    unsafe {
        let slot = pg_sys::MyReplicationSlot;
        if !session.ctx.is_null() {
            return ((*session.ctx).slot == slot)
                .then_some(session.ctx)
                .ok_or(PeekDecodeError::Read);
        }
        let old = pg_sys::MemoryContextSwitchTo(session.root);
        let mut options = ptr::null_mut();
        for (key, value) in [
            (c"proto_version", c"1"),
            (c"publication_names", publication),
            (c"messages", c"true"),
        ] {
            let value = pg_sys::makeString(pg_sys::pstrdup(value.as_ptr()));
            let option = pg_sys::makeDefElem(pg_sys::pstrdup(key.as_ptr()), value.cast(), -1);
            options = pg_sys::lappend(options, option.cast());
        }
        let mut routine = pg_sys::XLogReaderRoutine {
            page_read: Some(read_local_xlog_page),
            segment_open: Some(wal_segment_open),
            segment_close: Some(wal_segment_close),
        };
        // start filters commits. Reading from restart_lsn reconstructs older
        // open transactions exactly once for this session.
        session.ctx = pg_sys::CreateDecodingContext(
            start,
            options,
            false,
            &mut routine,
            Some(prepare),
            Some(write),
            None,
        );
        SESSION.set(Some(session));
        pg_sys::XLogBeginRead((*session.ctx).reader, (*slot).data.restart_lsn);
        pg_sys::MemoryContextSwitchTo(old);
        Ok(session.ctx)
    }
}

#[pg_guard]
unsafe extern "C-unwind" fn prepare(
    ctx: *mut LogicalDecodingContext,
    _lsn: u64,
    _xid: pg_sys::TransactionId,
    _last: bool,
) {
    unsafe { pg_sys::resetStringInfo((*ctx).out) };
}

#[pg_guard]
unsafe extern "C-unwind" fn write(
    ctx: *mut LogicalDecodingContext,
    lsn: u64,
    xid: pg_sys::TransactionId,
    _last: bool,
) {
    // PostgreSQL calls synchronously inside LogicalDecodingProcessRecord.
    // Save the first error and let PostgreSQL finish unwinding the source.
    unsafe {
        let writer = &mut *(*ctx).output_writer_private.cast::<Writer>();
        if writer.error.is_none() {
            let out = &*(*ctx).out;
            let data = std::slice::from_raw_parts(out.data.cast::<u8>(), out.len as usize);
            writer.error = writer.feed(lsn, xid.into(), data).err();
        }
    }
}

struct Writer {
    decoder: WalDecoder,
    batch: PeekedTransactions,
    bytes: usize,
    last_boundary: usize,
    error: Option<PeekDecodeError>,
}

impl Writer {
    fn feed(&mut self, lsn: u64, xid: u32, data: &[u8]) -> Result<(), PeekDecodeError> {
        let failure = if data.first() == Some(&BEGIN_MSG) && data.len() >= 17 {
            Some((
                u64::from_be_bytes(data[1..9].try_into().unwrap()),
                i64::from_be_bytes(data[9..17].try_into().unwrap()),
            ))
        } else {
            self.decoder.pending_failure_context()
        };
        let spill = if data.first() == Some(&crate::wal_decoder::COMMIT_MSG) {
            self.decoder
                .pending_spill()
                .map(|stats| (stats, std::time::Instant::now()))
        } else {
            None
        };
        let completed = self
            .decoder
            .feed(data)
            .map_err(|error| PeekDecodeError::Decode {
                lsn,
                pending_final_lsn: failure.map(|v| v.0),
                pending_commit_timestamp: failure.map(|v| v.1),
                error,
            })?;
        if let Some(((records, bytes, write_us), read)) = spill {
            wal_debug!(
                "synchro WAL spill records={records} bytes={bytes} write_us={write_us} read_us={}",
                read.elapsed().as_micros()
            );
        }
        self.bytes += data.len();
        self.batch.message_count += 1;
        self.batch.last_row_lsn = Some(lsn);
        for transaction in completed {
            if xid != transaction.xid {
                return Err(PeekDecodeError::Identity {
                    transaction: Box::new(transaction),
                });
            }
            self.batch
                .transaction_bytes
                .push(self.bytes - self.last_boundary);
            self.last_boundary = self.bytes;
            self.batch.transactions.push(transaction);
        }
        Ok(())
    }
}

pub(super) fn read(
    decoder: WalDecoder,
    slot: &str,
    publication: &str,
    expected: u64,
) -> Result<(WalDecoder, PeekedTransactions), PeekDecodeError> {
    let started = std::time::Instant::now();
    let publication = CString::new(crate::pull::pg_quote_ident(publication))
        .map_err(|_| PeekDecodeError::Read)?;
    acquire(slot, expected).map_err(|_| PeekDecodeError::Read)?;
    let ctx = context(&publication, expected)?;
    let mut writer = Writer {
        decoder,
        bytes: 0,
        last_boundary: 0,
        error: None,
        batch: PeekedTransactions {
            exhausted: false,
            transaction_bytes: Vec::new(),
            message_count: 0,
            transactions: Vec::new(),
            upto_lsn: 0,
            last_row_lsn: None,
        },
    };
    unsafe {
        let reader = (*ctx).reader;
        let flush = pg_sys::GetFlushRecPtr(ptr::null_mut());
        #[cfg(any(feature = "pg17", feature = "pg18"))]
        pg_sys::WaitForStandbyConfirmation(flush);
        let owner = pg_sys::CurrentResourceOwner;
        pg_sys::InvalidateSystemCaches();
        // Protocol 1 emits a transaction in a single commit record. Check
        // both limits between records, never partway through that callback.
        let mut position = (*reader).EndRecPtr;
        while position < flush {
            pg_sys::check_for_interrupts!();
            let mut error = ptr::null_mut();
            // XLogReadRecord lazily allocates and grows the reader's buffers.
            let old = pg_sys::MemoryContextSwitchTo((*ctx).context);
            let record = pg_sys::XLogReadRecord(reader, &mut error);
            pg_sys::MemoryContextSwitchTo(old);
            if !error.is_null() || record.is_null() || (*reader).EndRecPtr <= position {
                writer.error = Some(PeekDecodeError::Read);
                break;
            }
            position = (*reader).EndRecPtr;
            (*ctx).output_writer_private = ptr::from_mut(&mut writer).cast();
            pg_sys::ffi::pg_guard_ffi_boundary(|| LogicalDecodingProcessRecord(ctx, reader));
            (*ctx).output_writer_private = ptr::null_mut();
            if writer.error.is_some()
                || writer.batch.message_count >= BATCH_SIZE as usize
                || writer.bytes >= MAX_PEEK_BATCH_BYTES
            {
                break;
            }
        }
        // Match logicalfuncs.c when switching back from historic snapshots.
        pg_sys::CurrentResourceOwner = owner;
        pg_sys::InvalidateSystemCaches();
        if let Some(error) = writer.error {
            return Err(error);
        }
        if writer.decoder.pending_failure_context().is_some()
            || pg_sys::MyReplicationSlot != (*ctx).slot
            || (*pg_sys::MyReplicationSlot).data.confirmed_flush != expected
        {
            return Err(PeekDecodeError::Read);
        }
        pg_sys::UpdateDecodingStats(ctx);
        writer.batch.upto_lsn = position.min(flush);
        writer.batch.exhausted = position >= flush;
    }
    wal_debug!(
        "synchro WAL peek messages={} bytes={} sources={} exhausted={} elapsed_us={}",
        writer.batch.message_count,
        writer.bytes,
        writer.batch.transactions.len(),
        writer.batch.exhausted,
        started.elapsed().as_micros()
    );
    Ok((writer.decoder, writer.batch))
}

// Only call after committing the matching advance intent. An aborted batch
// attempt may have discarded the session before the ordered retry succeeded.
pub(super) fn confirm(slot: &str, expected: u64, target: u64) -> Result<(), ()> {
    acquire(slot, expected)?;
    unsafe {
        if target < expected || target > pg_sys::GetFlushRecPtr(ptr::null_mut()) {
            return Err(());
        }
        pg_sys::LogicalConfirmReceivedLocation(target);
        pg_sys::ReplicationSlotMarkDirty();
        pg_sys::ReplicationSlotSave();
        pg_sys::ReplicationSlotsComputeRequiredLSN();
        if (*pg_sys::MyReplicationSlot).data.confirmed_flush != target {
            return Err(());
        }
    }
    Ok(())
}
