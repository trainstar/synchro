//! The sort and both slots live in the caller's SPI context. Only detoasting,
//! JSON conversion and the input datums use the resettable row context.
use super::StagedRecord;
use pgrx::{pg_sys, IntoDatum, PgMemoryContexts};
use std::ptr::null_mut;

// pg_operator.<(bytea,bytea) on PostgreSQL 16 through 18, not the bytealt function.
const BYTEA_LT: pg_sys::Oid = pg_sys::Oid::from_u32(1957);

pub(super) struct RecordSort {
    desc: pg_sys::TupleDesc,
    input: *mut pg_sys::TupleTableSlot,
    output: *mut pg_sys::TupleTableSlot,
    state: *mut pg_sys::Tuplesortstate,
    scratch: PgMemoryContexts,
}

pub(super) struct SortedRecord<'a> {
    pub table: &'a [u8],
    pub identity: &'a [u8],
    pub digest: &'a [u8],
    pub encoded: &'a [u8],
}

impl RecordSort {
    pub(super) fn new() -> Self {
        // Install the guard before acquiring slots or entering tuplesort.
        let mut sort = Self {
            desc: null_mut(),
            input: null_mut(),
            output: null_mut(),
            state: null_mut(),
            scratch: PgMemoryContexts::new("synchro rebuild row"),
        };
        // SAFETY: the private descriptor outlives the slots and sort. The two
        // binary keys use no collation and every input attribute is non-null.
        unsafe {
            sort.desc = pg_sys::CreateTemplateTupleDesc(4);
            for (i, name) in [
                c"table_id_bytes",
                c"row_identity",
                c"row_digest_32",
                c"encoded_record",
            ]
            .iter()
            .enumerate()
            {
                pg_sys::TupleDescInitEntry(
                    sort.desc,
                    i as i16 + 1,
                    name.as_ptr(),
                    pg_sys::BYTEAOID,
                    -1,
                    0,
                );
                #[cfg(feature = "pg18")]
                {
                    (*pg_sys::TupleDescAttr(sort.desc, i as i32)).attnotnull = true;
                    pg_sys::populate_compact_attribute(sort.desc, i as i32);
                }
                #[cfg(not(feature = "pg18"))]
                {
                    (*sort.desc).attrs.as_mut_slice(4)[i].attnotnull = true;
                }
            }
            sort.input = pg_sys::MakeSingleTupleTableSlot(sort.desc, &pg_sys::TTSOpsVirtual);
            sort.output = pg_sys::MakeSingleTupleTableSlot(sort.desc, &pg_sys::TTSOpsMinimalTuple);
            sort.state = pg_sys::tuplesort_begin_heap(
                sort.desc,
                2,
                [1, 2].as_mut_ptr(),
                [BYTEA_LT; 2].as_mut_ptr(),
                [pg_sys::InvalidOid; 2].as_mut_ptr(),
                [false; 2].as_mut_ptr(),
                pg_sys::work_mem.min(16 * 1024),
                null_mut(),
                pg_sys::TUPLESORT_RANDOMACCESS as i32,
            );
        }
        sort
    }

    pub(super) fn push(
        &mut self,
        verify: impl FnOnce() -> Result<StagedRecord, String>,
    ) -> Result<usize, String> {
        pgrx::check_for_interrupts!();
        // SAFETY: tuplesort copies the virtual slot before returning. Clear
        // the slot before resetting scratch. No row-context pointers escape.
        unsafe {
            self.scratch.reset();
            self.scratch.switch_to(|_| {
                let record = verify()?;
                let digest = record.checksum.digest();
                let values = [
                    record.table.as_bytes(),
                    &record.row_identity,
                    digest.as_bytes(),
                    &record.encoded,
                ];
                for (i, bytes) in values.into_iter().enumerate() {
                    *(*self.input).tts_values.add(i) =
                        bytes.into_datum().ok_or("invalid rebuild bytea")?;
                    *(*self.input).tts_isnull.add(i) = false;
                }
                pg_sys::ExecStoreVirtualTuple(self.input);
                pg_sys::tuplesort_puttupleslot(self.state, self.input);
                pg_sys::ExecClearTuple(self.input);
                Ok(record.encoded.len())
            })
        }
    }

    pub(super) fn perform(&mut self) {
        pgrx::check_for_interrupts!();
        unsafe { pg_sys::tuplesort_performsort(self.state) }
    }

    pub(super) fn rewind(&mut self) {
        unsafe {
            pg_sys::ExecClearTuple(self.output);
            pg_sys::tuplesort_rescan(self.state);
        }
    }

    pub(super) fn next(&mut self) -> Result<Option<SortedRecord<'_>>, String> {
        pgrx::check_for_interrupts!();
        // SAFETY: the exclusive borrow prevents a fetch, rescan or drop while
        // the returned slices are live. All inputs are inline bytea values.
        unsafe {
            let slot = self.output;
            pg_sys::ExecClearTuple(slot);
            if !pg_sys::tuplesort_gettupleslot(self.state, true, false, slot, null_mut()) {
                return Ok(None);
            }
            pg_sys::slot_getallattrs(slot);
            let bytes = |i: usize| {
                if *(*slot).tts_isnull.add(i) {
                    return Err("null rebuild sort attribute".to_string());
                }
                Ok(pgrx::varlena_to_byte_slice(
                    (*(*slot).tts_values.add(i)).cast_mut_ptr(),
                ))
            };
            Ok(Some(SortedRecord {
                table: bytes(0)?,
                identity: bytes(1)?,
                digest: bytes(2)?,
                encoded: bytes(3)?,
            }))
        }
    }
}

impl Drop for RecordSort {
    fn drop(&mut self) {
        // Slots may still reference sort storage on an early return.
        unsafe {
            for slot in [self.input, self.output] {
                if !slot.is_null() {
                    pg_sys::ExecDropSingleTupleTableSlot(slot);
                }
            }
            // tuplesort_end can flush a failed tape and raise a second ERROR.
            // On unwind PostgreSQL releases temp files via the transaction's
            // ResourceOwner and the SPI context frees the sort allocations.
            if !self.state.is_null() && !std::thread::panicking() {
                pg_sys::tuplesort_end(self.state);
            }
            if !self.desc.is_null() {
                pg_sys::FreeTupleDesc(self.desc);
            }
        }
    }
}
