use std::ffi::CString;
use std::marker::PhantomData;
use std::os::raw::c_char;

use pgrx::datum::{DatumWithOid, FromDatum, IntoDatum};
use pgrx::pg_sys;
use pgrx::spi::{Spi, SpiError, SpiResult};

/// Pins one registered PostgreSQL MVCC snapshot for read-only SPI queries inside
/// a READ COMMITTED function, even after row locks or prior writes assigned a
/// transaction ID. Releasing or dropping the guard always pops and unregisters
/// the snapshot.
pub(crate) struct PinnedReadSnapshot<'conn> {
    snapshot: pg_sys::Snapshot,
    active: bool,
    _marker: PhantomData<&'conn ()>,
}

impl<'conn> PinnedReadSnapshot<'conn> {
    pub(crate) fn capture(_client: &'conn pgrx::spi::SpiClient<'conn>) -> Self {
        unsafe {
            let snapshot = pg_sys::RegisterSnapshot(pg_sys::GetTransactionSnapshot());
            pg_sys::PushActiveSnapshot(snapshot);
            Self {
                snapshot,
                active: true,
                _marker: PhantomData,
            }
        }
    }

    pub(crate) fn select<'mcx>(
        &self,
        query: &str,
        args: &[DatumWithOid<'mcx>],
    ) -> SpiResult<SnapshotTable> {
        let cmd = CString::new(query).map_err(|_| SpiError::InvalidPosition)?;
        let mut argtypes = Vec::with_capacity(args.len());
        let mut datums = Vec::with_capacity(args.len());
        let mut nulls = Vec::with_capacity(args.len());
        for arg in args {
            argtypes.push(arg.oid());
            match arg.datum() {
                Some(datum) => {
                    datums.push(datum.sans_lifetime());
                    nulls.push(b' ' as c_char);
                }
                None => {
                    datums.push(pg_sys::Datum::from(0usize));
                    nulls.push(b'n' as c_char);
                }
            }
        }

        let status = unsafe {
            pg_sys::SPI_tuptable = std::ptr::null_mut();
            if args.is_empty() {
                pg_sys::SPI_execute(cmd.as_ptr(), true, 0)
            } else {
                pg_sys::SPI_execute_with_args(
                    cmd.as_ptr(),
                    args.len() as i32,
                    argtypes.as_mut_ptr(),
                    datums.as_mut_ptr(),
                    nulls.as_ptr(),
                    true,
                    0,
                )
            }
        };
        Spi::check_status(status)?;

        let (tuptable, len) = unsafe {
            let table = pg_sys::SPI_tuptable;
            let count = if table.is_null() {
                0
            } else {
                (*table).numvals as usize
            };
            (table, count)
        };
        Ok(SnapshotTable { tuptable, len })
    }

    pub(crate) fn release(mut self) {
        self.release_inner();
    }

    fn release_inner(&mut self) {
        if self.active {
            self.active = false;
            unsafe {
                pg_sys::PopActiveSnapshot();
                pg_sys::UnregisterSnapshot(self.snapshot);
            }
        }
    }
}

impl Drop for PinnedReadSnapshot<'_> {
    fn drop(&mut self) {
        self.release_inner();
    }
}

pub(crate) struct SnapshotTable {
    tuptable: *mut pg_sys::SPITupleTable,
    len: usize,
}

impl SnapshotTable {
    pub(crate) fn len(&self) -> usize {
        self.len
    }

    pub(crate) fn first(&self) -> Option<SnapshotRow<'_>> {
        if self.len == 0 || self.tuptable.is_null() {
            None
        } else {
            Some(SnapshotRow {
                table: self,
                index: 0,
            })
        }
    }

    pub(crate) fn iter(&self) -> SnapshotTableIter<'_> {
        SnapshotTableIter {
            table: self,
            index: 0,
        }
    }
}

impl Drop for SnapshotTable {
    fn drop(&mut self) {
        if !self.tuptable.is_null() {
            unsafe {
                pg_sys::SPI_freetuptable(self.tuptable);
            }
            self.tuptable = std::ptr::null_mut();
        }
    }
}

pub(crate) struct SnapshotTableIter<'a> {
    table: &'a SnapshotTable,
    index: usize,
}

impl<'a> Iterator for SnapshotTableIter<'a> {
    type Item = SnapshotRow<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.index >= self.table.len || self.table.tuptable.is_null() {
            return None;
        }
        let row = SnapshotRow {
            table: self.table,
            index: self.index,
        };
        self.index += 1;
        Some(row)
    }
}

impl<'a> IntoIterator for &'a SnapshotTable {
    type Item = SnapshotRow<'a>;
    type IntoIter = SnapshotTableIter<'a>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

pub(crate) struct SnapshotRow<'a> {
    table: &'a SnapshotTable,
    index: usize,
}

impl SnapshotRow<'_> {
    pub(crate) fn get_by_name<T: IntoDatum + FromDatum, S: AsRef<str>>(
        &self,
        name: S,
    ) -> SpiResult<Option<T>> {
        if self.table.tuptable.is_null() || self.index >= self.table.len {
            return Err(SpiError::InvalidPosition);
        }
        let col_name = CString::new(name.as_ref()).map_err(|_| SpiError::InvalidPosition)?;
        unsafe {
            let tupdesc = (*self.table.tuptable).tupdesc;
            let fnumber = pg_sys::SPI_fnumber(tupdesc, col_name.as_ptr());
            if fnumber <= 0 {
                return Err(SpiError::InvalidPosition);
            }
            let type_oid = pg_sys::SPI_gettypeid(tupdesc, fnumber);
            let heap_tuple = *(*self.table.tuptable).vals.add(self.index);
            let mut is_null = false;
            let datum = pg_sys::SPI_getbinval(heap_tuple, tupdesc, fnumber, &mut is_null);
            if is_null {
                return Ok(None);
            }
            Ok(T::from_polymorphic_datum(datum, false, type_oid))
        }
    }
}
