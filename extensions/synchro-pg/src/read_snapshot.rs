use std::any::TypeId;
use std::cell::RefCell;
use std::collections::HashMap;
use std::ffi::CString;
use std::marker::PhantomData;
use std::os::raw::c_char;

use pgrx::datum::{DatumWithOid, FromDatum};
use pgrx::pg_sys;
use pgrx::spi::{Spi, SpiError, SpiResult};

/// Pins one registered PostgreSQL MVCC snapshot for read-only SPI queries inside
/// a READ COMMITTED function, even after row locks or prior writes assigned a
/// transaction ID. Releasing or dropping the guard always pops and unregisters
/// the snapshot.
pub(crate) struct PinnedReadSnapshot<'a> {
    snapshot: pg_sys::Snapshot,
    active: bool,
    _marker: PhantomData<&'a ()>,
}

impl<'a> PinnedReadSnapshot<'a> {
    pub(crate) fn capture<'conn>(_client: &'a pgrx::spi::SpiClient<'conn>) -> Self {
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

    pub(crate) fn select<'s, 'mcx>(
        &'s self,
        query: &str,
        args: &[DatumWithOid<'mcx>],
    ) -> SpiResult<SnapshotTable<'s>> {
        if !self.active {
            return Err(SpiError::InvalidPosition);
        }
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
                    nulls.as_mut_ptr(),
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
        Ok(SnapshotTable {
            tuptable,
            len,
            columns: RefCell::default(),
            _snapshot: PhantomData,
        })
    }

    /// Streams a read-only query under the pinned snapshot in bounded cursor
    /// chunks, freeing PostgreSQL's `SPITupleTable` after every chunk.
    pub(crate) fn for_each_chunk<'mcx, E, F>(
        &self,
        query: &str,
        args: &[DatumWithOid<'mcx>],
        mut chunk_size: i64,
        mut on_chunk: F,
    ) -> SpiResult<Result<(), E>>
    where
        F: FnMut(&SnapshotTable<'_>) -> Result<i64, E>,
    {
        if !self.active || chunk_size <= 0 {
            return Err(SpiError::InvalidPosition);
        }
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
        let portal = unsafe {
            pg_sys::SPI_cursor_open_with_args(
                std::ptr::null_mut(),
                cmd.as_ptr(),
                args.len() as i32,
                argtypes.as_mut_ptr(),
                datums.as_mut_ptr(),
                nulls.as_mut_ptr(),
                true,
                0,
            )
        };
        if portal.is_null() {
            return Err(SpiError::InvalidPosition);
        }
        struct PortalGuard(pg_sys::Portal);
        impl Drop for PortalGuard {
            fn drop(&mut self) {
                if !self.0.is_null() {
                    unsafe {
                        pg_sys::SPI_cursor_close(self.0);
                    }
                    self.0 = std::ptr::null_mut();
                }
            }
        }
        let _portal_guard = PortalGuard(portal);

        loop {
            let table = unsafe {
                pg_sys::SPI_tuptable = std::ptr::null_mut();
                pg_sys::SPI_cursor_fetch(portal, true, chunk_size);
                let tuptable = pg_sys::SPI_tuptable;
                let count = if tuptable.is_null() {
                    0
                } else {
                    (*tuptable).numvals as usize
                };
                SnapshotTable {
                    tuptable,
                    len: count,
                    columns: RefCell::default(),
                    _snapshot: PhantomData,
                }
            };
            if table.len() == 0 {
                break;
            }
            // The consumer sizes the next fetch from the observed row width.
            chunk_size = match on_chunk(&table) {
                Ok(size) if size > 0 => size,
                Ok(_) => return Err(SpiError::InvalidPosition),
                Err(err) => return Ok(Err(err)),
            };
            // `table` drops here, immediately freeing `SPITupleTable` before the next fetch.
        }
        Ok(Ok(()))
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

/// Owned Rust types that can be safely decoded from a PostgreSQL SPI datum
/// after verifying the exact column OID. Borrowed types are excluded by design
/// so decoded values cannot retain pointers into `SPITupleTable`.
pub(crate) trait SnapshotOwnedValue: FromDatum + 'static {
    fn is_compatible_oid(oid: pg_sys::Oid) -> bool;
}

impl SnapshotOwnedValue for String {
    fn is_compatible_oid(oid: pg_sys::Oid) -> bool {
        matches!(
            oid,
            pg_sys::TEXTOID | pg_sys::VARCHAROID | pg_sys::BPCHAROID
        )
    }
}

impl SnapshotOwnedValue for bool {
    fn is_compatible_oid(oid: pg_sys::Oid) -> bool {
        oid == pg_sys::BOOLOID
    }
}

impl SnapshotOwnedValue for i16 {
    fn is_compatible_oid(oid: pg_sys::Oid) -> bool {
        oid == pg_sys::INT2OID
    }
}

impl SnapshotOwnedValue for i32 {
    fn is_compatible_oid(oid: pg_sys::Oid) -> bool {
        oid == pg_sys::INT4OID
    }
}

impl SnapshotOwnedValue for i64 {
    fn is_compatible_oid(oid: pg_sys::Oid) -> bool {
        oid == pg_sys::INT8OID
    }
}

impl SnapshotOwnedValue for Vec<u8> {
    fn is_compatible_oid(oid: pg_sys::Oid) -> bool {
        oid == pg_sys::BYTEAOID
    }
}

impl SnapshotOwnedValue for pgrx::JsonB {
    fn is_compatible_oid(oid: pg_sys::Oid) -> bool {
        oid == pg_sys::JSONBOID
    }
}

pub(crate) struct SnapshotTable<'s> {
    tuptable: *mut pg_sys::SPITupleTable,
    len: usize,
    // Column metadata is valid only for this tuple descriptor. Include the
    // Rust type so a second reader cannot bypass the compatible OID check.
    columns: RefCell<HashMap<String, (TypeId, i32, pg_sys::Oid)>>,
    _snapshot: PhantomData<&'s ()>,
}

impl<'s> SnapshotTable<'s> {
    pub(crate) fn len(&self) -> usize {
        self.len
    }

    /// Check the projection once per cursor fetch before using 1-based ordinals.
    pub(crate) fn check_columns(&self, names: &[&str]) -> SpiResult<()> {
        if self.tuptable.is_null() {
            return Err(SpiError::InvalidPosition);
        }
        let desc = unsafe { (*self.tuptable).tupdesc };
        if unsafe { (*desc).natts } as usize != names.len() {
            return Err(SpiError::InvalidPosition);
        }
        for (index, name) in names.iter().enumerate() {
            let name = CString::new(*name).map_err(|_| SpiError::InvalidPosition)?;
            if unsafe { pg_sys::SPI_fnumber(desc, name.as_ptr()) } != index as i32 + 1 {
                return Err(SpiError::InvalidPosition);
            }
        }
        Ok(())
    }

    pub(crate) fn first(&self) -> Option<SnapshotRow<'_, 's>> {
        if self.len == 0 || self.tuptable.is_null() {
            None
        } else {
            Some(SnapshotRow {
                table: self,
                index: 0,
            })
        }
    }

    pub(crate) fn iter(&self) -> SnapshotTableIter<'_, 's> {
        SnapshotTableIter {
            table: self,
            index: 0,
        }
    }
}

impl Drop for SnapshotTable<'_> {
    fn drop(&mut self) {
        if !self.tuptable.is_null() {
            unsafe {
                pg_sys::SPI_freetuptable(self.tuptable);
            }
            self.tuptable = std::ptr::null_mut();
        }
    }
}

pub(crate) struct SnapshotTableIter<'a, 's> {
    table: &'a SnapshotTable<'s>,
    index: usize,
}

impl<'a, 's> Iterator for SnapshotTableIter<'a, 's> {
    type Item = SnapshotRow<'a, 's>;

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

impl<'a, 's> IntoIterator for &'a SnapshotTable<'s> {
    type Item = SnapshotRow<'a, 's>;
    type IntoIter = SnapshotTableIter<'a, 's>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

pub(crate) struct SnapshotRow<'a, 's> {
    table: &'a SnapshotTable<'s>,
    index: usize,
}

impl SnapshotRow<'_, '_> {
    pub(crate) fn get_by_name<T: SnapshotOwnedValue, S: AsRef<str>>(
        &self,
        name: S,
    ) -> SpiResult<Option<T>> {
        if self.table.tuptable.is_null() || self.index >= self.table.len {
            return Err(SpiError::InvalidPosition);
        }
        let name = name.as_ref();
        let tupdesc = unsafe { (*self.table.tuptable).tupdesc };
        let cached = self.table.columns.borrow().get(name).copied();
        let (fnumber, type_oid) = match cached {
            Some((ty, index, oid)) if ty == TypeId::of::<T>() => (index, oid),
            _ => {
                let col_name = CString::new(name).map_err(|_| SpiError::InvalidPosition)?;
                let index = unsafe { pg_sys::SPI_fnumber(tupdesc, col_name.as_ptr()) };
                if index <= 0 {
                    return Err(SpiError::InvalidPosition);
                }
                let oid = unsafe { pg_sys::SPI_gettypeid(tupdesc, index) };
                if !T::is_compatible_oid(oid) {
                    return Err(SpiError::InvalidPosition);
                }
                self.table
                    .columns
                    .borrow_mut()
                    .insert(name.to_owned(), (TypeId::of::<T>(), index, oid));
                (index, oid)
            }
        };
        self.decode(fnumber, type_oid)
    }

    pub(crate) fn get<T: SnapshotOwnedValue>(&self, column: i32) -> SpiResult<Option<T>> {
        let desc = unsafe { (*self.table.tuptable).tupdesc };
        if column <= 0 || column > unsafe { (*desc).natts } {
            return Err(SpiError::InvalidPosition);
        }
        // SAFETY: the index was checked against this fetch's live descriptor.
        #[cfg(feature = "pg18")]
        let oid = unsafe { (*pg_sys::TupleDescAttr(desc, column - 1)).atttypid };
        #[cfg(not(feature = "pg18"))]
        let oid =
            unsafe { (*desc).attrs.as_slice((*desc).natts as usize)[column as usize - 1].atttypid };
        if !T::is_compatible_oid(oid) {
            return Err(SpiError::InvalidPosition);
        }
        self.decode(column, oid)
    }

    fn decode<T: SnapshotOwnedValue>(
        &self,
        fnumber: i32,
        type_oid: pg_sys::Oid,
    ) -> SpiResult<Option<T>> {
        let tupdesc = unsafe { (*self.table.tuptable).tupdesc };
        unsafe {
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
