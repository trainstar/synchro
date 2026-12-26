//! Commit hints only. WAL decoding and durable progress determine what to apply.
use pg_sys::XactEvent;
use pgrx::prelude::*;
use std::ptr;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

#[repr(C)]
struct WorkerWakeState {
    database_oid: AtomicU32,
    dirty: AtomicBool,
    condition: pg_sys::ConditionVariable,
}

// PostgreSQL runs the hooks and transaction callbacks on the backend main thread.
// Only the allocation pointed to by STATE is shared across processes.
static mut STATE: *mut WorkerWakeState = ptr::null_mut();
static mut PREVIOUS_REQUEST: pg_sys::shmem_request_hook_type = None;
static mut PREVIOUS_STARTUP: pg_sys::shmem_startup_hook_type = None;
static mut REGISTERED: bool = false;
static mut PENDING: bool = false;

pub(super) fn register() {
    unsafe {
        PREVIOUS_REQUEST = pg_sys::shmem_request_hook;
        pg_sys::shmem_request_hook = Some(request);
        PREVIOUS_STARTUP = pg_sys::shmem_startup_hook;
        pg_sys::shmem_startup_hook = Some(startup);
    }
}

#[pg_guard]
unsafe extern "C-unwind" fn request() {
    unsafe {
        if let Some(previous) = PREVIOUS_REQUEST {
            previous();
        }
        pg_sys::RequestAddinShmemSpace(size_of::<WorkerWakeState>());
    }
}

#[pg_guard]
unsafe extern "C-unwind" fn startup() {
    unsafe {
        if let Some(previous) = PREVIOUS_STARTUP {
            previous();
        }
        // AddinShmemInitLock is a C macro at index 21 on PG16 through PG18.
        let lock = &raw mut (*pg_sys::MainLWLockArray.add(21)).lock;
        pg_sys::LWLockAcquire(lock, pg_sys::LWLockMode::LW_EXCLUSIVE);
        let mut found = false;
        STATE = pg_sys::ShmemInitStruct(
            c"synchro WAL worker wake".as_ptr(),
            size_of::<WorkerWakeState>(),
            &mut found,
        )
        .cast();
        if !found {
            (&raw mut (*STATE).database_oid).write(AtomicU32::new(0));
            (&raw mut (*STATE).dirty).write(AtomicBool::new(false));
            pg_sys::ConditionVariableInit(&raw mut (*STATE).condition);
        }
        pg_sys::LWLockRelease(lock);
    }
}

pub(super) fn mark_captured() {
    unsafe {
        if STATE.is_null() || PENDING {
            return;
        }
        if !REGISTERED {
            pg_sys::RegisterXactCallback(Some(on_transaction), ptr::null_mut());
            REGISTERED = true;
        }
        // A savepoint rollback can leave a harmless extra hint at top-level commit.
        PENDING = true;
    }
}

fn should_signal(event: XactEvent::Type, pending: &mut bool) -> bool {
    match event {
        XactEvent::XACT_EVENT_COMMIT => std::mem::take(pending),
        XactEvent::XACT_EVENT_ABORT | XactEvent::XACT_EVENT_PREPARE => {
            *pending = false;
            false
        }
        _ => false,
    }
}

unsafe extern "C-unwind" fn on_transaction(event: XactEvent::Type, _: *mut std::ffi::c_void) {
    // Registered only in a backend with an attached state. No fallible work at commit.
    unsafe {
        let mut pending = PENDING;
        let signal = should_signal(event, &mut pending);
        PENDING = pending;
        if signal
            && (*STATE).database_oid.load(Ordering::Acquire) == pg_sys::MyDatabaseId.to_u32()
            && !(*STATE).dirty.swap(true, Ordering::AcqRel)
        {
            pg_sys::ConditionVariableSignal(&raw mut (*STATE).condition);
        }
    }
}

pub(super) fn publish_database() {
    unsafe {
        assert!(!STATE.is_null(), "worker wake state unavailable");
        (*STATE)
            .database_oid
            .store(pg_sys::MyDatabaseId.to_u32(), Ordering::Release);
    }
}

pub(super) fn wait(timeout_ms: i32) {
    // Only called by the worker after publishing its database.
    unsafe {
        let cv = &raw mut (*STATE).condition;
        pg_sys::ConditionVariablePrepareToSleep(cv);
        if !(*STATE).dirty.load(Ordering::Acquire) {
            pg_sys::ConditionVariableTimedSleep(cv, timeout_ms.into(), pg_sys::PG_WAIT_EXTENSION);
        }
        pg_sys::ConditionVariableCancelSleep();
    }
}

pub(super) fn consume() -> bool {
    unsafe { (*STATE).dirty.swap(false, Ordering::AcqRel) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_captured_top_level_commit_signals_once() {
        let mut pending = false;
        assert!(!should_signal(XactEvent::XACT_EVENT_COMMIT, &mut pending));
        pending = true;
        assert!(!should_signal(
            XactEvent::XACT_EVENT_PRE_COMMIT,
            &mut pending
        ));
        assert!(should_signal(XactEvent::XACT_EVENT_COMMIT, &mut pending));
        assert!(!should_signal(XactEvent::XACT_EVENT_COMMIT, &mut pending));
        for event in [XactEvent::XACT_EVENT_ABORT, XactEvent::XACT_EVENT_PREPARE] {
            pending = true;
            assert!(!should_signal(event, &mut pending));
            assert!(!should_signal(XactEvent::XACT_EVENT_COMMIT, &mut pending));
        }
    }
}
