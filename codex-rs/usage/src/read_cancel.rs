//! A synchronous reader can outlive the async request that started it.
//! Attach cancellation to the request, never to its reusable snapshot.
use std::cell::RefCell;
use std::fs::File;
use std::fs::TryLockError;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use duckdb::Connection;
use duckdb::InterruptHandle;

use crate::Result;
use crate::StorageError;

#[derive(Default)]
struct Request {
    cancelled: AtomicBool,
    // A prepared window can be alive while its raw fallback runs.
    active: Mutex<Vec<Arc<InterruptHandle>>>,
}

thread_local! {
    static CURRENT: RefCell<Option<Arc<Request>>> = const { RefCell::new(None) };
}

/// Return a guard for the async caller and a closure for its blocking worker.
/// Dropping the guard interrupts only this request's queries. An abandoned
/// worker that has yet to start skips the read entirely and returns None.
pub fn cancellable_read<T>(
    read: impl FnOnce() -> T,
) -> (impl Drop + Send, impl FnOnce() -> Option<T>) {
    struct Guard(Arc<Request>);
    impl Drop for Guard {
        fn drop(&mut self) {
            self.0.cancelled.store(true, Ordering::Release);
            let active = self
                .0
                .active
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for handle in active.iter() {
                handle.interrupt();
            }
        }
    }

    // Blocking-pool threads are reused. Restore even on panic or nested reads.
    struct Scope(Option<Arc<Request>>);
    impl Drop for Scope {
        fn drop(&mut self) {
            CURRENT.replace(self.0.take());
        }
    }

    let request = Arc::new(Request::default());
    (Guard(Arc::clone(&request)), move || {
        let _scope = Scope(CURRENT.replace(Some(request)));
        check().ok()?;
        Some(read())
    })
}

/// Interrupting an idle DuckDB connection has no effect on a future query.
/// Check the latched signal between batches and at statement boundaries.
pub(crate) fn check() -> Result<()> {
    CURRENT.with_borrow(|request| check_request(request.as_deref()))
}

/// Carry only the caller's cancellation check into scoped reader threads.
/// Their own thread-local request is empty.
pub(crate) fn scoped_check() -> impl Fn() -> Result<()> + Sync {
    let request = CURRENT.with_borrow(Clone::clone);
    move || check_request(request.as_deref())
}

fn check_request(request: Option<&Request>) -> Result<()> {
    if request.is_some_and(|r| r.cancelled.load(Ordering::Acquire)) {
        return Err(StorageError::InvalidData("usage read cancelled".into()));
    }
    Ok(())
}

/// Preserve blocking locks for maintenance. A foreground read must be able
/// to abandon a contended pin even before it opens a query connection.
pub(crate) fn lock_shared(file: &File) -> std::io::Result<()> {
    if CURRENT.with_borrow(Option::is_none) {
        return file.lock_shared();
    }
    let mut delay = Duration::from_millis(1);
    loop {
        // Buffered journal readers automatically retry Interrupted errors.
        check().map_err(std::io::Error::other)?;
        match file.try_lock_shared() {
            Ok(()) => return Ok(()),
            Err(TryLockError::Error(error)) => return Err(error),
            Err(TryLockError::WouldBlock) => {
                std::thread::sleep(delay);
                delay = (delay * 2).min(Duration::from_millis(16));
            }
        }
    }
}

pub(crate) struct Registration(Option<(Arc<Request>, Arc<InterruptHandle>)>);

/// Unregister under the same lock as interruption before closing the connection.
impl Drop for Registration {
    fn drop(&mut self) {
        if let Some((request, handle)) = &self.0 {
            request
                .active
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .retain(|registered| !Arc::ptr_eq(registered, handle));
        }
    }
}

pub(crate) fn register(connection: &Connection) -> Result<Registration> {
    let Some(request) = CURRENT.with_borrow(Clone::clone) else {
        return Ok(Registration(None));
    };
    let handle = connection.interrupt_handle();
    {
        let mut active = request
            .active
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        check()?;
        active.push(Arc::clone(&handle));
    }
    Ok(Registration(Some((request, handle))))
}

/// Run independent statements against the same pinned database and memory
/// pool. The second connection can see committed tables, never the first
/// connection's temporary objects. Join before releasing the owning connection.
pub(crate) fn parallel<T, U: Send>(
    connection: &Connection,
    primary: impl FnOnce() -> Result<T>,
    secondary: impl FnOnce(&Connection) -> Result<U> + Send,
) -> Result<(T, U)> {
    check()?;
    let sibling = connection
        .try_clone()
        .map_err(crate::reader_query::query_error)?;
    parallel_read(primary, move || {
        let _registration = register(&sibling)?;
        check()?;
        secondary(&sibling)
    })
}

/// Run a non-SQL reader under the same request without opening another
/// database connection. Both branches finish before their inputs are released.
pub(crate) fn parallel_read<T, U: Send>(
    primary: impl FnOnce() -> Result<T>,
    secondary: impl FnOnce() -> Result<U> + Send,
) -> Result<(T, U)> {
    check()?;
    let request = CURRENT.with_borrow(Clone::clone);
    std::thread::scope(|scope| {
        let handle = std::thread::Builder::new()
            .name("usage-review-query".into())
            .spawn_scoped(scope, move || {
                // A fresh scoped thread exits at join. Its cancellation latch
                // covers both already running and yet-to-start statements.
                CURRENT.set(request);
                check()?;
                secondary()
            })?;
        let first = primary();
        let second = handle
            .join()
            .map_err(|_| StorageError::Columnar("parallel review query failed".into()))?;
        check()?;
        Ok((first?, second?))
    })
}
