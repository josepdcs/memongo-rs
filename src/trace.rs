//! `tracing` targets and dispatcher propagation.

use tracing::dispatcher;
use tracing::subscriber::NoSubscriber;

/// Target of memongo's own events.
pub(crate) const TARGET: &str = "memongo";
/// Target of the lines mongod prints.
pub(crate) const MONGOD_TARGET: &str = "memongo::mongod";

/// Makes `f` use the calling thread's subscriber on whatever thread runs it,
/// so that scoped (per-test, thread-local) subscribers get its events.
pub(crate) fn with_dispatcher<T>(f: impl FnOnce() -> T) -> impl FnOnce() -> T {
    let dispatch = dispatcher::get_default(Clone::clone);
    move || {
        // Installing the no-op subscriber would stop the events from reaching
        // the `log` crate and hide a global subscriber set later.
        if dispatch.is::<NoSubscriber>() {
            f()
        } else {
            dispatcher::with_default(&dispatch, f)
        }
    }
}
