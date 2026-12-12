use std::sync::Arc;

use crate::BoxFuture;

/// Starts background tasks. In simulation, tasks are scheduled by the seeded
/// executor; in production by tokio.
pub trait Spawner: Send + Sync {
    /// Spawns a detached task. `name` is for tracing only and must not affect
    /// scheduling.
    fn spawn(&self, name: &'static str, task: BoxFuture<'static, ()>);
}

impl<T: Spawner + ?Sized> Spawner for Arc<T> {
    fn spawn(&self, name: &'static str, task: BoxFuture<'static, ()>) {
        (**self).spawn(name, task)
    }
}
