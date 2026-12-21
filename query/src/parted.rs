//! What a cache has let go of and has not freed yet.

/// What was taken out of a cache of footers or of directories, to be freed
/// by whoever let go of it once the cache's lock is released.
///
/// Freeing is the long part of letting go: of a thousand footers, a
/// quarter of a second. Whoever asks the cache for something meanwhile, a
/// question at its beginning or a scan that wants a footer, waits for the
/// cache's lock, and so waits for the entries to be taken out of a map and
/// for nothing else. What was let go of is freed where this is dropped.
#[must_use = "what a cache let go of is freed where this is dropped"]
#[derive(Default)]
pub struct Parted(Vec<Box<dyn std::any::Any + Send>>);

impl Parted {
    /// `gone`, taken out of a cache.
    pub(crate) fn of<T: Send + 'static>(gone: T) -> Parted {
        Parted(vec![Box::new(gone)])
    }

    /// And what another cache let go of, freed with it.
    pub fn add(&mut self, more: Parted) {
        self.0.extend(more.0);
    }
}

impl std::fmt::Debug for Parted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Parted({})", self.0.len())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use super::Parted;

    /// What is taken out of a cache is alive until what holds it is
    /// dropped, each part of it.
    #[test]
    fn what_was_let_go_of_is_freed_where_it_is_dropped() {
        let cache = Mutex::new(vec![Arc::new(1u8), Arc::new(2u8)]);
        let weak: Vec<_> = cache.lock().unwrap().iter().map(Arc::downgrade).collect();
        let mut gone = Parted::of(std::mem::take(&mut *cache.lock().unwrap()));
        let other = Arc::new(3u8);
        let third = Arc::downgrade(&other);
        gone.add(Parted::of(other));
        assert!(cache.try_lock().is_ok() && weak.iter().chain([&third]).all(|held| held.upgrade().is_some()));
        drop(gone);
        assert!(weak.iter().chain([&third]).all(|held| held.upgrade().is_none()));
    }
}
