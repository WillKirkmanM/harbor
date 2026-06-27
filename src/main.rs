use std::collections::HashSet;
use std::hash::Hash;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

pub trait HarborItem: Sized {
    type Key: Eq + Hash + Clone;

    fn key(&self) -> Self::Key;

    fn merge(old: Self, new: Self) -> Merge<Self> {
        Merge::Replace(new)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Merge<T> {
    KeepOld,
    Replace(T),
    Combine(T),
    EmitBoth(T, T),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Overflow {
    RejectNew,
    DropOldest,
    DropNewest,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Config {
    pub dock_capacity: usize,
    pub overflow: Overflow,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            dock_capacity: 64,
            overflow: Overflow::DropOldest,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Offer {
    Inserted,
    Merged,
    EmittedBoth,
    DroppedOldest,
    DroppedNewest,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reject {
    Sealed,
    Full,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rejected<T> {
    pub reason: Reject,
    pub item: T,
}

#[derive(Debug)]
pub struct Harbor<T: HarborItem> {
    inner: Arc<Inner<T>>,
}

#[derive(Debug)]
pub struct Dock<T: HarborItem> {
    inner: Arc<Inner<T>>,
    dock: Arc<DockState<T>>,
    id: usize,
}

#[derive(Debug)]
struct Inner<T: HarborItem> {
    config: Mutex<Config>,
    docks: Mutex<Vec<Arc<DockState<T>>>>,
    sealed: AtomicBool,
    offered: AtomicU64,
    inserted: AtomicU64,
    merged: AtomicU64,
    dropped: AtomicU64,
    rejected: AtomicU64,
    drained: AtomicU64,
}

#[derive(Debug)]
struct DockState<T: HarborItem> {
    items: Mutex<Vec<T>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Batch<T> {
    pub items: Vec<Drained<T>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Drained<T> {
    pub dock_id: usize,
    pub item: T,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stats {
    pub docks: usize,
    pub queued: usize,
    pub offered: u64,
    pub inserted: u64,
    pub merged: u64,
    pub dropped: u64,
    pub rejected: u64,
    pub drained: u64,
    pub sealed: bool,
}

impl<T: HarborItem> Harbor<T> {
    pub fn new(config: Config) -> Self {
        assert!(config.dock_capacity > 0, "dock_capacity must be greater than zero");

        Self {
            inner: Arc::new(Inner {
                config: Mutex::new(config),
                docks: Mutex::new(Vec::new()),
                sealed: AtomicBool::new(false),
                offered: AtomicU64::new(0),
                inserted: AtomicU64::new(0),
                merged: AtomicU64::new(0),
                dropped: AtomicU64::new(0),
                rejected: AtomicU64::new(0),
                drained: AtomicU64::new(0),
            }),
        }
    }

    pub fn dock(&self) -> Dock<T> {
        let mut docks = self.inner.docks.lock().unwrap();
        let id = docks.len();
        let dock = Arc::new(DockState {
            items: Mutex::new(Vec::new()),
        });

        docks.push(Arc::clone(&dock));

        Dock {
            inner: Arc::clone(&self.inner),
            dock,
            id,
        }
    }

    pub fn set_overflow(&self, overflow: Overflow) {
        self.inner.config.lock().unwrap().overflow = overflow;
    }

    pub fn seal(&self) {
        self.inner.sealed.store(true, Ordering::Release);
    }

    pub fn is_sealed(&self) -> bool {
        self.inner.sealed.load(Ordering::Acquire)
    }

    pub fn drain(&self) -> Batch<T> {
        self.drain_limit(usize::MAX)
    }

    pub fn drain_limit(&self, limit: usize) -> Batch<T> {
        let docks = self.inner.docks.lock().unwrap().clone();
        let mut items = Vec::new();

        for (dock_id, dock) in docks.into_iter().enumerate() {
            if items.len() >= limit {
                break;
            }

            let remaining = limit - items.len();
            let mut local = dock.items.lock().unwrap();
            let take = remaining.min(local.len());

            for item in local.drain(0..take) {
                items.push(Drained { dock_id, item });
            }
        }

        self.inner
            .drained
            .fetch_add(items.len() as u64, Ordering::AcqRel);

        Batch { items }
    }

    pub fn is_empty(&self) -> bool {
        self.inner
            .docks
            .lock()
            .unwrap()
            .iter()
            .all(|dock| dock.items.lock().unwrap().is_empty())
    }

    pub fn stats(&self) -> Stats {
        let docks = self.inner.docks.lock().unwrap();
        let queued = docks
            .iter()
            .map(|dock| dock.items.lock().unwrap().len())
            .sum();

        Stats {
            docks: docks.len(),
            queued,
            offered: self.inner.offered.load(Ordering::Acquire),
            inserted: self.inner.inserted.load(Ordering::Acquire),
            merged: self.inner.merged.load(Ordering::Acquire),
            dropped: self.inner.dropped.load(Ordering::Acquire),
            rejected: self.inner.rejected.load(Ordering::Acquire),
            drained: self.inner.drained.load(Ordering::Acquire),
            sealed: self.is_sealed(),
        }
    }
}

impl<T: HarborItem> Default for Harbor<T> {
    fn default() -> Self {
        Self::new(Config::default())
    }
}

impl<T: HarborItem> Clone for Harbor<T> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<T: HarborItem> Dock<T> {
    pub fn id(&self) -> usize {
        self.id
    }

    pub fn offer(&self, item: T) -> Result<Offer, Rejected<T>> {
        self.inner.offered.fetch_add(1, Ordering::AcqRel);

        if self.inner.sealed.load(Ordering::Acquire) {
            self.inner.rejected.fetch_add(1, Ordering::AcqRel);
            return Err(Rejected {
                reason: Reject::Sealed,
                item,
            });
        }

        let config = *self.inner.config.lock().unwrap();
        let mut items = self.dock.items.lock().unwrap();

        if let Some(index) = items.iter().position(|old| old.key() == item.key()) {
            let old = items.remove(index);
            match T::merge(old, item) {
                Merge::KeepOld => {
                    self.inner.merged.fetch_add(1, Ordering::AcqRel);
                    return Ok(Offer::Merged);
                }
                Merge::Replace(next) | Merge::Combine(next) => {
                    items.push(next);
                    self.inner.merged.fetch_add(1, Ordering::AcqRel);
                    return Ok(Offer::Merged);
                }
                Merge::EmitBoth(a, b) => {
                    items.push(a);
                    return self.push_new(items, b, config, Offer::EmittedBoth);
                }
            }
        }

        self.push_new(items, item, config, Offer::Inserted)
    }

    fn push_new(
        &self,
        mut items: std::sync::MutexGuard<'_, Vec<T>>,
        item: T,
        config: Config,
        inserted_offer: Offer,
    ) -> Result<Offer, Rejected<T>> {
        if items.len() < config.dock_capacity {
            items.push(item);
            self.inner.inserted.fetch_add(1, Ordering::AcqRel);
            return Ok(inserted_offer);
        }

        match config.overflow {
            Overflow::RejectNew => {
                self.inner.rejected.fetch_add(1, Ordering::AcqRel);
                Err(Rejected {
                    reason: Reject::Full,
                    item,
                })
            }
            Overflow::DropNewest => {
                self.inner.dropped.fetch_add(1, Ordering::AcqRel);
                Ok(Offer::DroppedNewest)
            }
            Overflow::DropOldest => {
                items.remove(0);
                items.push(item);
                self.inner.dropped.fetch_add(1, Ordering::AcqRel);
                self.inner.inserted.fetch_add(1, Ordering::AcqRel);
                Ok(Offer::DroppedOldest)
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Event {
    key: &'static str,
    value: u64,
    edge: bool,
}

impl HarborItem for Event {
    type Key = &'static str;

    fn key(&self) -> Self::Key {
        self.key
    }

    fn merge(old: Self, new: Self) -> Merge<Self> {
        if old.edge || new.edge {
            Merge::EmitBoth(old, new)
        } else {
            Merge::Replace(new)
        }
    }
}

fn main() {
    let harbor = Harbor::<Event>::new(Config {
        dock_capacity: 3,
        overflow: Overflow::DropOldest,
    });

    let a = harbor.dock();
    let b = harbor.dock();

    a.offer(Event {
        key: "mouse",
        value: 10,
        edge: false,
    })
    .unwrap();

    a.offer(Event {
        key: "mouse",
        value: 11,
        edge: false,
    })
    .unwrap();

    a.offer(Event {
        key: "close",
        value: 1,
        edge: true,
    })
    .unwrap();

    a.offer(Event {
        key: "close",
        value: 2,
        edge: true,
    })
    .unwrap();

    b.offer(Event {
        key: "resize",
        value: 800,
        edge: false,
    })
    .unwrap();

    b.offer(Event {
        key: "resize",
        value: 1024,
        edge: false,
    })
    .unwrap();

    let batch = harbor.drain();

    let mut seen = HashSet::new();
    for drained in &batch.items {
        println!(
            "dock={} key={} value={} edge={}",
            drained.dock_id, drained.item.key, drained.item.value, drained.item.edge
        );
        seen.insert((drained.item.key, drained.item.value));
    }

    assert!(seen.contains(&("mouse", 11)));
    assert!(seen.contains(&("close", 1)));
    assert!(seen.contains(&("close", 2)));
    assert!(seen.contains(&("resize", 1024)));
    assert!(harbor.is_empty());

    harbor.seal();

    let rejected = a
        .offer(Event {
            key: "late",
            value: 99,
            edge: false,
        })
        .unwrap_err();

    assert_eq!(rejected.reason, Reject::Sealed);

    println!("{:?}", harbor.stats());
}