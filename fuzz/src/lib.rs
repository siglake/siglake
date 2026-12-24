//! What the coverage-guided targets are made of: the functions that read bytes from outside or from a store, each held to what it
//! promises, on inputs a search grows. `src/bin/decoders.rs` is the program that searches; `tests/cases.rs` gives the same functions the
//! inputs that once were findings.

pub mod decoders;
pub mod logs;
pub mod postings;
#[cfg(feature = "reader")]
pub mod questions;
pub mod said;

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

/// The system's allocator, which counts what is asked of it: none of the programs has one of its own.
pub struct Counting;

static HELD: AtomicUsize = AtomicUsize::new(0);
static MOST: AtomicUsize = AtomicUsize::new(0);

fn taken(size: usize) {
    MOST.fetch_max(HELD.fetch_add(size, Relaxed) + size, Relaxed);
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        taken(layout.size());
        System.alloc(layout)
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        taken(layout.size());
        System.alloc_zeroed(layout)
    }

    unsafe fn dealloc(&self, at: *mut u8, layout: Layout) {
        HELD.fetch_sub(layout.size(), Relaxed);
        System.dealloc(at, layout)
    }

    unsafe fn realloc(&self, at: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        taken(size);
        HELD.fetch_sub(layout.size(), Relaxed);
        System.realloc(at, layout, size)
    }
}

/// `work`, which may ask for `most` bytes at a time at the most: what it asks for and does not touch counts, since a machine may refuse it.
pub fn within<T>(what: &str, most: usize, work: impl FnOnce() -> T) -> T {
    let before = HELD.load(Relaxed);
    MOST.store(before, Relaxed);
    let out = work();
    let asked = MOST.load(Relaxed).saturating_sub(before);
    assert!(asked <= most, "OUT-OF-PROPORTION {what}: {asked} bytes asked for, where {most} are enough");
    out
}

/// The bytes of an input taken as choices, from its front: nought when they are used up, so that every input is one.
pub struct Drawn<'a>(pub &'a [u8]);

impl<'a> Drawn<'a> {
    pub fn byte(&mut self) -> u8 {
        let Some((&byte, rest)) = self.0.split_first() else { return 0 };
        self.0 = rest;
        byte
    }

    pub fn below(&mut self, n: usize) -> usize {
        let high = if n > 256 { usize::from(self.byte()) << 8 } else { 0 };
        (high | usize::from(self.byte())) % n.max(1)
    }

    pub fn number(&mut self) -> u64 {
        let mut word = [0u8; 8];
        word.iter_mut().for_each(|byte| *byte = self.byte());
        u64::from_le_bytes(word)
    }

    /// The next so many bytes, or as many as there are.
    pub fn some(&mut self, n: usize) -> &'a [u8] {
        let (some, rest) = self.0.split_at(n.min(self.0.len()));
        self.0 = rest;
        some
    }

    pub fn done(&self) -> bool {
        self.0.is_empty()
    }
}

pub fn put_number(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push(value as u8 | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

/// Every target by its name, and what is told where one is not known.
pub type Target = fn(&[u8]);

pub const TARGETS: &[(&str, Target)] = &[
    ("requests", decoders::requests),
    ("json", decoders::json),
    ("said", said::said),
    ("wire", decoders::wire),
    ("manifests", decoders::manifests),
    ("tally", decoders::tally),
    ("packs", decoders::packs),
    ("keys", decoders::keys),
    ("index", postings::index),
    ("postings", postings::postings),
    ("log", logs::log),
    #[cfg(feature = "reader")]
    ("questions", questions::questions),
];

pub fn target(name: &str) -> Target {
    TARGETS.iter().find(|(known, _)| *known == name).unwrap_or_else(|| panic!("no target is called {name:?}: there are {}", TARGETS.iter().map(|t| t.0).collect::<Vec<_>>().join(", "))).1
}
