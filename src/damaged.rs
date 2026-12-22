//! What is read back from a store or a disk, damaged on purpose.
//!
//! A request that is not what it should be is its sender's doing, and has
//! tests of its own (`malformed.rs`). What a server, a merge or a reader
//! reads back it wrote itself: an index, a file's keys, a tally, a
//! manifest, a term pack. It reads them from a store that may hand back
//! less than was stored, or other bytes, and a file cut short that reads as
//! a shorter good one is rows gone with nothing to say so.
//!
//! Each format's own test gives [`damaged`] something written, what reads
//! it whole, and the places it knows of. It is read cut short, at every
//! length where it is small and else at its first and last lengths, at the
//! places named and at lengths drawn from a seed, and with one bit changed
//! at places chosen the same way ([`plan`]). What reads it may refuse. It
//! may not stop the program, and the test says of every copy that was read
//! as something whether that is allowed.

/// Numbers in an order that is the same at every run.
struct Drawn(u64);

impl Drawn {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        (self.0.wrapping_mul(0x2545_f491_4f6c_dd1d) % n.max(1) as u64) as usize
    }
}

/// What became of the damaged copies of one written thing.
pub(crate) struct Damaged<T> {
    /// The copies that were refused.
    pub refused: usize,
    /// The lengths at which a copy cut short was read as something.
    pub cut_and_read: Vec<usize>,
    /// The bytes at which a copy with a bit changed was read as what was
    /// written: the bit says nothing.
    pub changed_and_same: Vec<usize>,
    /// The bytes at which one was read as something else, and as what.
    pub changed_and_other: Vec<(usize, T)>,
    /// The copies whose reading panicked.
    pub stopped: Vec<String>,
}

impl<T> Damaged<T> {
    /// Every copy was refused, and some were made.
    pub fn all_refused(&self) -> bool {
        self.refused > 0 && self.cut_and_read.is_empty() && self.changed_and_same.is_empty() && self.changed_and_other.is_empty() && self.stopped.is_empty()
    }

    /// For a test that fails: how many of each, and the first of them.
    pub fn said(&self) -> String {
        let first = |places: &[usize]| format!("{} {:?}", places.len(), &places[..places.len().min(24)]);
        let other: Vec<usize> = self.changed_and_other.iter().map(|(at, _)| *at).collect();
        format!(
            "{} refused; read when cut to: {}; read the same with a bit changed at: {}; read as something else with a bit changed at: {}; panicked: {} {:?}",
            self.refused,
            first(&self.cut_and_read),
            first(&self.changed_and_same),
            first(&other),
            self.stopped.len(),
            &self.stopped[..self.stopped.len().min(8)]
        )
    }
}

/// One way to damage what was written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Damage {
    /// Cut short, to this many bytes.
    Cut(usize),
    /// The byte at this place changed in this bit.
    Bit(usize, u8),
}

impl Damage {
    /// Where it is done: the length left, or the byte changed. The reader's
    /// tests ask it, and none of this crate's.
    #[allow(dead_code)]
    pub fn place(self) -> usize {
        match self {
            Damage::Cut(place) | Damage::Bit(place, _) => place,
        }
    }

    /// `whole` with this done to it.
    pub fn of(self, whole: &[u8]) -> Vec<u8> {
        match self {
            Damage::Cut(len) => whole[..len].to_vec(),
            Damage::Bit(at, bit) => {
                let mut copy = whole.to_vec();
                copy[at] ^= bit;
                copy
            }
        }
    }
}

/// The places below `len` to damage: all of them where they are few, and
/// else the first and the last, `named` and others drawn between.
fn places(len: usize, named: &[usize], drawn: &mut Drawn) -> Vec<usize> {
    const ENDS: usize = 192;
    const BETWEEN: usize = 640;
    if len <= 2 * ENDS + BETWEEN {
        return (0..len).collect();
    }
    let mut places: Vec<usize> = (0..ENDS).chain(len - ENDS..len).collect();
    places.extend(named.iter().copied().filter(|place| *place < len));
    places.extend((0..BETWEEN).map(|_| ENDS + drawn.below(len - 2 * ENDS)));
    places.sort_unstable();
    places.dedup();
    places
}

/// What to do to something of `len` bytes, chosen from `seed`: cut short at
/// each place chosen, then a bit changed at each of places chosen again.
/// `named` are places the test knows of, where a part ends or a field of
/// the format's own stands: each is among the places, and has every bit
/// changed in turn where another place has one.
pub(crate) fn plan(len: usize, named: &[usize], seed: u64) -> Vec<Damage> {
    let mut drawn = Drawn(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let mut plan: Vec<Damage> = places(len, named, &mut drawn).into_iter().map(Damage::Cut).collect();
    for at in places(len, named, &mut drawn) {
        let one = drawn.below(8);
        plan.extend((0..8).filter(|bit| *bit == one || named.contains(&at)).map(|bit| Damage::Bit(at, 1 << bit)));
    }
    plan
}

/// Read `whole`, which `read` is to read, damaged in each way of the
/// [`plan`] for it: what became of each copy.
pub(crate) fn damaged<T: PartialEq>(whole: &[u8], named: &[usize], seed: u64, read: impl Fn(&[u8]) -> anyhow::Result<T>) -> Damaged<T> {
    let written = match read(whole) {
        Ok(written) => written,
        Err(err) => panic!("what was written is not read: {err:#}"),
    };
    let mut out = Damaged { refused: 0, cut_and_read: Vec::new(), changed_and_same: Vec::new(), changed_and_other: Vec::new(), stopped: Vec::new() };
    for damage in plan(whole.len(), named, seed) {
        let copy = damage.of(whole);
        match (std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| read(&copy))), damage) {
            (Err(_), _) => out.stopped.push(format!("{damage:?} of {} bytes", whole.len())),
            (Ok(Err(_)), _) => out.refused += 1,
            (Ok(Ok(_)), Damage::Cut(len)) => out.cut_and_read.push(len),
            (Ok(Ok(read)), Damage::Bit(at, _)) if read == written => out.changed_and_same.push(at),
            (Ok(Ok(read)), Damage::Bit(at, _)) => out.changed_and_other.push((at, read)),
        }
    }
    out
}
