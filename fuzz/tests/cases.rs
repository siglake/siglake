//! Inputs that once were findings, each given to its target again, and a few thousand drawn from a fixed seed, so that a target that is
//! wrong by itself is seen without a search. `cargo test --release` here; the cases for whole programs are `drive/cases.py`'s.

use std::fs;
use std::path::Path;

#[global_allocator]
static COUNTING: siglake_fuzz::Counting = siglake_fuzz::Counting;

/// Says which input a target ended on.
struct Reading<'a>(&'a str, usize, &'a [u8]);

impl Drop for Reading<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("{} ended on input {}: {:02x?}", self.0, self.1, self.2);
        }
    }
}

/// The targets that need no reader; what the allocator counts is of the whole process, so they take turns.
fn each(mut with: impl FnMut(&str, siglake_fuzz::Target)) {
    static TURN: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _turn = TURN.lock().unwrap_or_else(|held| held.into_inner());
    siglake_fuzz::TARGETS.iter().filter(|(name, _)| *name != "questions").for_each(|(name, target)| with(name, *target));
}

#[test]
fn what_was_found_once_is_not_found_again() {
    let cases = Path::new(env!("CARGO_MANIFEST_DIR")).join("cases/decoders");
    each(|name, target| {
        for case in fs::read_dir(cases.join(name)).into_iter().flatten().flatten() {
            eprintln!("{name}: {}", case.file_name().to_string_lossy());
            target(&fs::read(case.path()).unwrap());
        }
    });
}

#[test]
fn inputs_drawn_from_a_seed() {
    each(|name, target| {
        let mut state = 0x2545_f491_4f6c_dd1du64;
        let mut next = || {
            state ^= state >> 12;
            state ^= state << 25;
            state ^= state >> 27;
            state.wrapping_mul(0x2545_f491_4f6c_dd1d)
        };
        for n in 0..3_000 {
            let long = (next() >> 40) as usize % 400;
            // Small bytes as often as any: most formats begin with small numbers.
            let input: Vec<u8> = (0..long).map(|_| (next() >> 32) as u8 >> (next() >> 61)).collect();
            let _reading = Reading(name, n, &input);
            target(&input);
        }
    });
}
