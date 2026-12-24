//! The targets of `siglake_fuzz` for libFuzzer: SIGLAKE_FUZZ_TARGET names one. `build.sh` builds it so that a search sees where an input
//! leads; `drive/decoders.py` runs them all for as long as it is told.
#![no_main]

use std::sync::OnceLock;

use libfuzzer_sys::fuzz_target;

#[global_allocator]
static COUNTING: siglake_fuzz::Counting = siglake_fuzz::Counting;

fuzz_target!(|data: &[u8]| {
    static TARGET: OnceLock<siglake_fuzz::Target> = OnceLock::new();
    TARGET.get_or_init(|| siglake_fuzz::target(&std::env::var("SIGLAKE_FUZZ_TARGET").unwrap_or_default()))(data)
});
