//! The processor a program was built for, looked at before it is relied on.
//!
//! The x86-64 programs are built for the level x86-64-v3 (`.cargo/config.toml`):
//! the compiler uses AVX, AVX2, BMI1, BMI2, FMA, F16C, LZCNT and MOVBE
//! wherever it finds a use for them, with the wide registers kept by the
//! operating system. Intel's processors have all of that since Haswell
//! (2013) and AMD's since Excavator (2015). On a processor without them a
//! program would end at the first such instruction, wherever that stood,
//! with nothing said but "illegal instruction". [`check`] is the first thing
//! each program does, and says it instead.
//!
//! The looking is written in assembly: Rust compiled for the level may use
//! its instructions anywhere, in the test of a bit as well, and the look has
//! to be made of what every x86-64 processor has. What is said is written to
//! standard error as bytes, with nothing formatted, for the same reason.
//! Nothing that runs before the check needs the level: the standard library
//! is built for the baseline, and so is the C in the programs (the
//! allocator, zstd).

/// What is said where the processor is not one the program was built for.
pub const NOT_THIS_PROCESSOR: &str = "siglake: this program is built for x86-64-v3 (AVX2, BMI2, FMA and what goes with them: Intel processors since Haswell, AMD since Excavator), and this machine's processor is not one. It cannot run here.\n";

/// Whether this machine's processor has what the program was built for.
/// Always true of a program built for an architecture's baseline.
#[cfg(all(target_arch = "x86_64", target_feature = "avx2"))]
pub fn supported() -> bool {
    let ok: u32;
    // SAFETY: CPUID is an instruction of every x86-64 processor, and XGETBV
    // is reached only where CPUID has said the system turned it on (bit 27
    // of leaf 1's ECX is among those asked for). RBX, which CPUID writes and
    // the compiler keeps for itself, is put by and brought back.
    unsafe {
        core::arch::asm!(
            "push rbx",
            "xor r8d, r8d",
            "xor eax, eax",
            "cpuid",
            "cmp eax, 7",
            "jb 2f",
            // Leaf 1, ECX: SSE3, SSSE3, FMA, CMPXCHG16B, SSE4.1, SSE4.2,
            // MOVBE, POPCNT, XSAVE, XSAVE as the system uses it, AVX, F16C.
            "mov eax, 1",
            "cpuid",
            "and ecx, 0x3CD83201",
            "cmp ecx, 0x3CD83201",
            "jne 2f",
            // Leaf 7, EBX: BMI1, AVX2, BMI2.
            "mov eax, 7",
            "xor ecx, ecx",
            "cpuid",
            "and ebx, 0x128",
            "cmp ebx, 0x128",
            "jne 2f",
            // Leaf 0x80000001, ECX: LAHF and SAHF in 64-bit mode, LZCNT.
            "mov eax, 0x80000000",
            "cpuid",
            "cmp eax, 0x80000001",
            "jb 2f",
            "mov eax, 0x80000001",
            "cpuid",
            "and ecx, 0x21",
            "cmp ecx, 0x21",
            "jne 2f",
            // The system keeps the 128-bit and the 256-bit registers.
            "xor ecx, ecx",
            "xgetbv",
            "and eax, 6",
            "cmp eax, 6",
            "jne 2f",
            "mov r8d, 1",
            "2:",
            "pop rbx",
            out("eax") _,
            out("ecx") _,
            out("edx") _,
            out("r8d") ok,
        );
    }
    ok != 0
}

/// Whether this machine's processor has what the program was built for.
/// Always true of a program built for an architecture's baseline.
#[cfg(not(all(target_arch = "x86_64", target_feature = "avx2")))]
pub fn supported() -> bool {
    true
}

/// Ends the program, saying why, on a processor it was not built for.
pub fn check() {
    if !supported() {
        let _ = std::io::Write::write_all(&mut std::io::stderr(), NOT_THIS_PROCESSOR.as_bytes());
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    /// The tests are built as the programs are, and run here.
    #[test]
    fn this_machine_runs_what_it_was_built_for() {
        assert!(super::supported());
    }
}
