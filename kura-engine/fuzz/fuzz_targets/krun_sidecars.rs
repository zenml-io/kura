#![no_main]
//! See `kura_engine::fuzz_api::harness::krun_sidecars` for the input layout and asserted invariants.

libfuzzer_sys::fuzz_target!(|data: &[u8]| kura_engine::fuzz_api::harness::krun_sidecars(data));
