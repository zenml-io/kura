#![no_main]
//! See `kura_engine::fuzz_api::harness::http_headers` for the input layout and asserted invariants.

libfuzzer_sys::fuzz_target!(|data: &[u8]| kura_engine::fuzz_api::harness::http_headers(data));
