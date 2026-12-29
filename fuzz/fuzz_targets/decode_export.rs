// SPDX-License-Identifier: Apache-2.0
#![no_main]
#![forbid(unsafe_code)]

use antalya_rs::{Format, fuzz_decode_export};
use libfuzzer_sys::fuzz_target;
use std::io::Write;

fuzz_target!(|bytes: &[u8]| {
    if bytes.len() > 256 * 1024 {
        return;
    }
    let mut file = tempfile::tempfile().unwrap();
    file.write_all(bytes).unwrap();
    for format in [Format::Arrow, Format::ArrowStream] {
        let _ = fuzz_decode_export(&mut file, format);
    }
});
