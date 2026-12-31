# antalya-rs-fuzz

A normal test corpus covers only a fraction of possible inputs. These fuzz targets drive Antalya with generated data to expose crashes and invariant failures.

## State and failures

The fuzz driver owns the corpus. Preserve a failing input and its target name, then reproduce it with the same toolchain before reducing the case.

[Entry point](fuzz_targets/decode_export.rs)
