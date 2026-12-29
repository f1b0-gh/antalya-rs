// SPDX-License-Identifier: Apache-2.0
use super::*;
use arrow_array::{ArrayRef, DictionaryArray, Int32Array, RecordBatch, types::Int8Type};
use arrow_ipc::{
    CompressionType,
    writer::{FileWriter, IpcWriteOptions, StreamWriter},
};
use std::io::Seek;

fn seeds(mut visit: impl FnMut(&str, Format, Vec<u8>)) {
    let labels: DictionaryArray<Int8Type> = ["red", "red", "blue", "blue"]
        .into_iter()
        .cycle()
        .take(64)
        .collect();
    let batch = RecordBatch::try_from_iter([
        ("value", Arc::new(Int32Array::from(vec![7; 64])) as ArrayRef),
        ("label", Arc::new(labels) as ArrayRef),
    ])
    .unwrap();
    for (name, codec) in [
        ("plain", None),
        ("zstd", Some(CompressionType::ZSTD)),
        ("lz4", Some(CompressionType::LZ4_FRAME)),
    ] {
        let options = IpcWriteOptions::default()
            .try_with_compression(codec)
            .unwrap();
        let mut bytes = vec![];
        {
            let mut writer =
                FileWriter::try_new_with_options(&mut bytes, &batch.schema(), options.clone())
                    .unwrap();
            writer.write(&batch).unwrap();
            writer.finish().unwrap();
        }
        visit(name, Format::Arrow, bytes);
        let mut bytes = vec![];
        {
            let mut writer =
                StreamWriter::try_new_with_options(&mut bytes, &batch.schema(), options).unwrap();
            writer.write(&batch).unwrap();
            writer.finish().unwrap();
        }
        visit(name, Format::ArrowStream, bytes);
    }
}

#[test]
fn mutate_export_through_full_validation() {
    seeds(|codec, format, mut bytes| {
        let mut file = tempfile::tempfile().unwrap();
        let mut validate = |input: &[u8]| {
            file.rewind().unwrap();
            file.write_all(input).unwrap();
            fuzz_decode_export(&mut file, format)
        };
        assert_eq!(validate(&bytes), Ok((64, 1)), "{codec} {format:?}");
        let mut rejected = 0;
        for i in 0..bytes.len() {
            bytes[i] ^= 0x80;
            match validate(&bytes) {
                Ok((rows, batches)) => {
                    assert!(rows <= 1024 && batches <= 8);
                }
                Err(error) => {
                    assert_eq!(error.phase(), Some(Phase::Validation));
                    rejected += 1;
                }
            }
            bytes[i] ^= 0x80;
        }
        assert!(rejected > 0);
        assert_eq!(validate(&bytes), Ok((64, 1)));
    });
}

#[test]
#[ignore = "writes the six validated seed inputs for cargo fuzz"]
fn write_export_fuzz_corpus() {
    let path = std::env::var_os("ANTALYA_FUZZ_CORPUS").unwrap();
    std::fs::create_dir_all(&path).unwrap();
    seeds(|codec, format, bytes| {
        let mut file = tempfile::tempfile().unwrap();
        file.write_all(&bytes).unwrap();
        assert_eq!(fuzz_decode_export(&mut file, format), Ok((64, 1)));
        std::fs::write(Path::new(&path).join(format!("{format:?}-{codec}")), bytes).unwrap();
    });
}

#[test]
fn unknown_field_type_never_follows_its_unverified_payload() {
    seeds(|_, format, mut bytes| {
        let end = bytes.len() - 10;
        let (metadata, schema) = match format {
            Format::ArrowStream => {
                let len = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
                let data = &bytes[8..8 + len];
                let msg = arrow_ipc::root_as_message(data).unwrap();
                (8, msg.header_as_schema().unwrap())
            }
            Format::Arrow => {
                let len = u32::from_le_bytes(bytes[end..end + 4].try_into().unwrap()) as usize;
                let footer = arrow_ipc::root_as_footer(&bytes[end - len..end]).unwrap();
                (end - len, footer.schema().unwrap())
            }
            Format::Json => unreachable!(),
        };
        // Recreate the two relevant corruptions found by libFuzzer. Locate
        // the FlatBuffer fields in a verified seed before changing any bytes.
        let table = schema.fields().unwrap().get(0)._tab;
        let field = metadata + table.loc();
        let tag = field + usize::from(table.vtable().get(arrow_ipc::Field::VT_TYPE_TYPE));
        let offset = i32::from_le_bytes(bytes[field..field + 4].try_into().unwrap());
        let vtable = field.checked_add_signed(-(offset as isize)).unwrap();
        let value = vtable + usize::from(arrow_ipc::Field::VT_TYPE_);
        bytes[tag] = u8::MAX;
        bytes[value..value + 2].copy_from_slice(&u16::MAX.to_le_bytes());
        let mut file = tempfile::tempfile().unwrap();
        file.write_all(&bytes).unwrap();
        let error = fuzz_decode_export(&mut file, format).unwrap_err();
        assert_eq!(error.phase(), Some(Phase::Validation));
        assert_eq!(error.cause(), Some(Cause::Decoder));
    });
}

#[test]
fn dictionary_offsets_must_end_on_a_complete_i32() {
    seeds(|codec, format, mut bytes| {
        let start = match format {
            Format::ArrowStream => 8 + u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize,
            Format::Arrow => {
                let end = bytes.len() - 10;
                let len = u32::from_le_bytes(bytes[end..end + 4].try_into().unwrap()) as usize;
                let footer = arrow_ipc::root_as_footer(&bytes[end - len..end]).unwrap();
                footer.dictionaries().unwrap().get(0).offset() as usize
            }
            Format::Json => unreachable!(),
        };
        let header = start + 8;
        let len = u32::from_le_bytes(bytes[start + 4..header].try_into().unwrap()) as usize;
        let msg = arrow_ipc::root_as_message(&bytes[header..header + len]).unwrap();
        let data = msg.header_as_dictionary_batch().unwrap().data().unwrap();
        let buffers = data.buffers().unwrap();
        let offsets = buffers.get(1);
        // The small offsets are stored verbatim even inside compressed IPC.
        let size = offsets.length();
        assert_eq!(size, if codec == "plain" { 12 } else { 20 });
        let base = buffers.bytes().as_ptr().addr() - bytes.as_ptr().addr();
        let length = base + std::mem::size_of::<arrow_ipc::Buffer>() + 8;
        bytes[length..length + 8].copy_from_slice(&(size + 1).to_le_bytes());
        let mut file = tempfile::tempfile().unwrap();
        file.write_all(&bytes).unwrap();
        let error = fuzz_decode_export(&mut file, format).unwrap_err();
        assert_eq!(error.phase(), Some(Phase::Validation));
        assert_eq!(error.cause(), Some(Cause::Decoder));
    });
}
