// SPDX-License-Identifier: Apache-2.0
//! Validate the spooled IPC data on the export worker. A file's footer
//! controls random reads, so bound and verify its blocks before FileDecoder.
use super::compressed;
use crate::execution::transport::MeasuredMetadataGuard;
use crate::{Cause, Error, ExecutionLimits, Format, Phase};
use arrow_array::RecordBatch;
use arrow_buffer::Buffer;
use arrow_ipc::reader::{FileDecoder, StreamDecoder, read_footer_length};
use arrow_ipc::{MessageHeader, MetadataVersion};
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::sync::Arc;

const METADATA_CAP: usize = 64 * 1024;

fn invalid() -> Error {
    Error::at(Phase::Validation, Cause::Decoder)
}
fn limit() -> Error {
    Error::at(Phase::Validation, Cause::LimitExceeded)
}
fn io(error: std::io::Error) -> Error {
    Error::from_io(Phase::Validation, &error)
}
fn validation(error: Error) -> Error {
    Error::at(Phase::Validation, error.cause().unwrap_or(Cause::Decoder))
}

pub(crate) fn decode_export(
    file: &mut File,
    format: Format,
    limits: ExecutionLimits,
    check: impl Fn() -> Result<(), Error>,
    count: impl FnMut(RecordBatch) -> Result<(), Error>,
) -> Result<(), Error> {
    match format {
        Format::Json => Err(invalid()),
        Format::ArrowStream => decode_stream(file, limits.max_batch_bytes, check, count),
        Format::Arrow => decode_file(file, limits, check, count),
    }
}

fn decode_stream(
    file: &mut File,
    cap: usize,
    check: impl Fn() -> Result<(), Error>,
    mut count: impl FnMut(RecordBatch) -> Result<(), Error>,
) -> Result<(), Error> {
    // Require the canonical EOS even for a decoder that accepts bare EOF.
    let mut end = [0; 8];
    file.seek(SeekFrom::End(-8)).map_err(|_| invalid())?;
    file.read_exact(&mut end).map_err(io)?;
    if end != [255, 255, 255, 255, 0, 0, 0, 0] {
        return Err(invalid());
    }
    file.rewind().map_err(io)?;

    let mut guard = compressed::Guard::for_export(cap);
    let mut decoder = StreamDecoder::new();
    let mut decode = |mut buffer: Buffer| -> Result<(), Error> {
        while !buffer.is_empty() {
            if let Some(batch) = decoder.decode(&mut buffer).map_err(|_| invalid())? {
                count(batch)?;
            }
        }
        Ok(())
    };
    let mut bytes = vec![0; METADATA_CAP.min(cap)];
    loop {
        check()?;
        let n = file.read(&mut bytes).map_err(io)?;
        if n == 0 {
            break;
        }
        let mut chunk = Buffer::from(&bytes[..n]);
        while let Some(frame) = guard.next(&mut chunk).map_err(validation)? {
            decode(frame)?;
        }
    }
    guard.finish().map_err(validation)?;
    if decoder.schema().is_none() {
        return Err(invalid());
    }
    decoder.finish().map_err(|_| invalid())
}

fn decode_file(
    file: &mut File,
    limits: ExecutionLimits,
    check: impl Fn() -> Result<(), Error>,
    mut count: impl FnMut(RecordBatch) -> Result<(), Error>,
) -> Result<(), Error> {
    let cap = limits.max_batch_bytes;
    file.rewind().map_err(io)?;
    let mut magic = [0; 6];
    file.read_exact(&mut magic).map_err(|_| invalid())?;
    if &magic != b"ARROW1" {
        return Err(invalid());
    }
    let mut trailer = [0; 10];
    let end = file.seek(SeekFrom::End(-10)).map_err(|_| invalid())?;
    file.read_exact(&mut trailer).map_err(io)?;
    let len = read_footer_length(trailer).map_err(|_| invalid())?;
    if len > limits.export_footer_cap() {
        return Err(limit());
    }
    let start = end
        .checked_sub(len as u64)
        .filter(|v| *v >= 8)
        .ok_or_else(invalid)?;
    file.seek(SeekFrom::Start(start)).map_err(io)?;
    let mut bytes = vec![0; len];
    file.read_exact(&mut bytes).map_err(io)?;
    let options = flatbuffers::VerifierOptions {
        max_depth: 32,
        max_tables: 4096,
        max_apparent_size: len.saturating_mul(4),
        ..Default::default()
    };
    let footer = arrow_ipc::root_as_footer_with_opts(&options, &bytes).map_err(|_| invalid())?;
    let version = footer.version();
    if !matches!(version, MetadataVersion::V4 | MetadataVersion::V5)
        || footer.custom_metadata().is_some_and(|pairs| {
            pairs
                .iter()
                .any(|pair| pair.key().is_none() || pair.value().is_none())
        })
    {
        return Err(invalid());
    }
    let records = footer.recordBatches().ok_or_else(invalid)?;
    if records.len() as u64 > limits.max_batches {
        return Err(limit());
    }
    let mut guard = MeasuredMetadataGuard::new(cap);
    let schema = guard
        .file_schema(footer.schema().ok_or_else(invalid)?)
        .map_err(validation)?;
    let mut decoder = FileDecoder::new(Arc::new(schema), version);
    for (blocks, kind) in [
        (footer.dictionaries(), MessageHeader::DictionaryBatch),
        (Some(records), MessageHeader::RecordBatch),
    ] {
        let mut previous_end = 8;
        for block in blocks.into_iter().flatten() {
            check()?;
            let offset = u64::try_from(block.offset()).map_err(|_| invalid())?;
            let meta = usize::try_from(block.metaDataLength()).map_err(|_| invalid())?;
            let body = usize::try_from(block.bodyLength()).map_err(|_| invalid())?;
            if meta > METADATA_CAP + 8 || body > cap {
                return Err(limit());
            }
            let size = meta.checked_add(body).ok_or_else(limit)?;
            let block_end = offset.checked_add(size as u64).ok_or_else(invalid)?;
            if offset < previous_end || block_end > start || meta < 4 {
                return Err(invalid());
            }
            previous_end = block_end;
            file.seek(SeekFrom::Start(offset)).map_err(io)?;
            let mut data = vec![0; size];
            file.read_exact(&mut data).map_err(io)?;
            let metadata = &data[..meta];
            let prefix = metadata.strip_prefix(&[255; 4]).unwrap_or(metadata);
            let (length, message) = prefix.split_first_chunk::<4>().ok_or_else(invalid)?;
            if u32::from_le_bytes(*length) as usize != message.len() || message.len() > METADATA_CAP
            {
                return Err(invalid());
            }
            let msg = compressed::message(message).map_err(validation)?;
            if msg.header_type() != kind
                || msg.version() != version
                || msg.bodyLength() != block.bodyLength()
            {
                return Err(invalid());
            }
            compressed::validate(
                msg,
                &data[meta..],
                cap,
                compressed::Profile::Export,
                &mut guard,
            )
            .map_err(validation)?;
            let buffer = Buffer::from(data);
            if kind == MessageHeader::DictionaryBatch {
                decoder
                    .read_dictionary(block, &buffer)
                    .map_err(|_| invalid())?;
            } else {
                let batch = decoder
                    .read_record_batch(block, &buffer)
                    .map_err(|_| invalid())?
                    .ok_or_else(invalid)?;
                count(batch)?;
            }
        }
    }
    Ok(())
}
