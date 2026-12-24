use encoding_rs::DecoderResult;

use super::{ImportPreview, MAX_PREVIEW_BYTES};
use crate::{
    error::AppError,
    import::{
        options::TextEncoding,
        text_encoding::{decoder_encoding, label},
    },
    jobs::JobContext,
};

fn invalid_encoding(encoding: TextEncoding, offset: u64) -> AppError {
    AppError::InvalidImportSource(format!(
        "Invalid {} data near source byte {}. No replacement characters were inserted.",
        label(encoding),
        offset,
    ))
}

fn append(text: &mut String, decoded: &str, preview: &mut ImportPreview) -> bool {
    let mut end = (MAX_PREVIEW_BYTES - text.len()).min(decoded.len());
    while !decoded.is_char_boundary(end) {
        end -= 1;
    }
    text.push_str(&decoded[..end]);
    if end != decoded.len() {
        preview.truncated = true;
        return false;
    }
    true
}

pub(super) fn prefix(
    bytes: &[u8],
    encoding: TextEncoding,
    complete: bool,
    source_offset: u64,
    preview: &mut ImportPreview,
    job: &JobContext,
) -> Result<(String, bool), AppError> {
    if encoding == TextEncoding::Utf8 {
        return match std::str::from_utf8(bytes) {
            Ok(text) => Ok((text.into(), complete)),
            Err(error) => {
                // An incomplete sequence is only sample truncation when the
                // preview stopped at the byte budget. At EOF it is invalid
                // source data, matching import.
                if error.error_len().is_some() || complete {
                    return Err(invalid_encoding(
                        encoding,
                        source_offset + error.valid_up_to() as u64,
                    ));
                }
                let prefix = std::str::from_utf8(&bytes[..error.valid_up_to()])
                    .expect("valid_up_to marks a valid UTF-8 prefix");
                Ok((prefix.into(), false))
            }
        };
    }
    let mut text = String::new();
    if matches!(encoding, TextEncoding::Utf32Le | TextEncoding::Utf32Be) {
        let (units, remainder) = bytes.as_chunks::<4>();
        for (index, &unit) in units.iter().enumerate() {
            if index.is_multiple_of(4096) {
                job.check_cancelled()?;
            }
            let value = if encoding == TextEncoding::Utf32Be {
                u32::from_be_bytes(unit)
            } else {
                u32::from_le_bytes(unit)
            };
            let Some(ch) = char::from_u32(value) else {
                return Err(invalid_encoding(
                    encoding,
                    source_offset + (index * 4) as u64,
                ));
            };
            if !append(&mut text, ch.encode_utf8(&mut [0; 4]), preview) {
                return Ok((text, false));
            }
        }
        if !remainder.is_empty() {
            if complete {
                return Err(invalid_encoding(
                    encoding,
                    source_offset + (units.len() * 4) as u64,
                ));
            }
            return Ok((text, false));
        }
        return Ok((text, complete));
    }
    let mut decoder = decoder_encoding(encoding).new_decoder_without_bom_handling();
    let mut offset = 0usize;
    let mut output = [0u8; 16 * 1024];
    loop {
        job.check_cancelled()?;
        let (status, read, written) =
            decoder.decode_to_utf8_without_replacement(&bytes[offset..], &mut output, complete);
        offset += read;
        if !append(
            &mut text,
            std::str::from_utf8(&output[..written]).unwrap(),
            preview,
        ) {
            return Ok((text, false));
        }
        match status {
            DecoderResult::InputEmpty => return Ok((text, complete)),
            DecoderResult::OutputFull => {}
            DecoderResult::Malformed(..) => {
                return Err(invalid_encoding(encoding, source_offset + offset as u64));
            }
        }
    }
}
