use std::borrow::Cow;

use encoding_rs::DecoderResult;

use crate::{
    error::AppError,
    import::{
        diagnostics::{SkippedRecordPreview, MAX_SKIPPED_PREVIEW_BYTES},
        options::TextEncoding,
        text_encoding::{decoder_encoding, label},
    },
    jobs::JobContext,
};

use super::reader::PREVIEW_SOURCE_BYTES;

pub(super) enum DecodeError {
    Record(String),
    Fatal(AppError),
}

impl From<AppError> for DecodeError {
    fn from(error: AppError) -> Self {
        Self::Fatal(error)
    }
}

pub(super) fn decode<'a>(
    bytes: &'a [u8],
    encoding: TextEncoding,
    limit: usize,
    job: &JobContext,
) -> Result<Cow<'a, str>, DecodeError> {
    if encoding == TextEncoding::Utf8 {
        return std::str::from_utf8(bytes)
            .map(Cow::Borrowed)
            .map_err(|error| DecodeError::Record(format!("Invalid UTF-8: {error}")));
    }
    let mut text = String::new();
    if matches!(encoding, TextEncoding::Utf32Le | TextEncoding::Utf32Be) {
        let (units, remainder) = bytes.as_chunks::<4>();
        if !remainder.is_empty() {
            return Err(invalid(encoding));
        }
        let mut encoded = [0; 4];
        for (position, unit) in units.iter().enumerate() {
            if position.is_multiple_of(16 * 1024) {
                job.check_cancelled()?;
            }
            let ch = utf32_char(*unit, encoding).ok_or_else(|| invalid(encoding))?;
            append(&mut text, ch.encode_utf8(&mut encoded), limit)?;
        }
    } else {
        let mut decoder = decoder_encoding(encoding).new_decoder_without_bom_handling();
        let mut output = [0u8; 64 * 1024];
        let mut consumed = 0;
        loop {
            job.check_cancelled()?;
            let (result, read, written) =
                decoder.decode_to_utf8_without_replacement(&bytes[consumed..], &mut output, true);
            consumed += read;
            if matches!(result, DecoderResult::Malformed(..)) {
                return Err(invalid(encoding));
            }
            // encoding_rs only writes complete, valid UTF-8 sequences.
            let decoded = std::str::from_utf8(&output[..written]).map_err(|_| invalid(encoding))?;
            append(&mut text, decoded, limit)?;
            match result {
                DecoderResult::InputEmpty => break,
                DecoderResult::OutputFull => {}
                DecoderResult::Malformed(..) => unreachable!(),
            }
        }
    }
    Ok(Cow::Owned(text))
}

pub(super) fn preview_text(text: &str, truncated: bool) -> SkippedRecordPreview {
    let text = text
        .strip_suffix('\n')
        .map_or(text, |line| line.strip_suffix('\r').unwrap_or(line));
    SkippedRecordPreview::from_bytes(text.as_bytes(), truncated)
}

/// Decode only the readable prefix of a rejected encoded line. These bytes
/// are separate from the imported table and never replace malformed input.
pub(super) fn preview_encoded(
    bytes: &[u8],
    encoding: TextEncoding,
    oversized: bool,
) -> SkippedRecordPreview {
    let truncated = oversized || bytes.len() > PREVIEW_SOURCE_BYTES;
    let bytes = &bytes[..bytes.len().min(PREVIEW_SOURCE_BYTES)];
    match encoding {
        TextEncoding::Utf8 => match std::str::from_utf8(bytes) {
            Ok(text) => preview_text(text, truncated),
            Err(error) => SkippedRecordPreview::from_bytes(&bytes[..error.valid_up_to()], true),
        },
        TextEncoding::Utf32Le | TextEncoding::Utf32Be => {
            let (units, remainder) = bytes.as_chunks::<4>();
            let mut text = String::with_capacity(MAX_SKIPPED_PREVIEW_BYTES);
            for &unit in units {
                let Some(ch) = utf32_char(unit, encoding) else {
                    return preview_text(&text, true);
                };
                text.push(ch);
                if text.len() > MAX_SKIPPED_PREVIEW_BYTES {
                    return preview_text(&text, true);
                }
            }
            preview_text(&text, truncated || !remainder.is_empty())
        }
        _ => {
            let mut output = [0; MAX_SKIPPED_PREVIEW_BYTES + 4];
            let mut decoder = decoder_encoding(encoding).new_decoder_without_bom_handling();
            let (result, _, written) =
                decoder.decode_to_utf8_without_replacement(bytes, &mut output, !truncated);
            SkippedRecordPreview::from_bytes(
                &output[..written],
                truncated || !matches!(result, DecoderResult::InputEmpty),
            )
        }
    }
}

fn utf32_char(unit: [u8; 4], encoding: TextEncoding) -> Option<char> {
    char::from_u32(if encoding == TextEncoding::Utf32Be {
        u32::from_be_bytes(unit)
    } else {
        u32::from_le_bytes(unit)
    })
}

fn invalid(encoding: TextEncoding) -> DecodeError {
    DecodeError::Record(format!(
        "Invalid {} data. No replacement characters were inserted.",
        label(encoding)
    ))
}

fn append(text: &mut String, part: &str, limit: usize) -> Result<(), DecodeError> {
    if text.len().saturating_add(part.len()) > limit {
        return Err(DecodeError::Record(format!(
            "Decoded JSONL record exceeds the {limit}-byte record limit."
        )));
    }
    text.push_str(part);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn oversized_encoded_preview_preserves_only_complete_characters() {
        let prefix = "x".repeat(MAX_SKIPPED_PREVIEW_BYTES - 1);
        let text = format!("{prefix}空 more text");
        let bytes = text
            .encode_utf16()
            .flat_map(u16::to_le_bytes)
            .collect::<Vec<_>>();
        let preview = preview_encoded(&bytes, TextEncoding::Utf16Le, true);
        assert_eq!(preview.text, prefix);
        assert!(preview.truncated);
    }

    #[test]
    fn decoded_growth_has_a_separate_limit() {
        let result = decode(
            &[0x80; 10],
            TextEncoding::Windows1252,
            20,
            &JobContext::none(),
        );
        assert!(
            matches!(result, Err(DecodeError::Record(message)) if message.contains("record limit"))
        );
    }
}
