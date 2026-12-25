use std::{borrow::Cow, ops::Range, sync::LazyLock};

use crate::error::AppError;

pub(super) fn address_start(text: &str, value: Range<usize>) -> usize {
    // Both apostrophes and equals signs are valid in a local part. Only
    // unwrap a paired quote at the start or immediately after a field label.
    if !text[value.end..].starts_with('\'') {
        return value.start;
    }
    let Some(index) = text[value.clone()].find('\'') else {
        return value.start;
    };
    let quote = value.start + index;
    let start = super::fields::field_start(&text[..quote]).unwrap_or(quote);
    if start <= value.start
        || text[..start].ends_with(|ch| ch == '{' || super::fields::is_field_separator(ch))
    {
        quote + 1
    } else {
        value.start
    }
}

/// In a URL, isolate path segments and query values. Outside URLs, all of
/// these delimiters can legally belong to the local part of an address.
pub(super) fn separate_url_fields(
    input: &mut Cow<'_, str>,
    text: &str,
    check: &mut impl FnMut() -> Result<(), AppError>,
) -> Result<(), AppError> {
    #[derive(Clone, Copy)]
    enum Component {
        Path,
        Key,
        Value,
        NestedPath,
    }
    use Component::*;

    static URL: LazyLock<super::CompiledFormat> = LazyLock::new(|| {
        let definition = crate::formats::catalog::definitions()
            .expect("valid built-in formats")
            .iter()
            .find(|d| d.id == "url")
            .expect("built-in URL");
        super::CompiledFormat::new(definition).expect("valid built-in URL matcher")
    });
    let mut urls = URL.occurrences(text);
    while let Some(hit) = urls.next_with_check(check)? {
        if !hit.value.contains('@') {
            continue;
        }
        let mut component = Path;
        for (offset, byte) in hit.value.bytes().enumerate() {
            if offset.is_multiple_of(4096) {
                check()?;
            }
            component = match (component, byte) {
                (Path | NestedPath, b'/') => component,
                (Path | NestedPath, b'?') | (Key | Value | NestedPath, b'&') => Key,
                (Key, b'=') if super::url::starts_with_scheme(&hit.value[offset + 1..]) => {
                    NestedPath
                }
                (Key, b'=') => Value,
                (_, b'#') => Path,
                _ => continue,
            };
            let pos = hit.start + offset;
            input.to_mut().replace_range(pos..pos + 1, " ");
        }
    }
    Ok(())
}
