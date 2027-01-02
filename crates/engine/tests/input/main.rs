use trivium_engine::import::options::TextEncoding;

#[path = "../common/mod.rs"]
mod common;

mod csv;
mod imports;
mod json;

fn encode_unicode(text: &str, encoding: TextEncoding, bom: bool) -> Vec<u8> {
    let prefix = if bom { "\u{feff}" } else { "" };
    let utf16 = prefix.encode_utf16().chain(text.encode_utf16());
    let utf32 = prefix.chars().chain(text.chars()).map(u32::from);
    match encoding {
        TextEncoding::Utf16Le => utf16.flat_map(u16::to_le_bytes).collect(),
        TextEncoding::Utf16Be => utf16.flat_map(u16::to_be_bytes).collect(),
        TextEncoding::Utf32Le => utf32.flat_map(u32::to_le_bytes).collect(),
        TextEncoding::Utf32Be => utf32.flat_map(u32::to_be_bytes).collect(),
        _ => panic!("expected UTF-16 or UTF-32"),
    }
}
