use std::{borrow::Cow, collections::HashMap, sync::OnceLock};

use regex_syntax::{
    hir::{Class, ClassUnicode, ClassUnicodeRange, HirKind},
    Parser,
};

/// Fold literal text using the same Unicode equivalence classes as Rust regex.
pub(crate) fn fold_case(text: &str) -> Cow<'_, str> {
    if text.is_ascii() {
        return if text.bytes().any(|byte| byte.is_ascii_uppercase()) {
            Cow::Owned(text.to_ascii_lowercase())
        } else {
            Cow::Borrowed(text)
        };
    }

    static FOLD: OnceLock<HashMap<char, char>> = OnceLock::new();
    let table = FOLD.get_or_init(simple_fold_table);
    let map = |ch: char| {
        if ch.is_ascii() {
            ch.to_ascii_lowercase()
        } else {
            table.get(&ch).copied().unwrap_or(ch)
        }
    };
    let Some((offset, folded)) = text
        .char_indices()
        .map(|(offset, ch)| (offset, ch, map(ch)))
        .find_map(|(offset, ch, folded)| (ch != folded).then_some((offset, folded)))
    else {
        return Cow::Borrowed(text);
    };
    let mut output = String::with_capacity(text.len());
    output.push_str(&text[..offset]);
    output.push(folded);
    output.extend(text[offset..].chars().skip(1).map(map));
    Cow::Owned(output)
}

pub fn simple_fold_table() -> HashMap<char, char> {
    // Start with cased characters, then use regex-syntax's simple fold
    // closure to find each complete equivalence class.
    let hir = Parser::new()
        .parse(r"\p{Cased}")
        .expect("regex-syntax Unicode properties");
    let HirKind::Class(Class::Unicode(cased)) = hir.kind() else {
        unreachable!("a Unicode property is a character class");
    };
    let mut table = HashMap::new();
    for range in cased.iter() {
        for ch in range.start()..=range.end() {
            if table.contains_key(&ch) {
                continue;
            }
            let mut equivalents = ClassUnicode::new([ClassUnicodeRange::new(ch, ch)]);
            equivalents.case_fold_simple();
            let representative = equivalents.ranges()[0].start().to_ascii_lowercase();
            for range in equivalents.iter() {
                for equivalent in range.start()..=range.end() {
                    if !equivalent.is_ascii() && equivalent != representative {
                        table.insert(equivalent, representative);
                    }
                }
            }
        }
    }
    table
}
