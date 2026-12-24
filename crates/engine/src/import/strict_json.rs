//! JSON values that reject duplicate object keys, including nested objects.
//!
//! Use a reader-backed serde_json deserializer: its input strings are copied,
//! whereas arbitrary-precision numbers use a borrowed synthetic map key. This
//! distinction preserves exact number text without treating a real input key
//! named `$serde_json::private::Number` as a number.

use std::cell::RefCell;
use std::fmt;
use std::io::{self, Read};

use super::json_source::with_pointer_token;
use serde::de::{self, DeserializeSeed, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer};
// serde_json exposes its unchecked exact-text Number constructor only through
// its patch-versioned private testing module. Cargo.toml pins serde_json to
// =1.0.157; update this import alongside any version bump.
use serde_json::__private157::NumberTestingExt as _;
use serde_json::{Map, Number, Value};

/// Parses exactly one JSON value, preserving number text and rejecting duplicate keys.
pub fn from_reader<R: Read>(reader: R) -> serde_json::Result<Value> {
    let numbers = NumberCapture::default();
    let mut deserializer = serde_json::Deserializer::from_reader(numbers.reader(reader));
    let value = ValueSeed::new(&mut String::new(), &numbers).deserialize(&mut deserializer)?;
    deserializer.end()?;
    Ok(value)
}

/// A detached RawValue still belongs to its enclosing array. Restore that
/// level for serde_json's recursion limit without copying the record.
pub(super) fn array_element(reader: impl Read, index: usize) -> serde_json::Result<Value> {
    struct Element<'a>(ValueSeed<'a>);

    impl<'de> Visitor<'de> for Element<'_> {
        type Value = Value;

        fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
            f.write_str("a JSON array element")
        }

        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Value, A::Error> {
            seq.next_element_seed(self.0)?
                .ok_or_else(|| de::Error::custom("Missing array element"))
        }
    }

    let wrapped = b"[".as_slice().chain(reader).chain(b"]".as_slice());
    let numbers = NumberCapture::default();
    let mut parser = serde_json::Deserializer::from_reader(numbers.reader(wrapped));
    parser.deserialize_seq(Element(ValueSeed::new(&mut format!("/{index}"), &numbers)))
}

/// Keep the original numeric token while serde_json validates the grammar.
/// Its arbitrary-precision representation can normalize exponent spelling.
#[derive(Default)]
pub(super) struct NumberCapture(RefCell<String>);

impl NumberCapture {
    pub(super) fn reader<R: Read>(&self, input: R) -> impl Read + use<'_, R> {
        NumberReader {
            input,
            state: TokenState::Other,
            number: &self.0,
            lookahead: None,
        }
    }

    fn take<E: de::Error>(&self) -> Result<Value, E> {
        let text = std::mem::take(&mut *self.0.borrow_mut());
        if text.is_empty() {
            return Err(E::custom("Missing source JSON number token"));
        }
        // This is called only from serde_json's number visitor, after the
        // entire token has passed serde_json's number syntax checks.
        Ok(Value::Number(Number::from_string_unchecked(text)))
    }
}

enum TokenState {
    Other,
    String,
    Escape,
    Number,
}

struct NumberReader<'a, R> {
    input: R,
    state: TokenState,
    number: &'a RefCell<String>,
    lookahead: Option<u8>,
}

impl<R> NumberReader<'_, R> {
    fn capture(&mut self, byte: u8) {
        self.state = match self.state {
            TokenState::Escape => TokenState::String,
            TokenState::String => match byte {
                b'\\' => TokenState::Escape,
                b'"' => TokenState::Other,
                _ => TokenState::String,
            },
            TokenState::Number
                if matches!(byte, b'0'..=b'9' | b'.' | b'e' | b'E' | b'+' | b'-') =>
            {
                self.number.borrow_mut().push(char::from(byte));
                TokenState::Number
            }
            _ => match byte {
                b'"' => TokenState::String,
                b'-' | b'0'..=b'9' => {
                    let mut number = self.number.borrow_mut();
                    number.clear();
                    number.push(char::from(byte));
                    TokenState::Number
                }
                _ => TokenState::Other,
            },
        };
    }
}

impl<R: Read> Read for NumberReader<'_, R> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if buffer.is_empty() {
            return Ok(0);
        }
        // serde_json reads one byte ahead to find the end of a number.
        // Capture the previous byte before reading its replacement, so a
        // delimiter or invalid suffix stays outside the validated token.
        if let Some(byte) = self.lookahead.take() {
            self.capture(byte);
        }
        let count = self.input.read(&mut buffer[..1])?;
        if count == 1 {
            self.lookahead = Some(buffer[0]);
        }
        Ok(count)
    }
}

/// Recursively reads one value at its JSON Pointer path. Use the reader-backed
/// deserializer over this seed's NumberCapture reader.
pub(super) struct ValueSeed<'a> {
    path: &'a mut String,
    numbers: &'a NumberCapture,
}

impl<'a> ValueSeed<'a> {
    pub(super) fn new(path: &'a mut String, numbers: &'a NumberCapture) -> Self {
        Self { path, numbers }
    }
}

impl<'de> DeserializeSeed<'de> for ValueSeed<'_> {
    type Value = Value;

    fn deserialize<D>(self, deserializer: D) -> Result<Value, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for ValueSeed<'_> {
    type Value = Value;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("a JSON value with unique object keys")
    }

    fn visit_bool<E>(self, value: bool) -> Result<Value, E> {
        Ok(Value::Bool(value))
    }

    fn visit_i64<E: de::Error>(self, _value: i64) -> Result<Value, E> {
        self.numbers.take()
    }

    fn visit_u64<E: de::Error>(self, _value: u64) -> Result<Value, E> {
        self.numbers.take()
    }

    fn visit_str<E>(self, value: &str) -> Result<Value, E> {
        Ok(Value::String(value.to_owned()))
    }

    fn visit_string<E>(self, value: String) -> Result<Value, E> {
        Ok(Value::String(value))
    }

    fn visit_unit<E>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }

    fn visit_seq<A>(self, mut seq: A) -> Result<Value, A::Error>
    where
        A: SeqAccess<'de>,
    {
        let mut values = Vec::new();
        while let Some(value) = with_pointer_token(self.path, &values.len().to_string(), |path| {
            seq.next_element_seed(ValueSeed::new(path, self.numbers))
        })? {
            values.push(value);
        }
        Ok(Value::Array(values))
    }

    fn visit_map<A>(self, mut map: A) -> Result<Value, A::Error>
    where
        A: MapAccess<'de>,
    {
        let mut values = Map::new();
        while let Some(key) = map.next_key::<ObjectKey>()? {
            match key {
                ObjectKey::Number => {
                    map.next_value::<String>()?;
                    return self.numbers.take();
                }
                ObjectKey::Input(key) => {
                    let value = with_pointer_token(self.path, &key, |path| {
                        if values.contains_key(&key) {
                            return Err(de::Error::custom(format!(
                                "Duplicate JSON key {key:?} at {path}"
                            )));
                        }
                        map.next_value_seed(ValueSeed::new(path, self.numbers))
                    })?;
                    values.insert(key, value);
                }
            }
        }
        Ok(Value::Object(values))
    }
}

enum ObjectKey {
    Input(String),
    Number,
}

impl<'de> Deserialize<'de> for ObjectKey {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct KeyVisitor;

        impl<'de> Visitor<'de> for KeyVisitor {
            type Value = ObjectKey;

            fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
                formatter.write_str("a JSON object key")
            }

            fn visit_str<E>(self, key: &str) -> Result<ObjectKey, E> {
                Ok(ObjectKey::Input(key.to_owned()))
            }

            fn visit_string<E>(self, key: String) -> Result<ObjectKey, E> {
                Ok(ObjectKey::Input(key))
            }

            fn visit_borrowed_str<E>(self, key: &'de str) -> Result<ObjectKey, E> {
                if key == "$serde_json::private::Number" {
                    Ok(ObjectKey::Number)
                } else {
                    Ok(ObjectKey::Input(key.to_owned()))
                }
            }
        }

        deserializer.deserialize_str(KeyVisitor)
    }
}

#[cfg(test)]
mod tests {
    use super::from_reader;

    #[test]
    fn exact_numbers_keep_their_text_even_inside_arrays() {
        let source = br#"{"n":[170141183460469231731687303715884105728,1.2345678901234567890123456789,1E+400,-0],"1E3":"quoted \"2e3\"","m":1e3}"#;
        let value = from_reader(&source[..]).expect("exact numbers");
        assert_eq!(
            value["n"].to_string(),
            "[170141183460469231731687303715884105728,1.2345678901234567890123456789,1E+400,-0]"
        );
        assert_eq!(value["1E3"], "quoted \"2e3\"");
        assert_eq!(value["m"].to_string(), "1e3");
        assert_eq!(from_reader(&b"1E-003"[..]).unwrap().to_string(), "1E-003");
    }

    #[test]
    fn literal_number_marker_is_an_ordinary_input_key() {
        let source = br#"{"$serde_json::private::Number":"not a number","n":1.25}"#;
        let value = from_reader(&source[..]).expect("ordinary input object");
        assert_eq!(value["$serde_json::private::Number"], "not a number");
        assert_eq!(value["n"].to_string(), "1.25");

        let duplicate =
            br#"{"$serde_json::private::Number":"1","\u0024serde_json::private::Number":"2"}"#;
        let error = from_reader(&duplicate[..]).expect_err("duplicate marker key");
        assert!(error.to_string().contains("Duplicate JSON key"));
    }

    #[test]
    fn duplicate_error_uses_decoded_keys_and_json_pointer_escaping() {
        let source = br#"{"a/b":{"~":[{"user":"alice","\u0075ser":"bob"}]}}"#;
        let error = from_reader(&source[..]).expect_err("nested duplicate");
        assert!(error
            .to_string()
            .contains("Duplicate JSON key \"user\" at /a~1b/~0/0/user"));
    }
}
