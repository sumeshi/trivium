//! Named formats scan selected JSON primitives rather than serialized keys or escapes.
use std::{borrow::Cow, collections::BTreeMap, fmt};

use serde::de::{self, DeserializeSeed, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;

use crate::{error::AppError, value_utils::decode_json_path};

#[derive(Debug, Default)]
pub(crate) struct JsonSelection {
    selected: bool,
    children: BTreeMap<String, JsonSelection>,
}

impl JsonSelection {
    pub(super) const WHOLE: Self = Self {
        selected: true,
        children: BTreeMap::new(),
    };

    pub(crate) fn add_source(&mut self, source: &str) -> Result<(), AppError> {
        let path = decode_json_path(source).ok_or_else(|| {
            AppError::Message(
                "JSON pattern matching requires source column paths. Reimport this project.".into(),
            )
        })?;
        self.insert(&path);
        Ok(())
    }

    fn insert(&mut self, tokens: &[String]) {
        if self.selected {
            return;
        }
        if let Some((first, rest)) = tokens.split_first() {
            self.children.entry(first.clone()).or_default().insert(rest);
        } else {
            self.selected = true;
            self.children.clear();
        }
    }

    fn child(&self, key: &str) -> Option<&Self> {
        if self.selected {
            Some(self)
        } else {
            self.children.get(key)
        }
    }

    pub(crate) fn scan(
        &self,
        text: &str,
        row: usize,
        sink: &mut impl PrimitiveSink,
    ) -> Result<bool, AppError> {
        sink.check()?;
        let mut state = Walk {
            sink,
            outcome: None,
        };
        let mut parser = serde_json::Deserializer::from_str(text);
        let result = parser.deserialize_any(Container {
            selection: self,
            state: &mut state,
        });
        if let Some(outcome) = state.outcome {
            return outcome;
        }
        result.and_then(|()| parser.end()).map_err(|error| {
            AppError::Message(format!(
                "Could not read JSON source row {}: {error}",
                row + 1
            ))
        })?;
        state.sink.check()?;
        Ok(false)
    }
}

pub(crate) trait PrimitiveSink {
    fn check(&mut self) -> Result<(), AppError>;
    fn check_scratch(&self, _bytes: usize) -> Result<(), AppError> {
        Ok(())
    }
    /// Return true once the caller has all the values it needs.
    fn visit(&mut self, text: &str, transient: usize) -> Result<bool, AppError>;
}

struct Walk<'a, S> {
    sink: &'a mut S,
    outcome: Option<Result<bool, AppError>>,
}

impl<S: PrimitiveSink> Walk<'_, S> {
    fn stop<E: de::Error>(&mut self, outcome: Result<bool, AppError>) -> E {
        self.outcome = Some(outcome);
        de::Error::custom("JSON scan stopped")
    }

    fn check<E: de::Error>(&mut self) -> Result<(), E> {
        self.sink.check().map_err(|error| self.stop(Err(error)))
    }

    fn emit<E: de::Error>(&mut self, text: &str, transient: usize) -> Result<(), E> {
        match self.sink.visit(text, transient) {
            Ok(false) => Ok(()),
            outcome => Err(self.stop(outcome)),
        }
    }

    fn value<E: de::Error>(&mut self, raw: &RawValue, selection: &JsonSelection) -> Result<(), E> {
        self.check()?;
        let text = raw.get();
        let mut parser = serde_json::Deserializer::from_str(text);
        let result = match text.as_bytes()[0] {
            b'{' => parser.deserialize_map(Container {
                selection,
                state: self,
            }),
            // Arrays are single imported columns. Only descend through one
            // when the column was selected, never by an object key.
            b'[' if selection.selected => parser.deserialize_seq(Container {
                selection,
                state: self,
            }),
            b'"' if selection.selected => {
                if !text.contains('\\') {
                    return self.emit(&text[1..text.len() - 1], 0);
                }
                let transient = text.len().saturating_mul(2);
                self.sink
                    .check_scratch(transient)
                    .map_err(|error| self.stop(Err(error)))?;
                parser.deserialize_str(Text {
                    state: self,
                    transient,
                })
            }
            b'n' => return Ok(()),
            _ if selection.selected => return self.emit(text, 0),
            _ => return Ok(()),
        };
        result.map_err(E::custom)
    }
}

struct SelectedValue<'sel, 'walk, 'sink, S> {
    selection: &'sel JsonSelection,
    state: &'walk mut Walk<'sink, S>,
}

impl<'de, S: PrimitiveSink> DeserializeSeed<'de> for SelectedValue<'_, '_, '_, S> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        let raw = <&RawValue>::deserialize(deserializer)?;
        self.state.value(raw, self.selection)
    }
}

struct Container<'sel, 'walk, 'sink, S> {
    selection: &'sel JsonSelection,
    state: &'walk mut Walk<'sink, S>,
}

impl<'de, S: PrimitiveSink> Visitor<'de> for Container<'_, '_, '_, S> {
    type Value = ();

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("a stored JSON source object or array")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        while let Some(key) = map.next_key::<Key<'de>>()? {
            self.state.check()?;
            if let Some(selection) = self.selection.child(&key.0) {
                map.next_value_seed(SelectedValue {
                    selection,
                    state: &mut *self.state,
                })?;
            } else {
                map.next_value::<IgnoredAny>()?;
            }
        }
        Ok(())
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut sequence: A) -> Result<(), A::Error> {
        loop {
            self.state.check()?;
            if sequence
                .next_element_seed(SelectedValue {
                    selection: self.selection,
                    state: &mut *self.state,
                })?
                .is_none()
            {
                return Ok(());
            }
        }
    }
}

struct Text<'walk, 'sink, S> {
    state: &'walk mut Walk<'sink, S>,
    transient: usize,
}

impl<'de, S: PrimitiveSink> Visitor<'de> for Text<'_, '_, S> {
    type Value = ();

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("a JSON string")
    }

    fn visit_str<E: de::Error>(self, text: &str) -> Result<(), E> {
        self.state.emit(text, self.transient)
    }
}

struct Key<'a>(Cow<'a, str>);

impl<'de> Deserialize<'de> for Key<'de> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct KeyVisitor;

        impl<'de> Visitor<'de> for KeyVisitor {
            type Value = Key<'de>;

            fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
                formatter.write_str("a JSON object key")
            }

            fn visit_borrowed_str<E: de::Error>(self, value: &'de str) -> Result<Key<'de>, E> {
                Ok(Key(Cow::Borrowed(value)))
            }

            fn visit_str<E: de::Error>(self, value: &str) -> Result<Key<'de>, E> {
                Ok(Key(Cow::Owned(value.into())))
            }
        }

        deserializer.deserialize_str(KeyVisitor)
    }
}
