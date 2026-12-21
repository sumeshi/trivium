use serde::{Deserialize, Serialize};

// Source cell types are independent of the inferred type of a whole column.
macro_rules! cell_kinds {
    ($($kind:ident => $name:literal),+ $(,)?) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, ts_rs::TS)]
        pub enum CellKind {
            $(#[serde(rename = $name)] $kind),+
        }

        impl CellKind {
            pub const ALL: &'static [Self] = &[$(Self::$kind),+];

            pub const fn as_str(self) -> &'static str {
                match self { $(Self::$kind => $name),+ }
            }

            pub fn parse(name: &str) -> Option<Self> {
                match name { $($name => Some(Self::$kind),)+ _ => None }
            }
        }
    };
}

cell_kinds! {
    Array => "array",
    Bool => "bool",
    Float => "float",
    Int => "int",
    Missing => "missing",
    Null => "null",
    Object => "object",
    String => "string",
}

impl PartialEq<&str> for CellKind {
    fn eq(&self, other: &&str) -> bool {
        self.as_str() == *other
    }
}
