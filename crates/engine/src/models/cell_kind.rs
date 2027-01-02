// Source cell types are independent of the inferred type of a whole column.
crate::wire_enum::define! {
    CellKind {
        Array => "array",
        Bool => "bool",
        Float => "float",
        Int => "int",
        Missing => "missing",
        Null => "null",
        Object => "object",
        String => "string",
    }
}

impl PartialEq<&str> for CellKind {
    fn eq(&self, other: &&str) -> bool {
        self.as_str() == *other
    }
}
