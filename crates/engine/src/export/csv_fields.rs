/// Recoverable CSV rows end early where trailing cells are absent. A present
/// empty string still occupies a field.
#[derive(Default)]
pub(crate) struct CsvRecord {
    fields: csv::StringRecord,
    last_present: usize,
    missing: usize,
}

#[derive(Default)]
pub(super) struct MissingFields {
    pub shortened: bool,
    pub converted_to_empty: bool,
}

impl CsvRecord {
    pub(crate) fn clear(&mut self) {
        self.fields.clear();
        self.last_present = 0;
        self.missing = 0;
    }

    pub(crate) fn push(&mut self, value: Option<&str>) {
        self.fields.push_field(value.unwrap_or_default());
        match value {
            Some(_) => self.last_present = self.fields.len(),
            None => self.missing += 1,
        }
    }

    pub(crate) fn finish(&mut self) -> &csv::StringRecord {
        // A zero-field row cannot be distinguished from an ignored blank line.
        if self.last_present > 0 {
            self.fields.truncate(self.last_present);
        }
        &self.fields
    }

    pub(super) fn missing_fields(&self) -> MissingFields {
        let omitted = if self.last_present > 0 {
            self.fields.len() - self.last_present
        } else {
            0
        };
        MissingFields {
            shortened: omitted > 0,
            converted_to_empty: self.missing > omitted,
        }
    }
}
