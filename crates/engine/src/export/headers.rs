use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
};

use crate::{
    models::{ColumnMeta, ProjectMeta},
    search::fold_case,
};

fn column_headers(source: &ProjectMeta) -> impl Iterator<Item = (&ColumnMeta, &str)> {
    // Dropping the leading slash of //host would turn it into another field's /host.
    let keep_pointers = source
        .columns
        .iter()
        .any(|column| column.source == "/" || column.source.starts_with("//"));
    source.columns.iter().map(move |column| {
        let header = if keep_pointers || column.source.is_empty() {
            &column.source
        } else if let Some(alias) = &column.alias {
            alias
        } else if source.is_json() {
            column.source.strip_prefix('/').unwrap_or(&column.source)
        } else if column.needs_source_identity() || crate::import::columns::reserved(&column.source)
        {
            &column.source
        } else {
            &column.label
        };
        (column, header)
    })
}

pub(crate) fn data_headers(source: &ProjectMeta, columns: &[String]) -> Vec<String> {
    let headers: HashMap<_, _> = column_headers(source)
        .map(|(column, header)| (&column.id, header))
        .collect();
    columns
        .iter()
        .map(|id| headers.get(id).copied().unwrap_or(id).to_owned())
        .collect()
}

/// Even an omitted field can be referenced by a portable rule.
pub(crate) struct GeneratedHeaders<'a>(HashSet<Cow<'a, str>>);

impl<'a> GeneratedHeaders<'a> {
    pub(crate) fn new(source: &'a ProjectMeta) -> Self {
        let mut reserved = HashSet::new();
        for (column, header) in column_headers(source) {
            if header != column.source && header != column.label {
                reserved.insert(fold_case(header));
            }
            reserved.insert(fold_case(&column.label));
            if column.label != column.source {
                reserved.insert(fold_case(&column.source));
            }
        }
        Self(reserved)
    }

    pub(crate) fn grouped(&mut self, name: &str, kind: &str) -> String {
        // Keep possible annotation columns recognizable by export privacy checks.
        let header = if let Some(canonical) = crate::annotation_columns::possible_annotation(name) {
            self.annotation(canonical)
        } else {
            let base = if name.is_empty() { "Column" } else { name };
            self.metric(&format!("{base} ({kind})"))
        };
        self.0.insert(Cow::Owned(fold_case(&header).into_owned()));
        header
    }

    pub(crate) fn metric(&self, name: &str) -> String {
        self.next(name, " (", ")")
    }

    pub(super) fn annotation(&self, name: &str) -> String {
        self.next(name, "_", "")
    }

    fn next(&self, name: &str, prefix: &str, suffix: &str) -> String {
        // A second grouping may see only Count (2). Never recycle Count.
        let base = fold_case(name);
        let last = self
            .0
            .iter()
            .filter_map(|header| {
                let tail = header.strip_prefix(base.as_ref())?;
                if tail.is_empty() {
                    return Some(1);
                }
                let index = tail.strip_prefix(prefix)?.strip_suffix(suffix)?;
                index.parse::<usize>().ok().filter(|n| *n >= 2)
            })
            .max();
        let Some(mut index) = last else {
            return name.to_owned();
        };
        loop {
            index = index.checked_add(1).unwrap_or(2);
            let header = format!("{name}{prefix}{index}{suffix}");
            if !self.0.contains(&fold_case(&header)) {
                return header;
            }
        }
    }
}
