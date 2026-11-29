use std::io::{self, Write};

use anyhow::{bail, Result};

/// Limit the encoded file, including quoting and separators, as it is written.
pub(crate) fn write_limited(
    output: &mut impl Write,
    limit: usize,
    message: &'static str,
    write: impl FnOnce(&mut dyn Write) -> Result<()>,
) -> Result<()> {
    let mut writer = LimitedWriter {
        output,
        remaining: limit,
        exceeded: false,
    };
    let result = write(&mut writer);
    if writer.exceeded {
        bail!(message);
    }
    result
}

struct LimitedWriter<'a, W> {
    output: &'a mut W,
    remaining: usize,
    exceeded: bool,
}

impl<W: Write> Write for LimitedWriter<'_, W> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.remaining {
            self.exceeded = true;
            return Err(io::Error::from(io::ErrorKind::FileTooLarge));
        }
        let count = self.output.write(bytes)?;
        self.remaining -= count;
        Ok(count)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.output.flush()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn writer_accepts_the_exact_budget_and_never_writes_a_chunk_beyond_it() {
        let mut bytes = Vec::new();
        let error = write_limited(&mut bytes, 4, "over limit", |writer| {
            writer.write_all(b"ab")?;
            writer.write_all(b"cd")?;
            writer.write_all(b"e")?;
            Ok(())
        })
        .unwrap_err();
        assert_eq!(error.to_string(), "over limit");
        assert_eq!(bytes, b"abcd");
    }
}
