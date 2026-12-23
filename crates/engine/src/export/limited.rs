use std::io::{self, Write};

/// Limit the encoded file, including quoting and separators, as it is written.
pub(crate) fn write_limited<T, E>(
    output: &mut impl Write,
    limit: u64,
    limit_error: impl FnOnce() -> E,
    write: impl FnOnce(&mut dyn Write) -> Result<T, E>,
) -> Result<T, E> {
    let mut writer = LimitedWriter {
        output,
        remaining: limit,
        exceeded: false,
    };
    let result = write(&mut writer);
    if writer.exceeded {
        return Err(limit_error());
    }
    result
}

struct LimitedWriter<'a, W> {
    output: &'a mut W,
    remaining: u64,
    exceeded: bool,
}

impl<W: Write> Write for LimitedWriter<'_, W> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() as u64 > self.remaining {
            self.exceeded = true;
            return Err(io::Error::from(io::ErrorKind::FileTooLarge));
        }
        let count = self.output.write(bytes)?;
        self.remaining -= count as u64;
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
        let error = write_limited(
            &mut bytes,
            4,
            || anyhow::anyhow!("over limit"),
            |writer| {
                writer.write_all(b"ab")?;
                writer.write_all(b"cd")?;
                writer.write_all(b"e")?;
                Ok(())
            },
        )
        .unwrap_err();
        assert_eq!(error.to_string(), "over limit");
        assert_eq!(bytes, b"abcd");
    }
}
