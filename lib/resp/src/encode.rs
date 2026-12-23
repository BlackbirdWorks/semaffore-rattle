/// A command that cannot be written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EncodeError {
    /// A command with no name.
    Empty,
}

impl std::fmt::Display for EncodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Empty => f.write_str("a command needs a name"),
        }
    }
}

impl std::error::Error for EncodeError {}

/// Appends one command as an array of bulk strings. A pipeline is several appends.
///
/// # Errors
/// [`EncodeError::Empty`] for no parts; nothing is appended.
pub fn encode_command<T: AsRef<[u8]>>(out: &mut Vec<u8>, parts: &[T]) -> Result<(), EncodeError> {
    if parts.is_empty() {
        return Err(EncodeError::Empty);
    }
    header(out, b'*', parts.len());
    for part in parts {
        let part = part.as_ref();
        header(out, b'$', part.len());
        out.extend_from_slice(part);
        out.extend_from_slice(b"\r\n");
    }
    Ok(())
}

fn header(out: &mut Vec<u8>, kind: u8, length: usize) {
    out.push(kind);
    out.extend_from_slice(length.to_string().as_bytes());
    out.extend_from_slice(b"\r\n");
}
