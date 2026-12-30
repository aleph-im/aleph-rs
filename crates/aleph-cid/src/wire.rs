//! The little of protobuf that reading blocks needs, without copying.
//!
//! prost is not used to read: it takes fields in any order and as often as they
//! come, where dag-pb has to refuse them, and it copies the data.

/// Bytes that are not a protobuf message: cut, or a number over 64 bits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Malformed;

/// The LEB128 number at the start of `bytes` and how many bytes it takes, or
/// `None` when `bytes` ends inside it. Longer forms than needed are accepted.
pub(crate) fn uvarint(bytes: &[u8]) -> Result<Option<(u64, usize)>, Malformed> {
    let mut value = 0u64;
    for (i, byte) in bytes.iter().enumerate() {
        // The tenth byte holds the last of the 64 bits, and nothing else.
        if i == 9 && *byte > 1 {
            return Err(Malformed);
        }
        value |= u64::from(byte & 0x7F) << (7 * i);
        if byte & 0x80 == 0 {
            return Ok(Some((value, i + 1)));
        }
    }
    Ok(None)
}

#[derive(Debug)]
pub(crate) enum Value<'a> {
    Number(u64),
    Bytes(&'a [u8]),
    /// 4 or 8 bytes. No message we read has any, so what they hold is dropped.
    Fixed,
}

/// Goes through the fields of one message.
pub(crate) struct Fields<'a> {
    rest: &'a [u8],
}

impl<'a> Fields<'a> {
    pub fn new(bytes: &'a [u8]) -> Self {
        Self { rest: bytes }
    }

    /// The number of the next field and its value, or `None` at the end.
    pub fn next(&mut self) -> Result<Option<(u64, Value<'a>)>, Malformed> {
        if self.rest.is_empty() {
            return Ok(None);
        }
        let tag = self.number()?;
        let value = match tag & 7 {
            0 => Value::Number(self.number()?),
            1 => self.take(8).map(|_| Value::Fixed)?,
            2 => {
                let len = self.number()?;
                Value::Bytes(self.take(len)?)
            }
            5 => self.take(4).map(|_| Value::Fixed)?,
            // 3 and 4 are groups, that protobuf gave up; 6 and 7 are nothing.
            _ => return Err(Malformed),
        };
        Ok(Some((tag >> 3, value)))
    }

    fn number(&mut self) -> Result<u64, Malformed> {
        let (value, len) = uvarint(self.rest)?.ok_or(Malformed)?;
        self.rest = &self.rest[len..];
        Ok(value)
    }

    fn take(&mut self, len: u64) -> Result<&'a [u8], Malformed> {
        let len = usize::try_from(len).map_err(|_| Malformed)?;
        let (taken, rest) = self.rest.split_at_checked(len).ok_or(Malformed)?;
        self.rest = rest;
        Ok(taken)
    }
}
