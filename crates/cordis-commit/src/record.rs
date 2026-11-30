//! On-disk record format.
//!
//! One record per line, ASCII only:
//!
//! ```text
//! <op> <unix_ms> <hex(key)> <crc32 of the first three fields, 8 hex digits>\n
//! ```
//!
//! `op` is `P` (pending: the side effect may have started), `D` (done) or
//! `A` (aborted: the action reported it did not happen). Keys are
//! hex-encoded so they can hold any bytes, newlines included. A line without
//! its trailing newline, or whose checksum does not match, was torn by a
//! crash mid-write.

/// What a record says about its key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Op {
    Pending,
    Done,
    Aborted,
}

impl Op {
    fn tag(self) -> char {
        match self {
            Self::Pending => 'P',
            Self::Done => 'D',
            Self::Aborted => 'A',
        }
    }

    fn from_tag(tag: &str) -> Option<Self> {
        match tag {
            "P" => Some(Self::Pending),
            "D" => Some(Self::Done),
            "A" => Some(Self::Aborted),
            _ => None,
        }
    }
}

/// A decoded record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Record {
    pub(crate) op: Op,
    pub(crate) at_ms: u64,
    pub(crate) key: String,
}

const CRC_TABLE: [u32; 256] = {
    let mut table = [0u32; 256];
    let mut i = 0;
    while i < 256 {
        #[allow(clippy::cast_possible_truncation)]
        let mut crc = i as u32;
        let mut bit = 0;
        while bit < 8 {
            crc = if crc & 1 == 1 {
                0xEDB8_8320 ^ (crc >> 1)
            } else {
                crc >> 1
            };
            bit += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
};

/// CRC-32 (IEEE 802.3), the checksum zlib and Ethernet use.
pub(crate) fn crc32(bytes: &[u8]) -> u32 {
    let mut crc = !0u32;
    for &byte in bytes {
        crc = CRC_TABLE[((crc ^ u32::from(byte)) & 0xFF) as usize] ^ (crc >> 8);
    }
    !crc
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

fn unhex(text: &str) -> Option<Vec<u8>> {
    if !text.len().is_multiple_of(2) {
        return None;
    }
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(text.get(i..i + 2)?, 16).ok())
        .collect()
}

impl Record {
    /// The full line, newline included.
    pub(crate) fn encode(&self) -> String {
        let body = format!(
            "{} {} {}",
            self.op.tag(),
            self.at_ms,
            hex(self.key.as_bytes())
        );
        format!("{body} {:08x}\n", crc32(body.as_bytes()))
    }

    /// Decode one line (without its newline). `None` for a torn or corrupt
    /// line.
    pub(crate) fn decode(line: &str) -> Option<Self> {
        let (body, crc) = line.rsplit_once(' ')?;
        if crc.len() != 8 || u32::from_str_radix(crc, 16).ok()? != crc32(body.as_bytes()) {
            return None;
        }
        let mut fields = body.splitn(3, ' ');
        let op = Op::from_tag(fields.next()?)?;
        let at_ms = fields.next()?.parse().ok()?;
        let key = String::from_utf8(unhex(fields.next()?)?).ok()?;
        Some(Self { op, at_ms, key })
    }
}

#[cfg(test)]
mod tests {
    use super::{Op, Record, crc32};

    #[test]
    fn crc32_matches_the_standard_check_value() {
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
    }

    #[test]
    fn records_round_trip_any_key() {
        for key in ["alarm:zone-a:42", "with space", "new\nline", "ü-ñ", ""] {
            for op in [Op::Pending, Op::Done, Op::Aborted] {
                let record = Record {
                    op,
                    at_ms: 1_764_500_000_000,
                    key: key.to_owned(),
                };
                let line = record.encode();
                assert!(line.ends_with('\n') && line.is_ascii());
                assert_eq!(Record::decode(line.trim_end_matches('\n')), Some(record));
            }
        }
    }

    #[test]
    fn torn_or_flipped_lines_are_rejected() {
        let line = Record {
            op: Op::Done,
            at_ms: 7,
            key: "k".into(),
        }
        .encode();
        let line = line.trim_end_matches('\n');
        for cut in 0..line.len() {
            assert_eq!(Record::decode(&line[..cut]), None, "prefix of {cut} bytes");
        }
        let flipped = line.replacen('D', "P", 1);
        assert_eq!(Record::decode(&flipped), None);
    }
}
