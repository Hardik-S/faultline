//! Framing on a byte stream: `len: u32 LE | payload`. Raft messages, client
//! requests and replies are already self-delimiting byte strings; TCP only
//! needs to know where one ends.

use std::io::{self, Read, Write};

/// The biggest frame either side accepts. A corrupt or hostile length
/// would otherwise make the reader allocate up to 4 GiB.
pub const MAX: usize = 64 << 20;

/// Writes one frame in a single `write_all`, so a frame from one writer is
/// never split around another's.
pub fn write(w: &mut impl Write, payload: &[u8]) -> io::Result<()> {
    if payload.len() > MAX {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "frame too big"));
    }
    let mut buf = Vec::with_capacity(4 + payload.len());
    buf.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    buf.extend_from_slice(payload);
    w.write_all(&buf)
}

/// Reads one frame. `None` when the stream ended cleanly between frames;
/// an error when it ended inside one or the length is over `MAX`.
pub fn read(r: &mut impl Read) -> io::Result<Option<Vec<u8>>> {
    let mut len = [0; 4];
    let mut got = 0;
    while got < 4 {
        match r.read(&mut len[got..])? {
            0 if got == 0 => return Ok(None),
            0 => return Err(io::ErrorKind::UnexpectedEof.into()),
            n => got += n,
        }
    }
    let len = u32::from_le_bytes(len) as usize;
    if len > MAX {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "frame too big"));
    }
    let mut payload = vec![0; len];
    r.read_exact(&mut payload)?;
    Ok(Some(payload))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn frames_round_trip_back_to_back() {
        let mut buf = Vec::new();
        for p in [&b"hello"[..], b"", &[0xff; 300]] {
            write(&mut buf, p).unwrap();
        }
        let mut r = Cursor::new(buf);
        assert_eq!(read(&mut r).unwrap().unwrap(), b"hello");
        assert_eq!(read(&mut r).unwrap().unwrap(), b"");
        assert_eq!(read(&mut r).unwrap().unwrap(), [0xff; 300]);
        assert_eq!(read(&mut r).unwrap(), None, "clean end");
    }

    /// A peer that dies mid-frame must not look like one that hung up.
    #[test]
    fn a_stream_cut_inside_a_frame_is_an_error() {
        let mut buf = Vec::new();
        write(&mut buf, b"hello").unwrap();
        for cut in [2, 4, 7] {
            let r = read(&mut Cursor::new(&buf[..cut]));
            assert_eq!(
                r.unwrap_err().kind(),
                io::ErrorKind::UnexpectedEof,
                "cut at {cut}"
            );
        }
    }

    #[test]
    fn an_oversized_length_is_refused_before_allocating() {
        let buf = (MAX as u32 + 1).to_le_bytes();
        let r = read(&mut Cursor::new(buf));
        assert_eq!(r.unwrap_err().kind(), io::ErrorKind::InvalidData);
    }
}
