//! RESP request parsing and reply encoding.
//!
//! Requests are parsed in place from the connection's read buffer: a complete
//! frame is split off and frozen once, and every argument is a `Bytes` slice of
//! that frame, so arguments are never copied. An incomplete frame returns
//! `Ok(None)` and leaves the buffer untouched.

use bytes::{BufMut, Bytes, BytesMut};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Protocol {
    Resp2,
    Resp3,
}

pub trait ReplyOutput: Send {
    fn buffer(&mut self) -> &mut BytesMut;
    fn protocol(&self) -> Protocol;
    fn set_protocol(&mut self, protocol: Protocol);
}

impl ReplyOutput for BytesMut {
    fn buffer(&mut self) -> &mut BytesMut {
        self
    }

    fn protocol(&self) -> Protocol {
        Protocol::Resp2
    }

    fn set_protocol(&mut self, _: Protocol) {}
}

pub struct ProtocolWriter<'a> {
    buffer: &'a mut BytesMut,
    protocol: Protocol,
}

impl<'a> ProtocolWriter<'a> {
    pub fn new(buffer: &'a mut BytesMut, protocol: Protocol) -> ProtocolWriter<'a> {
        ProtocolWriter { buffer, protocol }
    }
}

impl ReplyOutput for ProtocolWriter<'_> {
    fn buffer(&mut self) -> &mut BytesMut {
        self.buffer
    }

    fn protocol(&self) -> Protocol {
        self.protocol
    }

    fn set_protocol(&mut self, protocol: Protocol) {
        self.protocol = protocol;
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParseError {
    Protocol(&'static str),
    TooLarge(&'static str),
}

impl std::fmt::Display for ParseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ParseError::Protocol(m) => write!(f, "Protocol error: {m}"),
            ParseError::TooLarge(m) => write!(f, "Protocol error: {m}"),
        }
    }
}

impl std::error::Error for ParseError {}

#[derive(Debug, Clone, Copy)]
pub struct Limits {
    /// Largest accepted bulk string.
    pub max_bulk: usize,
    /// Largest accepted argument count.
    pub max_args: usize,
    /// Longest accepted inline command line.
    pub max_inline: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Limits {
            max_bulk: 512 << 20,
            max_args: 1 << 20,
            max_inline: 64 << 10,
        }
    }
}

/// Longest `*<n>` / `$<n>` header line, including CRLF.
const MAX_HEADER: usize = 24;

/// Parses one command. Returns `Ok(Some(args))` and consumes the frame when a
/// whole command is buffered, `Ok(None)` when more bytes are needed. An empty
/// `args` means an empty inline line or `*0`, which callers should skip.
pub fn parse_command(buf: &mut BytesMut, lim: &Limits) -> Result<Option<Vec<Bytes>>, ParseError> {
    match buf.first() {
        None => Ok(None),
        Some(b'*') => parse_multibulk(buf, lim),
        Some(_) => parse_inline(buf, lim),
    }
}

fn parse_multibulk(buf: &mut BytesMut, lim: &Limits) -> Result<Option<Vec<Bytes>>, ParseError> {
    let Some((n, mut pos)) = read_int(buf, 1)? else {
        return Ok(None);
    };
    if n <= 0 {
        let _ = buf.split_to(pos);
        return Ok(Some(Vec::new()));
    }
    let n = n as usize;
    if n > lim.max_args {
        return Err(ParseError::TooLarge("too many arguments"));
    }
    let mut spans = Vec::with_capacity(n.min(64));
    for _ in 0..n {
        match buf.get(pos) {
            None => return Ok(None),
            Some(b'$') => {}
            Some(_) => return Err(ParseError::Protocol("expected '$'")),
        }
        let Some((len, start)) = read_int(buf, pos + 1)? else {
            return Ok(None);
        };
        if len < 0 {
            return Err(ParseError::Protocol("invalid bulk length"));
        }
        let len = len as usize;
        if len > lim.max_bulk {
            return Err(ParseError::TooLarge("invalid bulk length"));
        }
        let end = start + len;
        if buf.len() < end + 2 {
            return Ok(None);
        }
        if &buf[end..end + 2] != b"\r\n" {
            return Err(ParseError::Protocol("expected CRLF after bulk"));
        }
        spans.push((start, end));
        pos = end + 2;
    }
    let frame = buf.split_to(pos).freeze();
    Ok(Some(
        spans.into_iter().map(|(s, e)| frame.slice(s..e)).collect(),
    ))
}

/// Reads a decimal integer terminated by CRLF starting at `start`. Returns the
/// value and the index just past the CRLF.
fn read_int(buf: &[u8], start: usize) -> Result<Option<(i64, usize)>, ParseError> {
    let hay = &buf[start.min(buf.len())..];
    let Some(nl) = hay.iter().take(MAX_HEADER).position(|&b| b == b'\n') else {
        if hay.len() >= MAX_HEADER {
            return Err(ParseError::Protocol("header line too long"));
        }
        return Ok(None);
    };
    if nl == 0 || hay[nl - 1] != b'\r' {
        return Err(ParseError::Protocol("expected CRLF"));
    }
    let n = std::str::from_utf8(&hay[..nl - 1])
        .ok()
        .and_then(|s| s.parse::<i64>().ok())
        .ok_or(ParseError::Protocol("invalid length"))?;
    Ok(Some((n, start + nl + 1)))
}

fn parse_inline(buf: &mut BytesMut, lim: &Limits) -> Result<Option<Vec<Bytes>>, ParseError> {
    let Some(nl) = buf.iter().position(|&b| b == b'\n') else {
        if buf.len() > lim.max_inline {
            return Err(ParseError::TooLarge("too big inline request"));
        }
        return Ok(None);
    };
    let line = buf.split_to(nl + 1).freeze();
    let body = line.slice(..nl - usize::from(nl > 0 && line[nl - 1] == b'\r'));
    let mut args = Vec::new();
    let mut i = 0;
    while i < body.len() {
        while i < body.len() && body[i].is_ascii_whitespace() {
            i += 1;
        }
        let s = i;
        while i < body.len() && !body[i].is_ascii_whitespace() {
            i += 1;
        }
        if s < i {
            args.push(body.slice(s..i));
        }
    }
    if args.len() > lim.max_args {
        return Err(ParseError::TooLarge("too many arguments"));
    }
    Ok(Some(args))
}

/// Encodes a request as a RESP array of bulk strings.
pub fn encode_command<A: AsRef<[u8]>>(out: &mut BytesMut, args: &[A]) {
    array_len(out, args.len());
    for a in args {
        bulk(out, a.as_ref());
    }
}

pub fn simple(out: &mut (impl ReplyOutput + ?Sized), s: &str) {
    let out = out.buffer();
    out.reserve(s.len() + 3);
    out.put_u8(b'+');
    out.put_slice(s.as_bytes());
    out.put_slice(b"\r\n");
}

pub fn error(out: &mut (impl ReplyOutput + ?Sized), s: &str) {
    let out = out.buffer();
    out.reserve(s.len() + 3);
    out.put_u8(b'-');
    out.put_slice(s.as_bytes());
    out.put_slice(b"\r\n");
}

pub fn int(out: &mut (impl ReplyOutput + ?Sized), n: i64) {
    header(out.buffer(), b':', n);
}

pub fn bulk(out: &mut (impl ReplyOutput + ?Sized), b: &[u8]) {
    let out = out.buffer();
    header(out, b'$', b.len() as i64);
    out.reserve(b.len() + 2);
    out.put_slice(b);
    out.put_slice(b"\r\n");
}

pub fn null(out: &mut (impl ReplyOutput + ?Sized)) {
    match out.protocol() {
        Protocol::Resp2 => out.buffer().put_slice(b"$-1\r\n"),
        Protocol::Resp3 => out.buffer().put_slice(b"_\r\n"),
    }
}

pub fn null_array(out: &mut (impl ReplyOutput + ?Sized)) {
    match out.protocol() {
        Protocol::Resp2 => out.buffer().put_slice(b"*-1\r\n"),
        Protocol::Resp3 => out.buffer().put_slice(b"_\r\n"),
    }
}

pub fn array_len(out: &mut (impl ReplyOutput + ?Sized), n: usize) {
    header(out.buffer(), b'*', n as i64);
}

pub fn map_len(out: &mut (impl ReplyOutput + ?Sized), n: usize) {
    match out.protocol() {
        Protocol::Resp2 => header(out.buffer(), b'*', n.saturating_mul(2) as i64),
        Protocol::Resp3 => header(out.buffer(), b'%', n as i64),
    }
}

pub fn map_len_with_legacy_pairs(out: &mut (impl ReplyOutput + ?Sized), n: usize) {
    match out.protocol() {
        Protocol::Resp2 => array_len(out, n),
        Protocol::Resp3 => header(out.buffer(), b'%', n as i64),
    }
}

pub fn map_key_with_legacy_pair(out: &mut (impl ReplyOutput + ?Sized), key: &[u8]) {
    if out.protocol() == Protocol::Resp2 {
        array_len(out, 2);
    }
    bulk(out, key);
}

pub fn set_len(out: &mut (impl ReplyOutput + ?Sized), n: usize) {
    match out.protocol() {
        Protocol::Resp2 => header(out.buffer(), b'*', n as i64),
        Protocol::Resp3 => header(out.buffer(), b'~', n as i64),
    }
}

pub fn double(out: &mut (impl ReplyOutput + ?Sized), value: f64) {
    let text = crate::zset::format_score(value);
    match out.protocol() {
        Protocol::Resp2 => bulk(out, text.as_bytes()),
        Protocol::Resp3 => {
            let out = out.buffer();
            out.reserve(text.len() + 3);
            out.put_u8(b',');
            out.put_slice(text.as_bytes());
            out.put_slice(b"\r\n");
        }
    }
}

pub fn boolean(out: &mut (impl ReplyOutput + ?Sized), value: bool) {
    match out.protocol() {
        Protocol::Resp2 => int(out, i64::from(value)),
        Protocol::Resp3 => out
            .buffer()
            .put_slice(if value { b"#t\r\n" } else { b"#f\r\n" }),
    }
}

pub fn push(out: &mut (impl ReplyOutput + ?Sized), n: usize) {
    let tag = if out.protocol() == Protocol::Resp3 {
        b'>'
    } else {
        b'*'
    };
    header(out.buffer(), tag, n as i64);
}

fn header(out: &mut BytesMut, tag: u8, n: i64) {
    let mut b = itoa::Buffer::new();
    let s = b.format(n);
    out.reserve(s.len() + 3);
    out.put_u8(tag);
    out.put_slice(s.as_bytes());
    out.put_slice(b"\r\n");
}

/// A decoded server reply, used by clients and tests.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reply {
    Simple(String),
    Error(String),
    Int(i64),
    Bulk(Option<Bytes>),
    Array(Option<Vec<Reply>>),
    Map(Vec<(Reply, Reply)>),
    Set(Vec<Reply>),
    Push(Vec<Reply>),
    Double(String),
    Boolean(bool),
    Null,
    Verbatim(Bytes),
}

impl Reply {
    pub fn bulk(s: &str) -> Reply {
        Reply::Bulk(Some(Bytes::copy_from_slice(s.as_bytes())))
    }
    pub fn ok() -> Reply {
        Reply::Simple("OK".into())
    }
}

/// Parses one reply, consuming it on success.
pub fn parse_reply(buf: &mut BytesMut) -> Result<Option<Reply>, ParseError> {
    let mut pos = 0;
    match reply_at(buf, &mut pos)? {
        Some(r) => {
            let _ = buf.split_to(pos);
            Ok(Some(r))
        }
        None => Ok(None),
    }
}

fn line_at<'a>(buf: &'a [u8], pos: &mut usize) -> Result<Option<&'a [u8]>, ParseError> {
    let hay = &buf[*pos..];
    let Some(nl) = hay.iter().position(|&b| b == b'\n') else {
        return Ok(None);
    };
    if nl == 0 || hay[nl - 1] != b'\r' {
        return Err(ParseError::Protocol("expected CRLF"));
    }
    *pos += nl + 1;
    Ok(Some(&hay[..nl - 1]))
}

fn reply_at(buf: &[u8], pos: &mut usize) -> Result<Option<Reply>, ParseError> {
    let Some(&tag) = buf.get(*pos) else {
        return Ok(None);
    };
    *pos += 1;
    let Some(line) = line_at(buf, pos)? else {
        return Ok(None);
    };
    let text = || String::from_utf8_lossy(line).into_owned();
    let num = || {
        std::str::from_utf8(line)
            .ok()
            .and_then(|s| s.parse::<i64>().ok())
            .ok_or(ParseError::Protocol("invalid integer"))
    };
    Ok(Some(match tag {
        b'+' => Reply::Simple(text()),
        b'-' => Reply::Error(text()),
        b':' => Reply::Int(num()?),
        b',' => Reply::Double(text()),
        b'#' => match line {
            b"t" => Reply::Boolean(true),
            b"f" => Reply::Boolean(false),
            _ => return Err(ParseError::Protocol("invalid boolean")),
        },
        b'_' if line.is_empty() => Reply::Null,
        b'$' => {
            let n = num()?;
            if n < 0 {
                Reply::Bulk(None)
            } else {
                let (s, e) = (*pos, *pos + n as usize);
                if buf.len() < e + 2 {
                    return Ok(None);
                }
                *pos = e + 2;
                Reply::Bulk(Some(Bytes::copy_from_slice(&buf[s..e])))
            }
        }
        b'*' | b'~' | b'>' => {
            let n = num()?;
            if n < 0 {
                if tag == b'*' {
                    Reply::Array(None)
                } else {
                    return Err(ParseError::Protocol("invalid aggregate length"));
                }
            } else {
                let mut v = Vec::with_capacity((n as usize).min(1024));
                for _ in 0..n {
                    match reply_at(buf, pos)? {
                        Some(r) => v.push(r),
                        None => return Ok(None),
                    }
                }
                match tag {
                    b'*' => Reply::Array(Some(v)),
                    b'~' => Reply::Set(v),
                    b'>' => Reply::Push(v),
                    _ => unreachable!(),
                }
            }
        }
        b'%' => {
            let n = num()?;
            if n < 0 {
                return Err(ParseError::Protocol("invalid map length"));
            }
            let mut v = Vec::with_capacity((n as usize).min(1024));
            for _ in 0..n {
                let Some(key) = reply_at(buf, pos)? else {
                    return Ok(None);
                };
                let Some(value) = reply_at(buf, pos)? else {
                    return Ok(None);
                };
                v.push((key, value));
            }
            Reply::Map(v)
        }
        b'=' => {
            let n = num()?;
            if n < 0 {
                return Err(ParseError::Protocol("invalid verbatim length"));
            }
            let n = n as usize;
            let end = pos.saturating_add(n);
            if buf.len() < end + 2 {
                return Ok(None);
            }
            if &buf[end..end + 2] != b"\r\n" {
                return Err(ParseError::Protocol("expected CRLF after verbatim string"));
            }
            let value = Bytes::copy_from_slice(&buf[*pos..end]);
            *pos = end + 2;
            Reply::Verbatim(value)
        }
        _ => return Err(ParseError::Protocol("unknown reply type")),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn parse_all(input: &[u8], chunk: usize) -> Result<Vec<Vec<Bytes>>, ParseError> {
        let lim = Limits::default();
        let mut buf = BytesMut::new();
        let mut out = Vec::new();
        for c in input.chunks(chunk.max(1)) {
            buf.extend_from_slice(c);
            while let Some(cmd) = parse_command(&mut buf, &lim)? {
                out.push(cmd);
            }
        }
        assert!(buf.is_empty(), "leftover bytes: {buf:?}");
        Ok(out)
    }

    fn strs(v: &[Vec<Bytes>]) -> Vec<Vec<&[u8]>> {
        v.iter()
            .map(|c| c.iter().map(|a| &a[..]).collect())
            .collect()
    }

    #[test]
    fn multibulk_and_inline() {
        let input = b"*2\r\n$3\r\nGET\r\n$1\r\nk\r\nPING\r\n  SET  a   b \r\n*0\r\n\r\n";
        let got = parse_all(input, 1 << 20).unwrap();
        assert_eq!(
            strs(&got),
            vec![
                vec![&b"GET"[..], b"k"],
                vec![b"PING"],
                vec![b"SET", b"a", b"b"],
                vec![],
                vec![],
            ]
        );
    }

    #[test]
    fn every_split_point_gives_same_result() {
        let mut input = BytesMut::new();
        encode_command(&mut input, &["SET", "key", "a\r\nbinary\0value"]);
        encode_command(&mut input, &["MGET", "a", "", "c"]);
        input.extend_from_slice(b"INCR n\n");
        let whole = parse_all(&input, input.len()).unwrap();
        for chunk in 1..input.len() {
            assert_eq!(parse_all(&input, chunk).unwrap(), whole, "chunk={chunk}");
        }
    }

    #[test]
    fn rejects_malformed() {
        let lim = Limits {
            max_bulk: 8,
            max_args: 4,
            max_inline: 16,
        };
        let cases: &[&[u8]] = &[
            b"*1\r\n:3\r\n",
            b"*1\r\n$x\r\n",
            b"*1\r\n$-1\r\n",
            b"*1\r\n$3\r\nabcde",
            b"*1\r\n$9\r\n",
            b"*5\r\n",
            b"*1\n",
            b"*99999999999999999999999999\r\n",
            b"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        ];
        for c in cases {
            let mut b = BytesMut::from(&c[..]);
            assert!(
                parse_command(&mut b, &lim).is_err(),
                "{:?}",
                String::from_utf8_lossy(c)
            );
        }
    }

    #[test]
    fn reply_roundtrip() {
        let mut b = BytesMut::new();
        simple(&mut b, "OK");
        error(&mut b, "ERR x");
        int(&mut b, -42);
        bulk(&mut b, b"hi");
        null(&mut b);
        array_len(&mut b, 2);
        bulk(&mut b, b"a");
        null(&mut b);
        let want = vec![
            Reply::ok(),
            Reply::Error("ERR x".into()),
            Reply::Int(-42),
            Reply::bulk("hi"),
            Reply::Bulk(None),
            Reply::Array(Some(vec![Reply::bulk("a"), Reply::Bulk(None)])),
        ];
        let mut got = Vec::new();
        while let Some(r) = parse_reply(&mut b).unwrap() {
            got.push(r);
        }
        assert_eq!(got, want);
    }

    #[test]
    fn resp3_types_roundtrip_and_resp2_degradation() {
        let mut output = BytesMut::new();
        {
            let mut writer = ProtocolWriter::new(&mut output, Protocol::Resp3);
            map_len(&mut writer, 1);
            bulk(&mut writer, b"k");
            set_len(&mut writer, 2);
            bulk(&mut writer, b"a");
            bulk(&mut writer, b"b");
            null(&mut writer);
            double(&mut writer, 1.25);
            boolean(&mut writer, true);
            push(&mut writer, 2);
            bulk(&mut writer, b"invalidate");
            bulk(&mut writer, b"k");
        }
        let mut got = Vec::new();
        while let Some(reply) = parse_reply(&mut output).unwrap() {
            got.push(reply);
        }
        assert_eq!(
            got,
            vec![
                Reply::Map(vec![(
                    Reply::bulk("k"),
                    Reply::Set(vec![Reply::bulk("a"), Reply::bulk("b")]),
                )]),
                Reply::Null,
                Reply::Double("1.25".into()),
                Reply::Boolean(true),
                Reply::Push(vec![Reply::bulk("invalidate"), Reply::bulk("k")]),
            ]
        );

        let mut output = BytesMut::new();
        {
            let mut writer = ProtocolWriter::new(&mut output, Protocol::Resp2);
            map_len(&mut writer, 1);
            bulk(&mut writer, b"k");
            double(&mut writer, 1.25);
        }
        assert_eq!(
            parse_reply(&mut output).unwrap(),
            Some(Reply::Array(Some(vec![
                Reply::bulk("k"),
                Reply::bulk("1.25"),
            ])))
        );
    }

    proptest! {
        #[test]
        fn encode_parse_roundtrip(
            cmds in prop::collection::vec(prop::collection::vec(prop::collection::vec(any::<u8>(), 0..40), 1..6), 1..20),
            chunk in 1usize..64,
        ) {
            let mut input = BytesMut::new();
            for c in &cmds {
                encode_command(&mut input, c);
            }
            let got = parse_all(&input, chunk).unwrap();
            let got: Vec<Vec<Vec<u8>>> = got.iter().map(|c| c.iter().map(|a| a.to_vec()).collect()).collect();
            prop_assert_eq!(got, cmds);
        }

        #[test]
        fn garbage_never_panics(input in prop::collection::vec(any::<u8>(), 0..256)) {
            let lim = Limits::default();
            let mut b = BytesMut::from(&input[..]);
            while let Ok(Some(_)) = parse_command(&mut b, &lim) {}
            let mut b = BytesMut::from(&input[..]);
            while let Ok(Some(_)) = parse_reply(&mut b) {}
        }
    }
}
