//! RESP2 (REdis Serialization Protocol) encoding and incremental decoding.
//!
//! The parser is *incremental*: callers feed it arbitrarily chunked bytes
//! from a TCP stream and ask for the next complete value. A partial value
//! simply yields `Ok(None)` so the caller can read more data. This is what
//! allows commands to be split across packets (or several pipelined
//! commands to arrive in a single packet) without any framing logic in the
//! connection handler.
//!
//! In addition to RESP arrays, the parser understands *inline commands*
//! (`PING\r\n`, `SET key value\r\n`), which is what you get when typing at
//! `redis-cli` interactively or with `netcat`.

/// Maximum accepted bulk string length (512 MB, like real Redis).
pub const MAX_BULK_LEN: usize = 512 * 1024 * 1024;
/// Maximum elements in a multibulk reply/command (like real Redis).
pub const MAX_MULTIBULK_LEN: usize = 1024 * 1024;
const MAX_DEPTH: usize = 128;

/// A single RESP2 value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RespValue {
    SimpleString(Vec<u8>),
    Error(Vec<u8>),
    Integer(i64),
    BulkString(Option<Vec<u8>>),
    Array(Option<Vec<RespValue>>),
}

impl RespValue {
    pub fn simple(s: impl Into<Vec<u8>>) -> Self {
        RespValue::SimpleString(s.into())
    }

    pub fn error(s: impl Into<Vec<u8>>) -> Self {
        RespValue::Error(s.into())
    }

    pub fn bulk(s: impl Into<Vec<u8>>) -> Self {
        RespValue::BulkString(Some(s.into()))
    }

    pub fn bulk_str(s: &str) -> Self {
        RespValue::BulkString(Some(s.as_bytes().to_vec()))
    }

    pub fn nil_bulk() -> Self {
        RespValue::BulkString(None)
    }

    pub fn nil_array() -> Self {
        RespValue::Array(None)
    }

    pub fn empty_array() -> Self {
        RespValue::Array(Some(Vec::new()))
    }

    pub fn array(items: Vec<RespValue>) -> Self {
        RespValue::Array(Some(items))
    }

    /// Encode this value into `out` using RESP2 wire format.
    pub fn encode(&self, out: &mut Vec<u8>) {
        match self {
            RespValue::SimpleString(s) => {
                out.push(b'+');
                out.extend_from_slice(s);
                out.extend_from_slice(b"\r\n");
            }
            RespValue::Error(s) => {
                out.push(b'-');
                out.extend_from_slice(s);
                out.extend_from_slice(b"\r\n");
            }
            RespValue::Integer(i) => {
                out.push(b':');
                out.extend_from_slice(i.to_string().as_bytes());
                out.extend_from_slice(b"\r\n");
            }
            RespValue::BulkString(None) => out.extend_from_slice(b"$-1\r\n"),
            RespValue::BulkString(Some(s)) => {
                out.push(b'$');
                out.extend_from_slice(s.len().to_string().as_bytes());
                out.extend_from_slice(b"\r\n");
                out.extend_from_slice(s);
                out.extend_from_slice(b"\r\n");
            }
            RespValue::Array(None) => out.extend_from_slice(b"*-1\r\n"),
            RespValue::Array(Some(items)) => {
                out.push(b'*');
                out.extend_from_slice(items.len().to_string().as_bytes());
                out.extend_from_slice(b"\r\n");
                for item in items {
                    item.encode(out);
                }
            }
        }
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(32);
        self.encode(&mut out);
        out
    }

    /// Lossy string view of a scalar value (used for command names).
    pub fn as_lossy(&self) -> Option<String> {
        match self {
            RespValue::SimpleString(s) | RespValue::Error(s) => {
                Some(String::from_utf8_lossy(s).into_owned())
            }
            RespValue::BulkString(Some(s)) => Some(String::from_utf8_lossy(s).into_owned()),
            RespValue::Integer(i) => Some(i.to_string()),
            _ => None,
        }
    }

    /// Raw bytes of a scalar value, if this value is scalar.
    pub fn as_bytes(&self) -> Option<Vec<u8>> {
        match self {
            RespValue::SimpleString(s) | RespValue::Error(s) => Some(s.clone()),
            RespValue::BulkString(Some(s)) => Some(s.clone()),
            RespValue::Integer(i) => Some(i.to_string().into_bytes()),
            _ => None,
        }
    }
}

enum ParseOutcome {
    Complete(RespValue, usize),
    Incomplete,
}

/// Incremental RESP parser over a growable byte buffer.
#[derive(Debug, Default)]
pub struct Parser {
    buf: Vec<u8>,
}

impl Parser {
    pub fn new() -> Self {
        Parser { buf: Vec::new() }
    }

    pub fn feed(&mut self, data: &[u8]) {
        self.buf.extend_from_slice(data);
    }

    pub fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }

    pub fn buffered_len(&self) -> usize {
        self.buf.len()
    }

    /// Try to parse the next complete RESP value.
    ///
    /// Returns `Ok(None)` when more bytes are needed, and
    /// `Err(message)` on a protocol violation.
    pub fn next_value(&mut self) -> Result<Option<RespValue>, String> {
        if self.buf.is_empty() {
            return Ok(None);
        }
        match parse_at(&self.buf, 0, 0)? {
            ParseOutcome::Complete(value, consumed) => {
                self.buf.drain(..consumed);
                Ok(Some(value))
            }
            ParseOutcome::Incomplete => Ok(None),
        }
    }

    /// Try to parse the next *command*: either a RESP array of bulk strings
    /// (what real clients send) or a single inline-command line (what you
    /// type by hand). Empty inline lines are skipped.
    ///
    /// Returns the argument list, command name first.
    pub fn next_command(&mut self) -> Result<Option<Vec<Vec<u8>>>, String> {
        loop {
            if self.buf.is_empty() {
                return Ok(None);
            }
            if self.buf[0] == b'*' {
                return match self.next_value()? {
                    Some(RespValue::Array(Some(items))) => {
                        let mut args = Vec::with_capacity(items.len());
                        for item in &items {
                            match item.as_bytes() {
                                Some(bytes) => args.push(bytes),
                                None => {
                                    return Err("Protocol error: expected bulk string in command"
                                        .to_string())
                                }
                            }
                        }
                        Ok(Some(args))
                    }
                    Some(_) => Ok(Some(Vec::new())),
                    None => Ok(None),
                };
            }
            // Inline command: needs a full line.
            let Some(nl) = self.buf.iter().position(|&b| b == b'\n') else {
                return Ok(None);
            };
            let mut line: Vec<u8> = self.buf.drain(..=nl).collect();
            if line.ends_with(b"\n") {
                line.pop();
            }
            if line.ends_with(b"\r") {
                line.pop();
            }
            let args = parse_inline(&line);
            if args.is_empty() {
                // Blank line: keep looking for a real command.
                continue;
            }
            return Ok(Some(args));
        }
    }
}

fn parse_at(buf: &[u8], pos: usize, depth: usize) -> Result<ParseOutcome, String> {
    if depth > MAX_DEPTH {
        return Err("Protocol error: too many nested multibulks".to_string());
    }
    if pos >= buf.len() {
        return Ok(ParseOutcome::Incomplete);
    }
    match buf[pos] {
        b'+' | b'-' => {
            let Some((line, end)) = read_line(buf, pos + 1)? else {
                return Ok(ParseOutcome::Incomplete);
            };
            let value = if buf[pos] == b'+' {
                RespValue::SimpleString(line.to_vec())
            } else {
                RespValue::Error(line.to_vec())
            };
            Ok(ParseOutcome::Complete(value, end - pos))
        }
        b':' => {
            let Some((line, end)) = read_line(buf, pos + 1)? else {
                return Ok(ParseOutcome::Incomplete);
            };
            let text = std::str::from_utf8(line)
                .map_err(|_| "Protocol error: invalid integer".to_string())?;
            let n: i64 = text
                .parse()
                .map_err(|_| "Protocol error: invalid integer".to_string())?;
            Ok(ParseOutcome::Complete(RespValue::Integer(n), end - pos))
        }
        b'$' => {
            let Some((line, end)) = read_line(buf, pos + 1)? else {
                return Ok(ParseOutcome::Incomplete);
            };
            let len = parse_len(line, MAX_BULK_LEN)?;
            let Some(len) = len else {
                return Ok(ParseOutcome::Complete(
                    RespValue::BulkString(None),
                    end - pos,
                ));
            };
            let data_start = end;
            let data_end = data_start
                .checked_add(len)
                .ok_or("Protocol error: bulk too large")?;
            if buf.len() < data_end + 2 {
                return Ok(ParseOutcome::Incomplete);
            }
            if &buf[data_end..data_end + 2] != b"\r\n" {
                return Err("Protocol error: expected CRLF after bulk string".to_string());
            }
            let value = RespValue::BulkString(Some(buf[data_start..data_end].to_vec()));
            Ok(ParseOutcome::Complete(value, data_end + 2 - pos))
        }
        b'*' => {
            let Some((line, mut cursor)) = read_line(buf, pos + 1)? else {
                return Ok(ParseOutcome::Incomplete);
            };
            let Some(count) = parse_len(line, MAX_MULTIBULK_LEN)? else {
                return Ok(ParseOutcome::Complete(RespValue::Array(None), cursor - pos));
            };
            let mut items = Vec::with_capacity(count.min(1024));
            for _ in 0..count {
                match parse_at(buf, cursor, depth + 1)? {
                    ParseOutcome::Complete(item, consumed) => {
                        items.push(item);
                        cursor += consumed;
                    }
                    ParseOutcome::Incomplete => return Ok(ParseOutcome::Incomplete),
                }
            }
            Ok(ParseOutcome::Complete(
                RespValue::Array(Some(items)),
                cursor - pos,
            ))
        }
        other => Err(format!(
            "Protocol error: unknown type byte '{}' (0x{:02x})",
            other as char, other
        )),
    }
}

/// Read until CRLF (or bare LF) starting at `pos`.
/// Returns `(line_without_terminator, position_after_terminator)`.
fn read_line(buf: &[u8], pos: usize) -> Result<Option<(&[u8], usize)>, String> {
    if pos > buf.len() {
        return Ok(None);
    }
    let Some(nl) = buf[pos..].iter().position(|&b| b == b'\n') else {
        return Ok(None);
    };
    let line_end = pos + nl;
    let mut content_end = line_end;
    if content_end > pos && buf[content_end - 1] == b'\r' {
        content_end -= 1;
    }
    Ok(Some((&buf[pos..content_end], line_end + 1)))
}

fn parse_len(line: &[u8], max: usize) -> Result<Option<usize>, String> {
    let text =
        std::str::from_utf8(line).map_err(|_| "Protocol error: invalid length".to_string())?;
    if text == "-1" {
        return Ok(None);
    }
    let n: i64 = text
        .parse()
        .map_err(|_| "Protocol error: invalid length".to_string())?;
    if n < 0 {
        return Err("Protocol error: negative length".to_string());
    }
    if n as usize > max {
        return Err("Protocol error: length exceeds limit".to_string());
    }
    Ok(Some(n as usize))
}

/// Split an inline command line into arguments, honouring single/double
/// quotes and backslash escapes the way real Redis does.
pub fn parse_inline(line: &[u8]) -> Vec<Vec<u8>> {
    let mut args: Vec<Vec<u8>> = Vec::new();
    let mut cur: Vec<u8> = Vec::new();
    let mut in_token = false;
    let mut i = 0;
    while i < line.len() {
        let b = line[i];
        match b {
            b' ' | b'\t' => {
                if in_token {
                    args.push(std::mem::take(&mut cur));
                    in_token = false;
                }
                i += 1;
            }
            b'"' => {
                in_token = true;
                i += 1;
                while i < line.len() && line[i] != b'"' {
                    if line[i] == b'\\' && i + 1 < line.len() {
                        let n = line[i + 1];
                        match n {
                            b'n' => {
                                cur.push(b'\n');
                                i += 2;
                            }
                            b'r' => {
                                cur.push(b'\r');
                                i += 2;
                            }
                            b't' => {
                                cur.push(b'\t');
                                i += 2;
                            }
                            b'x' if i + 3 < line.len() => {
                                let hex = &line[i + 2..i + 4];
                                if let Ok(s) = std::str::from_utf8(hex) {
                                    if let Ok(v) = u8::from_str_radix(s, 16) {
                                        cur.push(v);
                                        i += 4;
                                        continue;
                                    }
                                }
                                cur.push(b'x');
                                i += 2;
                            }
                            other => {
                                cur.push(other);
                                i += 2;
                            }
                        }
                    } else {
                        cur.push(line[i]);
                        i += 1;
                    }
                }
                if i < line.len() {
                    i += 1; // closing quote
                }
            }
            b'\'' => {
                in_token = true;
                i += 1;
                while i < line.len() && line[i] != b'\'' {
                    if line[i] == b'\\' && i + 1 < line.len() && line[i + 1] == b'\'' {
                        cur.push(b'\'');
                        i += 2;
                    } else {
                        cur.push(line[i]);
                        i += 1;
                    }
                }
                if i < line.len() {
                    i += 1;
                }
            }
            _ => {
                in_token = true;
                cur.push(b);
                i += 1;
            }
        }
    }
    if in_token {
        args.push(cur);
    }
    args
}

#[cfg(test)]
mod tests {
    use super::*;

    fn roundtrip(value: &RespValue) {
        let bytes = value.to_bytes();
        let mut parser = Parser::new();
        parser.feed(&bytes);
        assert_eq!(parser.next_value().unwrap(), Some(value.clone()));
        assert!(parser.is_empty());
    }

    #[test]
    fn encodes_and_decodes_every_type() {
        roundtrip(&RespValue::simple("OK"));
        roundtrip(&RespValue::error("ERR oops"));
        roundtrip(&RespValue::Integer(-42));
        roundtrip(&RespValue::bulk(vec![0u8, 159, 146, 150]));
        roundtrip(&RespValue::bulk("hello\r\nworld"));
        roundtrip(&RespValue::nil_bulk());
        roundtrip(&RespValue::nil_array());
        roundtrip(&RespValue::array(vec![
            RespValue::bulk("SET"),
            RespValue::bulk("key"),
            RespValue::array(vec![RespValue::Integer(3), RespValue::nil_bulk()]),
        ]));
    }

    #[test]
    fn parses_across_chunk_boundaries() {
        let wire = b"*3\r\n$3\r\nSET\r\n$5\r\nmykey\r\n$5\r\nhello\r\n";
        let mut parser = Parser::new();
        let mut result = None;
        for chunk in wire.chunks(3) {
            parser.feed(chunk);
            result = parser.next_value().unwrap();
        }
        let expected = RespValue::array(vec![
            RespValue::bulk("SET"),
            RespValue::bulk("mykey"),
            RespValue::bulk("hello"),
        ]);
        assert_eq!(result, Some(expected));
    }

    #[test]
    fn incomplete_input_waits_for_more() {
        let mut parser = Parser::new();
        parser.feed(b"$5\r\nhel");
        assert_eq!(parser.next_value().unwrap(), None);
        parser.feed(b"lo\r\n");
        assert_eq!(parser.next_value().unwrap(), Some(RespValue::bulk("hello")));
    }

    #[test]
    fn pipelined_commands_parse_one_by_one() {
        let mut parser = Parser::new();
        parser.feed(b"*1\r\n$4\r\nPING\r\n*2\r\n$4\r\nECHO\r\n$2\r\nhi");
        let first = parser.next_command().unwrap().unwrap();
        assert_eq!(first, vec![b"PING".to_vec()]);
        // The second command is still missing its trailing CRLF.
        assert!(parser.next_command().unwrap().is_none());
        // The truncated ECHO reply completes later.
        parser.feed(b"\r\n");
        let third = parser.next_command().unwrap().unwrap();
        assert_eq!(third, vec![b"ECHO".to_vec(), b"hi".to_vec()]);
    }

    #[test]
    fn inline_commands_are_split_and_unquoted() {
        assert_eq!(
            parse_inline(b"SET greeting \"hello world\""),
            vec![
                b"SET".to_vec(),
                b"greeting".to_vec(),
                b"hello world".to_vec()
            ]
        );
        assert_eq!(
            parse_inline(b"ping  'a\\'b' \"x\\ty\""),
            vec![b"ping".to_vec(), b"a'b".to_vec(), b"x\ty".to_vec()]
        );
        assert_eq!(parse_inline(b"   "), Vec::<Vec<u8>>::new());
        assert_eq!(
            parse_inline(b"ECHO \"\\x41\\x42\""),
            vec![b"ECHO".to_vec(), b"AB".to_vec()]
        );
    }

    #[test]
    fn inline_command_via_parser() {
        let mut parser = Parser::new();
        parser.feed(b"PING\r\n");
        assert_eq!(parser.next_command().unwrap(), Some(vec![b"PING".to_vec()]));
        parser.feed(b"\r\nSET inline value\r\n");
        assert_eq!(
            parser.next_command().unwrap(),
            Some(vec![b"SET".to_vec(), b"inline".to_vec(), b"value".to_vec()])
        );
    }

    #[test]
    fn protocol_errors_are_reported() {
        let mut parser = Parser::new();
        parser.feed(b"!bogus\r\n");
        assert!(parser.next_value().is_err());
    }
}
