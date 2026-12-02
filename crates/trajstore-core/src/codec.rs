use crate::{Error, Result, error::corrupt};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, io::Write};

pub(crate) fn sha(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

/// Numbers remain validated JSON tokens, never floating-point values.
#[derive(Debug, PartialEq)]
pub(crate) enum Value {
    Null,
    Bool(bool),
    Number(String),
    String(String),
    Array(Vec<Value>),
    Object(BTreeMap<String, Value>),
}

impl Value {
    pub fn parse(bytes: &[u8]) -> Result<Self> {
        let mut parser = Parser { bytes, pos: 0 };
        let value = parser.value()?;
        parser.whitespace();
        if parser.pos != bytes.len() {
            return Err(parser.invalid("trailing JSON bytes"));
        }
        Ok(value)
    }

    pub fn canonical(&self) -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        self.write(&mut bytes)?;
        Ok(bytes)
    }

    fn write(&self, out: &mut impl Write) -> Result<()> {
        match self {
            Self::Null => out.write_all(b"null")?,
            Self::Bool(b) => out.write_all(if *b { b"true" } else { b"false" })?,
            Self::Number(s) => out.write_all(s.as_bytes())?,
            Self::String(s) => write_string(s, out)?,
            Self::Array(items) => {
                out.write_all(b"[")?;
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        out.write_all(b",")?;
                    }
                    item.write(out)?;
                }
                out.write_all(b"]")?;
            }
            Self::Object(fields) => {
                out.write_all(b"{")?;
                for (i, (key, item)) in fields.iter().enumerate() {
                    if i > 0 {
                        out.write_all(b",")?;
                    }
                    write_string(key, out)?;
                    out.write_all(b":")?;
                    item.write(out)?;
                }
                out.write_all(b"}")?;
            }
        }
        Ok(())
    }
}

pub(crate) fn write_string(value: &str, out: &mut impl Write) -> Result<()> {
    serde_json::to_writer(out, value).map_err(|e| Error::Io(std::io::Error::other(e)))
}

struct Parser<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl Parser<'_> {
    fn invalid(&self, message: &str) -> Error {
        Error::InvalidInput(format!("{message} at byte {}", self.pos))
    }
    fn whitespace(&mut self) {
        while matches!(self.bytes.get(self.pos), Some(b' ' | b'\t' | b'\r' | b'\n')) {
            self.pos += 1;
        }
    }
    fn eat(&mut self, byte: u8) -> bool {
        if self.bytes.get(self.pos) == Some(&byte) {
            self.pos += 1;
            true
        } else {
            false
        }
    }
    fn require(&mut self, byte: u8) -> Result<()> {
        if self.eat(byte) {
            Ok(())
        } else {
            Err(self.invalid("unexpected JSON token"))
        }
    }
    fn literal(&mut self, token: &[u8]) -> Result<()> {
        if self.bytes.get(self.pos..self.pos + token.len()) == Some(token) {
            self.pos += token.len();
            Ok(())
        } else {
            Err(self.invalid("invalid JSON literal"))
        }
    }
    fn string(&mut self) -> Result<String> {
        let start = self.pos;
        self.require(b'"')?;
        loop {
            match self.bytes.get(self.pos) {
                Some(b'"') => {
                    self.pos += 1;
                    return serde_json::from_slice(&self.bytes[start..self.pos])
                        .map_err(|_| self.invalid("invalid JSON string"));
                }
                Some(b'\\') => {
                    self.pos += 1;
                    if self.pos == self.bytes.len() {
                        return Err(self.invalid("unterminated escape"));
                    }
                    self.pos += 1;
                }
                Some(_) => self.pos += 1,
                None => return Err(self.invalid("unterminated string")),
            }
        }
    }
    fn number(&mut self) -> Result<Value> {
        let start = self.pos;
        self.eat(b'-');
        if !self.eat(b'0') {
            match self.bytes.get(self.pos) {
                Some(b'1'..=b'9') => self.pos += 1,
                _ => return Err(self.invalid("invalid JSON number")),
            }
            while matches!(self.bytes.get(self.pos), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
        }
        if self.eat(b'.') {
            let digits = self.pos;
            while matches!(self.bytes.get(self.pos), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
            if self.pos == digits {
                return Err(self.invalid("fraction has no digits"));
            }
        }
        if self.eat(b'e') || self.eat(b'E') {
            if !self.eat(b'+') {
                self.eat(b'-');
            }
            let digits = self.pos;
            while matches!(self.bytes.get(self.pos), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
            if self.pos == digits {
                return Err(self.invalid("exponent has no digits"));
            }
        }
        let token = std::str::from_utf8(&self.bytes[start..self.pos])
            .map_err(|_| self.invalid("invalid number bytes"))?;
        Ok(Value::Number(token.into()))
    }
    fn value(&mut self) -> Result<Value> {
        self.whitespace();
        Ok(match self.bytes.get(self.pos) {
            Some(b'n') => {
                self.literal(b"null")?;
                Value::Null
            }
            Some(b't') => {
                self.literal(b"true")?;
                Value::Bool(true)
            }
            Some(b'f') => {
                self.literal(b"false")?;
                Value::Bool(false)
            }
            Some(b'"') => Value::String(self.string()?),
            Some(b'-' | b'0'..=b'9') => self.number()?,
            Some(b'[') => {
                self.pos += 1;
                self.whitespace();
                let mut items = Vec::new();
                if !self.eat(b']') {
                    loop {
                        items.push(self.value()?);
                        self.whitespace();
                        if self.eat(b']') {
                            break;
                        }
                        self.require(b',')?;
                    }
                }
                Value::Array(items)
            }
            Some(b'{') => {
                self.pos += 1;
                self.whitespace();
                let mut fields = BTreeMap::new();
                if !self.eat(b'}') {
                    loop {
                        self.whitespace();
                        let key = self.string()?;
                        self.whitespace();
                        self.require(b':')?;
                        let value = self.value()?;
                        if fields.insert(key, value).is_some() {
                            return Err(self.invalid("duplicate object field"));
                        }
                        self.whitespace();
                        if self.eat(b'}') {
                            break;
                        }
                        self.require(b',')?;
                    }
                }
                Value::Object(fields)
            }
            _ => return Err(self.invalid("expected JSON value")),
        })
    }
}

pub(crate) fn put_uleb(mut n: u64, out: &mut Vec<u8>) {
    loop {
        let byte = (n & 127) as u8;
        n >>= 7;
        out.push(if n > 0 { byte | 128 } else { byte });
        if n == 0 {
            break;
        }
    }
}
pub(crate) fn put_bytes(bytes: &[u8], out: &mut Vec<u8>) {
    put_uleb(bytes.len() as u64, out);
    out.extend_from_slice(bytes);
}

pub(crate) struct Cursor<'a> {
    pub bytes: &'a [u8],
    pub pos: usize,
}
impl<'a> Cursor<'a> {
    pub fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }
    pub fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let end = self
            .pos
            .checked_add(n)
            .ok_or_else(|| corrupt("length overflow"))?;
        let bytes = self
            .bytes
            .get(self.pos..end)
            .ok_or_else(|| corrupt("truncated record"))?;
        self.pos = end;
        Ok(bytes)
    }
    pub fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    pub fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(
            self.take(8)?.try_into().expect("checked size"),
        ))
    }
    pub fn uleb(&mut self) -> Result<u64> {
        let mut n = 0u64;
        for i in 0..10 {
            let byte = self.u8()?;
            if i == 9 && byte > 1 {
                return Err(corrupt("ULEB128 overflow"));
            }
            n |= u64::from(byte & 127) << (7 * i);
            if byte & 128 == 0 {
                if i > 0 && byte == 0 {
                    return Err(corrupt("non-minimal ULEB128"));
                }
                return Ok(n);
            }
        }
        Err(corrupt("unterminated ULEB128"))
    }
    pub fn string(&mut self) -> Result<String> {
        let n = usize::try_from(self.uleb()?).map_err(|_| corrupt("string length overflow"))?;
        String::from_utf8(self.take(n)?.to_vec()).map_err(|_| corrupt("invalid UTF-8"))
    }
    pub fn finish(&self) -> Result<()> {
        if self.pos == self.bytes.len() {
            Ok(())
        } else {
            Err(corrupt("trailing record bytes"))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exact_json_numbers_and_unicode() {
        let input = " {\"z\":-0.000,\"a\":[123456789012345678901234567890,1.2300,1E+999,true,null,\"中😀\\n\"]}";
        let expected = "{\"a\":[123456789012345678901234567890,1.2300,1E+999,true,null,\"中😀\\n\"],\"z\":-0.000}";
        assert_eq!(
            Value::parse(input.as_bytes()).unwrap().canonical().unwrap(),
            expected.as_bytes()
        );
    }
    #[test]
    fn reject_ambiguous_or_malformed_json() {
        for input in [
            r#"{"a":1,"a":2}"#,
            r#"{"a":1,"\u0061":2}"#,
            "01",
            "1.",
            "1e",
            "+1",
            "[1,]",
            "{\"a\":}",
            "true false",
            r#""\ud800""#,
            "NaN",
            "Infinity",
        ] {
            assert!(Value::parse(input.as_bytes()).is_err(), "{input}");
        }
    }
    #[test]
    fn accept_deeper_json_and_enforce_varint_representation() {
        let input = format!("{}0{}", "[".repeat(256), "]".repeat(256));
        assert_eq!(
            Value::parse(input.as_bytes()).unwrap().canonical().unwrap(),
            input.as_bytes()
        );
        assert!(Cursor::new(&[0x80, 0]).uleb().is_err());
        assert!(Cursor::new(&[0xff; 10]).uleb().is_err());
        for n in [0, 127, 128, u64::MAX] {
            let mut bytes = Vec::new();
            put_uleb(n, &mut bytes);
            let mut c = Cursor::new(&bytes);
            assert_eq!(c.uleb().unwrap(), n);
            c.finish().unwrap();
        }
    }
}
