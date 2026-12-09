use s3jet_core::{Result, S3JetError};
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq)]
pub enum EventHeaderValue {
    Bool(bool),
    Byte(u8),
    Short(i16),
    Int(i32),
    Long(i64),
    Bytes(Vec<u8>),
    String(String),
    Timestamp(i64),
    Uuid([u8; 16]),
}

#[derive(Debug, Clone, PartialEq)]
pub struct EventFrame {
    pub headers: BTreeMap<String, EventHeaderValue>,
    pub payload: Vec<u8>,
}

impl EventFrame {
    pub fn header_string(&self, name: &str) -> Option<&str> {
        match self.headers.get(name) {
            Some(EventHeaderValue::String(s)) => Some(s),
            _ => None,
        }
    }

    pub fn event_type(&self) -> Option<&str> {
        self.header_string(":event-type")
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum SelectEvent {
    Records(Vec<u8>),
    Stats(String),
    Progress(String),
    Cont,
    End,
    Error { code: String, message: String },
    Other(String, Vec<u8>),
}

pub fn frame_to_select_event(frame: EventFrame) -> SelectEvent {
    if frame.header_string(":message-type") == Some("error") {
        return SelectEvent::Error {
            code: frame.header_string(":error-code").unwrap_or_default().into(),
            message: frame.header_string(":error-message").unwrap_or_default().into(),
        };
    }
    match frame.event_type() {
        Some("Records") => SelectEvent::Records(frame.payload),
        Some("Stats") => SelectEvent::Stats(String::from_utf8_lossy(&frame.payload).into_owned()),
        Some("Progress") => SelectEvent::Progress(String::from_utf8_lossy(&frame.payload).into_owned()),
        Some("Cont") => SelectEvent::Cont,
        Some("End") => SelectEvent::End,
        Some(other) => SelectEvent::Other(other.into(), frame.payload),
        None => SelectEvent::Other(String::new(), frame.payload),
    }
}

#[derive(Default)]
pub struct EventStreamDecoder {
    buf: Vec<u8>,
}

impl EventStreamDecoder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push(&mut self, bytes: &[u8]) -> Result<Vec<EventFrame>> {
        self.buf.extend_from_slice(bytes);
        let mut out = Vec::new();
        loop {
            if self.buf.len() < 12 {
                break;
            }
            let total = u32::from_be_bytes(self.buf[0..4].try_into().unwrap()) as usize;
            if !(16..=16 * 1024 * 1024).contains(&total) {
                return Err(S3JetError::Http(format!("invalid eventstream frame length {total}")));
            }
            if self.buf.len() < total {
                break;
            }
            let frame_bytes = self.buf[..total].to_vec();
            self.buf.drain(..total);
            out.push(decode_frame(&frame_bytes)?);
        }
        Ok(out)
    }

    pub fn finish(&mut self) -> Result<Vec<EventFrame>> {
        if self.buf.is_empty() {
            return Ok(Vec::new());
        }
        if self.buf.len() < 12 {
            return Err(S3JetError::Http("truncated eventstream prelude".into()));
        }
        let frames = self.push(&[])?;
        if !self.buf.is_empty() {
            return Err(S3JetError::Http("truncated eventstream frame".into()));
        }
        Ok(frames)
    }
}

pub fn decode_frame(frame: &[u8]) -> Result<EventFrame> {
    if frame.len() < 16 {
        return Err(S3JetError::Http("short eventstream frame".into()));
    }
    let total = u32::from_be_bytes(frame[0..4].try_into().unwrap()) as usize;
    let headers_len = u32::from_be_bytes(frame[4..8].try_into().unwrap()) as usize;
    if total != frame.len() || headers_len + 16 > frame.len() {
        return Err(S3JetError::Http("inconsistent eventstream lengths".into()));
    }
    let prelude_crc = u32::from_be_bytes(frame[8..12].try_into().unwrap());
    if crc32fast::hash(&frame[..8]) != prelude_crc {
        return Err(S3JetError::Http("eventstream prelude CRC mismatch".into()));
    }
    let message_crc = u32::from_be_bytes(frame[frame.len() - 4..].try_into().unwrap());
    if crc32fast::hash(&frame[..frame.len() - 4]) != message_crc {
        return Err(S3JetError::Http("eventstream message CRC mismatch".into()));
    }
    let mut pos = 12usize;
    let end_headers = 12 + headers_len;
    let mut headers = BTreeMap::new();
    while pos < end_headers {
        let name_len = *frame.get(pos).ok_or_else(|| S3JetError::Http("truncated event header".into()))? as usize;
        pos += 1;
        if pos + name_len + 1 > end_headers {
            return Err(S3JetError::Http("truncated event header name".into()));
        }
        let name = String::from_utf8_lossy(&frame[pos..pos + name_len]).into_owned();
        pos += name_len;
        let ty = frame[pos];
        pos += 1;
        let value = match ty {
            0 => EventHeaderValue::Bool(true),
            1 => EventHeaderValue::Bool(false),
            2 => {
                let v = frame[pos]; pos += 1; EventHeaderValue::Byte(v)
            }
            3 => {
                let v = i16::from_be_bytes(frame[pos..pos + 2].try_into().unwrap()); pos += 2; EventHeaderValue::Short(v)
            }
            4 => {
                let v = i32::from_be_bytes(frame[pos..pos + 4].try_into().unwrap()); pos += 4; EventHeaderValue::Int(v)
            }
            5 => {
                let v = i64::from_be_bytes(frame[pos..pos + 8].try_into().unwrap()); pos += 8; EventHeaderValue::Long(v)
            }
            6 => {
                let n = u16::from_be_bytes(frame[pos..pos + 2].try_into().unwrap()) as usize; pos += 2;
                let v = frame[pos..pos + n].to_vec(); pos += n; EventHeaderValue::Bytes(v)
            }
            7 => {
                let n = u16::from_be_bytes(frame[pos..pos + 2].try_into().unwrap()) as usize; pos += 2;
                let v = String::from_utf8_lossy(&frame[pos..pos + n]).into_owned(); pos += n; EventHeaderValue::String(v)
            }
            8 => {
                let v = i64::from_be_bytes(frame[pos..pos + 8].try_into().unwrap()); pos += 8; EventHeaderValue::Timestamp(v)
            }
            9 => {
                let v: [u8; 16] = frame[pos..pos + 16].try_into().unwrap(); pos += 16; EventHeaderValue::Uuid(v)
            }
            _ => return Err(S3JetError::Http(format!("unknown eventstream header type {ty}"))),
        };
        if pos > end_headers {
            return Err(S3JetError::Http("eventstream header overruns header block".into()));
        }
        headers.insert(name, value);
    }
    if pos != end_headers {
        return Err(S3JetError::Http("eventstream header length mismatch".into()));
    }
    let payload = frame[pos..frame.len() - 4].to_vec();
    Ok(EventFrame { headers, payload })
}

fn write_header(out: &mut Vec<u8>, name: &str, value: &EventHeaderValue) {
    out.push(name.len() as u8);
    out.extend_from_slice(name.as_bytes());
    match value {
        EventHeaderValue::Bool(true) => out.push(0),
        EventHeaderValue::Bool(false) => out.push(1),
        EventHeaderValue::Byte(v) => { out.push(2); out.push(*v); }
        EventHeaderValue::Short(v) => { out.push(3); out.extend_from_slice(&v.to_be_bytes()); }
        EventHeaderValue::Int(v) => { out.push(4); out.extend_from_slice(&v.to_be_bytes()); }
        EventHeaderValue::Long(v) => { out.push(5); out.extend_from_slice(&v.to_be_bytes()); }
        EventHeaderValue::Bytes(v) => { out.push(6); out.extend_from_slice(&(v.len() as u16).to_be_bytes()); out.extend_from_slice(v); }
        EventHeaderValue::String(v) => { out.push(7); out.extend_from_slice(&(v.len() as u16).to_be_bytes()); out.extend_from_slice(v.as_bytes()); }
        EventHeaderValue::Timestamp(v) => { out.push(8); out.extend_from_slice(&v.to_be_bytes()); }
        EventHeaderValue::Uuid(v) => { out.push(9); out.extend_from_slice(v); }
    }
}

pub fn encode_frame(headers: &BTreeMap<String, EventHeaderValue>, payload: &[u8]) -> Vec<u8> {
    let mut h = Vec::new();
    for (k, v) in headers {
        write_header(&mut h, k, v);
    }
    let total = 12 + h.len() + payload.len() + 4;
    let mut out = Vec::with_capacity(total);
    out.extend_from_slice(&(total as u32).to_be_bytes());
    out.extend_from_slice(&(h.len() as u32).to_be_bytes());
    let prelude_crc = crc32fast::hash(&out[..8]);
    out.extend_from_slice(&prelude_crc.to_be_bytes());
    out.extend_from_slice(&h);
    out.extend_from_slice(payload);
    let message_crc = crc32fast::hash(&out);
    out.extend_from_slice(&message_crc.to_be_bytes());
    out
}

pub fn encode_select_event(event_type: &str, payload: &[u8]) -> Vec<u8> {
    let mut h = BTreeMap::new();
    h.insert(":message-type".into(), EventHeaderValue::String("event".into()));
    h.insert(":event-type".into(), EventHeaderValue::String(event_type.into()));
    encode_frame(&h, payload)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Vec<u8> {
        encode_select_event("Records", b"{\"x\":1}\n")
    }

    #[test]
    fn roundtrip_and_split() {
        let bytes = sample();
        let mut d = EventStreamDecoder::new();
        assert!(d.push(&bytes[..5]).unwrap().is_empty());
        assert!(d.push(&bytes[5..13]).unwrap().is_empty());
        let frames = d.push(&bytes[13..]).unwrap();
        assert_eq!(frames.len(), 1);
        assert_eq!(frame_to_select_event(frames[0].clone()), SelectEvent::Records(b"{\"x\":1}\n".to_vec()));
    }

    #[test]
    fn corrupt_crc_rejected() {
        let mut bytes = sample();
        let last = bytes.len() - 1;
        bytes[last] ^= 1;
        assert!(decode_frame(&bytes).is_err());
    }

    #[test]
    fn uses_ieee_crc32() {
        assert_eq!(crc32fast::hash(b"123456789"), 0xcbf4_3926);
    }
}
