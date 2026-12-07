//! The MIME documents of `docs/adr/0011-checkpoints-stream-as-mime-documents.md`: a header block,
//! a blank line, and a body of exactly `Content-Length` bytes, the way HTTP/1.1 delimits a
//! message, so a reader never scans a body for a delimiter. `Content-Length` is the first header
//! of every document. A part may carry a `content-length` of its own, so a later one belongs to
//! the content, not the framing.
//!
//! Checkpoint streams (`event_sorcerer_sdk::storage::checkpoint`) and the `api` crate's WebSocket
//! (`docs/adr/0012-one-multiplexed-websocket-per-client.md`) both use this one writer and reader.

use bytes::Buf;
use bytes::Bytes;
use bytes::BytesMut;

use super::Headers;

/// The framing header, always the first header of a document.
pub const CONTENT_LENGTH: &str = "content-length";

/// While no blank line has arrived, a buffer longer than this is refused rather than kept waiting
/// for the end of its header block. An event's headers are a few lines, but `es-links` can make
/// them long.
pub const MAX_HEADER_BYTES: usize = 1024 * 1024;

/// Appends one document to `out`: `Content-Length`, then `headers`, then `meta`, then `body`.
/// `headers` and `meta` are written in order with nothing between them; they are separate only
/// so that a caller need not copy an event's stored headers to add its bookkeeping.
pub fn write_document(out: &mut Vec<u8>, headers: &Headers, meta: &Headers, body: &[u8]) {
    out.extend_from_slice(format!("Content-Length: {}\r\n", body.len()).as_bytes());
    super::write_headers(out, headers);
    super::write_headers(out, meta);
    out.extend_from_slice(b"\r\n");
    out.extend_from_slice(body);
}

/// One document. `headers` includes the framing `Content-Length`; see [`Document::content`].
pub struct Document {
    pub headers: Headers<'static>,
    pub body: Bytes,
}

impl Document {
    /// Exactly one whole document in `bytes`, with nothing after it.
    pub fn parse(bytes: &[u8]) -> Result<Self, String> {
        let mut reader = DocumentReader::default();
        reader.push(bytes);
        let document = reader
            .next_document()?
            .ok_or_else(|| "the message is not a whole document".to_string())?;
        if !reader.buf.is_empty() {
            return Err(format!(
                "{} bytes follow the document's Content-Length",
                reader.buf.len()
            ));
        }
        Ok(document)
    }

    /// Every header except the framing `Content-Length`, which comes first.
    pub fn content(&self) -> impl Iterator<Item = (&str, &str)> {
        let mut framing = true;
        self.headers.iter().filter(move |(name, _)| {
            if framing && *name == CONTENT_LENGTH {
                framing = false;
                return false;
            }
            true
        })
    }
}

/// Splits whole documents off a byte stream that arrives in arbitrary chunks.
#[derive(Default)]
pub struct DocumentReader {
    buf: BytesMut,
}

impl DocumentReader {
    pub fn push(&mut self, chunk: &[u8]) {
        self.buf.extend_from_slice(chunk);
    }

    /// The next whole document, or `None` until more bytes arrive.
    pub fn next_document(&mut self) -> Result<Option<Document>, String> {
        let Some((_, body_start)) = super::find_blank_line(&self.buf) else {
            if self.buf.len() > MAX_HEADER_BYTES {
                return Err(format!("a header block runs past {MAX_HEADER_BYTES} bytes"));
            }
            return Ok(None);
        };
        let (headers, _) =
            super::split_headers(&self.buf[..body_start], false).map_err(|e| e.to_string())?;
        let mut owned = Headers::new();
        for (name, value) in headers.iter() {
            owned.push(name.to_string(), value.to_string());
        }
        let length = owned
            .get(CONTENT_LENGTH)
            .ok_or_else(|| "a document has no Content-Length".to_string())?;
        let length: usize = length
            .parse()
            .map_err(|_| format!("Content-Length {length:?} does not parse"))?;
        if self.buf.len() - body_start < length {
            return Ok(None);
        }
        self.buf.advance(body_start);
        Ok(Some(Document {
            headers: owned,
            body: self.buf.split_to(length).freeze(),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_written_document_parses_back_with_its_headers_and_body() {
        let mut headers = Headers::new();
        headers.push("es-id", "a");
        headers.push("content-length", "99");
        let mut meta = Headers::new();
        meta.push("es-meta-op", "x");
        let mut out = Vec::new();
        write_document(&mut out, &headers, &meta, b"body\r\n\r\nmore");

        let document = Document::parse(&out).expect("parses");
        let content: Vec<_> = document.content().collect();
        assert_eq!(
            content,
            [
                ("es-id", "a"),
                ("content-length", "99"),
                ("es-meta-op", "x")
            ]
        );
        assert_eq!(&document.body[..], b"body\r\n\r\nmore");
    }

    #[test]
    fn parse_refuses_a_partial_document_and_trailing_bytes() {
        let mut out = Vec::new();
        write_document(&mut out, &Headers::new(), &Headers::new(), b"abc");
        assert!(Document::parse(&out[..out.len() - 1]).is_err());
        out.push(b'!');
        assert!(Document::parse(&out).is_err());
        assert!(Document::parse(b"es-id: a\r\n\r\n").is_err());
    }
}
