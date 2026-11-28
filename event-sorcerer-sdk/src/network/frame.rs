//! The body of the two RAFT peer RPCs that carry payloads, `append` and `snapshot`. See
//! `docs/adr/0008-raft-peer-rpc-is-a-binary-digest-plus-raw-parts.md` for why this is not JSON.
//!
//! ```text
//! digest length  8 bytes, u64 little-endian
//! digest         bincode 1 (fixed-width little-endian integers)
//! part           Content-Type: <type>\r\nContent-Length: <n>\r\n\r\n<n raw bytes>
//! part           ...
//! ```
//!
//! The **digest** is everything in the request except the payload bytes: for `append`, the vote,
//! `prev_log_id`, `leader_commit`, and each entry's log id, kind and payload length; for
//! `snapshot`, the vote, the snapshot meta, the offset, `done` and the chunk length. One part
//! follows for each payload the digest names, in order: one per `Normal` entry, or the single
//! snapshot chunk. A `Blank` entry has no payload, and a `Membership` entry is small and rare, so
//! it travels inside the digest instead.
//!
//! Every length is known before the bytes it describes, so decoding never scans a payload for a
//! delimiter. Each part's own headers repeat its type and length, so that a body dumped to a file
//! can be read past the digest; the decoder checks that they agree with the digest. A body is
//! accepted only if its parts account for every byte of it, exactly.
//!
//! On receive, each payload is a [`Bytes::slice`] of the request body, so a bundle reaches
//! openraft on the follower without being copied. Writing it to the raft log copies it once.

use std::fmt;

use bincode::Options;
use bytes::Bytes;
use openraft::raft::AppendEntriesRequest;
use openraft::raft::InstallSnapshotRequest;
use openraft::Entry;
use openraft::EntryPayload;
use openraft::LogId;
use openraft::Membership;
use openraft::SnapshotMeta;
use openraft::Vote;
use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde::Serialize;

use crate::types::AppRequest;
use crate::types::Node;
use crate::types::NodeId;
use crate::types::TypeConfig;

/// The type of a bundle part: a complete MIME message, which may carry 8-bit and binary bodies
/// (RFC 6532). The bytes are `AppRequest::message`, unchanged.
pub const BUNDLE_CONTENT_TYPE: &str = "message/global";

/// The type of a snapshot chunk part. Its contents are whatever `build_snapshot` produced.
pub const SNAPSHOT_CHUNK_CONTENT_TYPE: &str = "application/octet-stream";

/// The `Content-Type` of a whole framed request body.
pub const BODY_CONTENT_TYPE: &str = "application/octet-stream";

const LEN_PREFIX: usize = 8;

/// A part's header block is two short lines. Bounding the search for its end keeps a corrupt
/// body from making the decoder scan through a whole payload looking for one.
const MAX_PART_HEADER: usize = 256;

/// An `append` request with every payload replaced by its kind and length.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct AppendDigest {
    pub vote: Vote<NodeId>,
    pub prev_log_id: Option<LogId<NodeId>>,
    pub leader_commit: Option<LogId<NodeId>>,
    pub entries: Vec<EntryDigest>,
}

/// One log entry without its payload bytes. The raft log stores this as the entry's metadata
/// column, beside the raw payload, as well as sending it in an [`AppendDigest`].
///
/// Its serde shape, and [`PayloadDigest`]'s, is therefore both the stored log format (JSON in
/// `es_raft_log.meta_json`) and the wire format (bincode). Renaming, reordering or adding a field
/// or variant makes existing logs unreadable and splits old members from new ones. The layout
/// probe in `storage::log` checks only columns, so it does not catch such a change; treat one
/// as a format change (see `docs/adr/0008-raft-peer-rpc-is-a-binary-digest-plus-raw-parts.md`).
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct EntryDigest {
    pub log_id: LogId<NodeId>,
    pub payload: PayloadDigest,
}

/// Mirrors [`EntryPayload`], holding a `Normal` payload's length in place of its bytes. Its serde
/// shape is a stored format; see [`EntryDigest`].
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub enum PayloadDigest {
    Blank,
    Normal { len: u64 },
    Membership(Membership<NodeId, Node>),
}

impl EntryDigest {
    /// Separates an entry into its digest and, for a `Normal` entry, its payload.
    pub fn split(entry: Entry<TypeConfig>) -> (Self, Option<Bytes>) {
        let (payload, bytes) = match entry.payload {
            EntryPayload::Blank => (PayloadDigest::Blank, None),
            EntryPayload::Normal(req) => (
                PayloadDigest::Normal {
                    len: req.message.len() as u64,
                },
                Some(req.message),
            ),
            EntryPayload::Membership(m) => (PayloadDigest::Membership(m), None),
        };
        (
            Self {
                log_id: entry.log_id,
                payload,
            },
            bytes,
        )
    }

    /// Reverses [`Self::split`]. Fails when the payload's presence or length disagrees with the
    /// digest.
    pub fn join(self, bytes: Option<Bytes>) -> Result<Entry<TypeConfig>, FrameError> {
        let payload = match (self.payload, bytes) {
            (PayloadDigest::Blank, None) => EntryPayload::Blank,
            (PayloadDigest::Membership(m), None) => EntryPayload::Membership(m),
            (PayloadDigest::Normal { len }, Some(message)) => {
                if message.len() as u64 != len {
                    return Err(FrameError::LengthMismatch {
                        digest: len,
                        actual: message.len() as u64,
                    });
                }
                EntryPayload::Normal(AppRequest { message })
            }
            (PayloadDigest::Normal { .. }, None) => {
                return Err(FrameError::Malformed(
                    "a normal entry has no payload".into(),
                ))
            }
            (_, Some(_)) => {
                return Err(FrameError::Malformed(
                    "an entry without a normal payload has payload bytes".into(),
                ))
            }
        };
        Ok(Entry {
            log_id: self.log_id,
            payload,
        })
    }
}

/// A `snapshot` request with its chunk replaced by the chunk's length.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct SnapshotDigest {
    pub vote: Vote<NodeId>,
    pub meta: SnapshotMeta<NodeId, Node>,
    pub offset: u64,
    pub done: bool,
    pub len: u64,
}

/// Why a framed body could not be built or read, or a raft log row could not be joined back into
/// an entry ([`EntryDigest::join`]).
#[derive(Debug)]
pub enum FrameError {
    /// bincode could not encode or decode the digest.
    Digest(bincode::Error),
    /// The body ended before something it promised.
    Truncated { reading: &'static str },
    /// An entry's payload is not the length that its digest gives. Reached when a raft log row's
    /// payload disagrees with its metadata; a part whose `Content-Length` disagrees with the
    /// digest is [`Self::Malformed`].
    LengthMismatch { digest: u64, actual: u64 },
    /// A part's `Content-Type` is not the type that the digest calls for.
    TypeMismatch {
        expected: &'static str,
        found: String,
    },
    /// Bytes remain after the last part that the digest names.
    TrailingBytes(usize),
    /// Anything else that does not parse, such as a bad part header, or a payload whose presence
    /// disagrees with the entry's kind.
    Malformed(String),
}

impl fmt::Display for FrameError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Digest(e) => write!(f, "digest: {e}"),
            Self::Truncated { reading } => write!(f, "body ended while reading {reading}"),
            Self::LengthMismatch { digest, actual } => write!(
                f,
                "the digest gives a payload length of {digest}, but the payload is {actual} bytes"
            ),
            Self::TypeMismatch { expected, found } => {
                write!(f, "expected a part of type {expected}, found {found}")
            }
            Self::TrailingBytes(n) => write!(f, "{n} bytes follow the last part"),
            Self::Malformed(why) => write!(f, "{why}"),
        }
    }
}

impl std::error::Error for FrameError {}

impl From<bincode::Error> for FrameError {
    fn from(e: bincode::Error) -> Self {
        Self::Digest(e)
    }
}

/// Builds an `append` body.
///
/// The payloads are copied once into the body buffer. They are shared `Bytes` and could be sent
/// as separate chunks instead, but a memory copy costs well under a millisecond per MiB, and one
/// buffer keeps a `Content-Length` on the request.
pub fn encode_append(req: AppendEntriesRequest<TypeConfig>) -> Result<Vec<u8>, FrameError> {
    let mut entries = Vec::with_capacity(req.entries.len());
    let mut parts = Vec::new();
    for entry in req.entries {
        let (digest, bytes) = EntryDigest::split(entry);
        entries.push(digest);
        if let Some(bytes) = bytes {
            parts.push((BUNDLE_CONTENT_TYPE, bytes));
        }
    }
    let digest = AppendDigest {
        vote: req.vote,
        prev_log_id: req.prev_log_id,
        leader_commit: req.leader_commit,
        entries,
    };
    encode(&digest, &parts)
}

/// Reads an `append` body. Each `Normal` payload is a slice of `body`, not a copy.
pub fn decode_append(body: Bytes) -> Result<AppendEntriesRequest<TypeConfig>, FrameError> {
    let mut reader = Reader::new(body);
    let digest: AppendDigest = reader.digest()?;
    tracing::trace!(?digest, "append digest");
    let mut entries = Vec::with_capacity(digest.entries.len());
    for entry in digest.entries {
        let bytes = match entry.payload {
            PayloadDigest::Normal { len } => Some(reader.part(BUNDLE_CONTENT_TYPE, len)?),
            _ => None,
        };
        entries.push(entry.join(bytes)?);
    }
    reader.finish()?;
    Ok(AppendEntriesRequest {
        vote: digest.vote,
        prev_log_id: digest.prev_log_id,
        entries,
        leader_commit: digest.leader_commit,
    })
}

/// Builds a `snapshot` body: the digest, then the chunk as one part.
pub fn encode_snapshot(req: InstallSnapshotRequest<TypeConfig>) -> Result<Vec<u8>, FrameError> {
    let digest = SnapshotDigest {
        vote: req.vote,
        meta: req.meta,
        offset: req.offset,
        done: req.done,
        len: req.data.len() as u64,
    };
    encode(
        &digest,
        &[(SNAPSHOT_CHUNK_CONTENT_TYPE, Bytes::from(req.data))],
    )
}

/// Reads a `snapshot` body. openraft holds a chunk as a `Vec<u8>`, so this one is copied.
pub fn decode_snapshot(body: Bytes) -> Result<InstallSnapshotRequest<TypeConfig>, FrameError> {
    let mut reader = Reader::new(body);
    let digest: SnapshotDigest = reader.digest()?;
    tracing::trace!(?digest, "snapshot digest");
    let data = reader.part(SNAPSHOT_CHUNK_CONTENT_TYPE, digest.len)?;
    reader.finish()?;
    Ok(InstallSnapshotRequest {
        vote: digest.vote,
        meta: digest.meta,
        offset: digest.offset,
        data: data.to_vec(),
        done: digest.done,
    })
}

/// Decodes only the digest at the front of a framed body, for logging or for inspecting a body
/// that was saved to a file.
pub fn read_digest<D: DeserializeOwned>(body: &[u8]) -> Result<D, FrameError> {
    split_digest(body).map(|(digest, _)| digest)
}

/// Decodes the length prefix and the digest at the front of `body`, and returns the digest and
/// the number of bytes the two take up.
fn split_digest<D: DeserializeOwned>(body: &[u8]) -> Result<(D, usize), FrameError> {
    let prefix = body.get(..LEN_PREFIX).ok_or(FrameError::Truncated {
        reading: "the digest length",
    })?;
    let len = u64::from_le_bytes(prefix.try_into().expect("8 bytes"));
    let bytes = usize::try_from(len)
        .ok()
        .and_then(|len| body.get(LEN_PREFIX..LEN_PREFIX.checked_add(len)?))
        .ok_or(FrameError::Truncated {
            reading: "the digest",
        })?;
    // The same layout as `bincode::serialize`, which `encode` uses. Decoding from a slice, with
    // the digest's own length as the limit, means that a corrupt length inside the digest is an
    // error rather than an allocation of that size; the reader that `bincode::deserialize_from`
    // uses allocates first. Trailing bytes are rejected: a digest whose stated length is longer
    // than its contents is as malformed as a short one.
    let digest = bincode::options()
        .with_fixint_encoding()
        .with_little_endian()
        .with_limit(len)
        .reject_trailing_bytes()
        .deserialize(bytes)?;
    Ok((digest, LEN_PREFIX + bytes.len()))
}

fn encode<D: Serialize>(digest: &D, parts: &[(&str, Bytes)]) -> Result<Vec<u8>, FrameError> {
    let digest = bincode::serialize(digest)?;
    let payload_len: usize = parts.iter().map(|(_, bytes)| bytes.len()).sum();
    let mut out = Vec::with_capacity(LEN_PREFIX + digest.len() + parts.len() * 64 + payload_len);
    out.extend_from_slice(&(digest.len() as u64).to_le_bytes());
    out.extend_from_slice(&digest);
    for (content_type, bytes) in parts {
        out.extend_from_slice(
            format!(
                "Content-Type: {content_type}\r\nContent-Length: {}\r\n\r\n",
                bytes.len()
            )
            .as_bytes(),
        );
        out.extend_from_slice(bytes);
    }
    Ok(out)
}

struct Reader {
    body: Bytes,
    pos: usize,
}

impl Reader {
    fn new(body: Bytes) -> Self {
        Self { body, pos: 0 }
    }

    fn take(&mut self, n: usize, reading: &'static str) -> Result<Bytes, FrameError> {
        let end = self
            .pos
            .checked_add(n)
            .filter(|&end| end <= self.body.len())
            .ok_or(FrameError::Truncated { reading })?;
        let out = self.body.slice(self.pos..end);
        self.pos = end;
        Ok(out)
    }

    fn digest<D: DeserializeOwned>(&mut self) -> Result<D, FrameError> {
        let (digest, consumed) = split_digest(&self.body[self.pos..])?;
        self.pos += consumed;
        Ok(digest)
    }

    fn part(&mut self, expected_type: &'static str, len: u64) -> Result<Bytes, FrameError> {
        let window = &self.body[self.pos..self.body.len().min(self.pos + MAX_PART_HEADER)];
        let header_len = window
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .ok_or_else(|| {
                if window.len() < MAX_PART_HEADER {
                    FrameError::Truncated {
                        reading: "a part header",
                    }
                } else {
                    FrameError::Malformed(format!(
                        "a part header is longer than {MAX_PART_HEADER} bytes"
                    ))
                }
            })?;
        let header = std::str::from_utf8(&window[..header_len])
            .map_err(|_| FrameError::Malformed("a part header is not UTF-8".into()))?;

        let mut content_type = None;
        let mut content_length = None;
        for line in header.split("\r\n") {
            let (name, value) = line
                .split_once(':')
                .ok_or_else(|| FrameError::Malformed(format!("bad part header line {line:?}")))?;
            let value = value.trim();
            let twice = || FrameError::Malformed(format!("part header {name:?} appears twice"));
            if name.eq_ignore_ascii_case("content-type") {
                if content_type.replace(value).is_some() {
                    return Err(twice());
                }
            } else if name.eq_ignore_ascii_case("content-length") {
                let parsed = value.parse::<u64>().map_err(|_| {
                    FrameError::Malformed(format!("bad part Content-Length {value:?}"))
                })?;
                if content_length.replace(parsed).is_some() {
                    return Err(twice());
                }
            } else {
                return Err(FrameError::Malformed(format!(
                    "unexpected part header {name:?}"
                )));
            }
        }
        let content_type = content_type
            .ok_or_else(|| FrameError::Malformed("a part has no Content-Type".into()))?;
        if content_type != expected_type {
            return Err(FrameError::TypeMismatch {
                expected: expected_type,
                found: content_type.to_string(),
            });
        }
        let content_length = content_length
            .ok_or_else(|| FrameError::Malformed("a part has no Content-Length".into()))?;
        if content_length != len {
            return Err(FrameError::Malformed(format!(
                "a part's Content-Length is {content_length}, but the digest gives {len}"
            )));
        }

        self.pos += header_len + 4;
        let len = usize::try_from(len).map_err(|_| FrameError::Truncated {
            reading: "a part body",
        })?;
        self.take(len, "a part body")
    }

    fn finish(self) -> Result<(), FrameError> {
        match self.body.len() - self.pos {
            0 => Ok(()),
            n => Err(FrameError::TrailingBytes(n)),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use openraft::CommittedLeaderId;
    use openraft::StoredMembership;

    use super::*;

    fn log_id(index: u64) -> LogId<NodeId> {
        LogId::new(CommittedLeaderId::new(3, NodeId::nil()), index)
    }

    fn normal(index: u64, message: &[u8]) -> Entry<TypeConfig> {
        Entry {
            log_id: log_id(index),
            payload: EntryPayload::Normal(AppRequest {
                message: Bytes::copy_from_slice(message),
            }),
        }
    }

    fn request() -> AppendEntriesRequest<TypeConfig> {
        let member = NodeId::now_v7();
        let node = Node::new(url::Url::parse("http://127.0.0.1:9001/raft").unwrap()).unwrap();
        AppendEntriesRequest {
            vote: Vote::new_committed(3, member),
            prev_log_id: Some(log_id(4)),
            entries: vec![
                normal(5, b"first bundle"),
                Entry {
                    log_id: log_id(6),
                    payload: EntryPayload::Blank,
                },
                Entry {
                    log_id: log_id(7),
                    payload: EntryPayload::Membership(Membership::new(
                        vec![BTreeSet::from([member])],
                        [(member, node)]
                            .into_iter()
                            .collect::<std::collections::BTreeMap<_, _>>(),
                    )),
                },
                // A payload that itself contains what a boundary scanner would mistake for the
                // end of a part header.
                normal(8, b"Content-Length: 1\r\n\r\n\x00\xff"),
                normal(9, b""),
            ],
            leader_commit: Some(log_id(5)),
        }
    }

    fn summary(req: &AppendEntriesRequest<TypeConfig>) -> String {
        format!(
            "{:?} {:?} {:?} {:?}",
            req.vote,
            req.prev_log_id,
            req.leader_commit,
            req.entries
                .iter()
                .map(|e| format!("{:?}", e))
                .collect::<Vec<_>>()
        )
    }

    #[test]
    fn an_append_round_trips() {
        let req = request();
        let expected = summary(&req);

        let body = Bytes::from(encode_append(req).expect("encode"));
        let decoded = decode_append(body.clone()).expect("decode");

        assert_eq!(summary(&decoded), expected);
        // The payload is a view into the request body, not a copy of it.
        let EntryPayload::Normal(first) = &decoded.entries[0].payload else {
            panic!("entry 5 is normal");
        };
        let body_range = body.as_ptr() as usize..body.as_ptr() as usize + body.len();
        assert!(body_range.contains(&(first.message.as_ptr() as usize)));
    }

    #[test]
    fn an_append_with_no_entries_round_trips() {
        let req = AppendEntriesRequest::<TypeConfig> {
            vote: Vote::new(1, NodeId::nil()),
            prev_log_id: None,
            entries: vec![],
            leader_commit: None,
        };
        let expected = summary(&req);
        let body = Bytes::from(encode_append(req).expect("encode"));
        assert_eq!(summary(&decode_append(body).expect("decode")), expected);
    }

    #[test]
    fn a_snapshot_round_trips() {
        let req = InstallSnapshotRequest::<TypeConfig> {
            vote: Vote::new_committed(2, NodeId::nil()),
            meta: SnapshotMeta {
                last_log_id: Some(log_id(10)),
                last_membership: StoredMembership::default(),
                snapshot_id: "3-10".into(),
            },
            offset: 0,
            data: b"{\"events\":[]}".to_vec(),
            done: true,
        };
        let body = Bytes::from(encode_snapshot(req.clone()).expect("encode"));
        assert_eq!(decode_snapshot(body).expect("decode"), req);
    }

    #[test]
    fn the_digest_can_be_read_alone_for_debugging() {
        let body = encode_append(request()).expect("encode");
        let digest: AppendDigest = read_digest(&body).expect("digest");
        assert_eq!(digest.entries.len(), 5);
        assert_eq!(digest.entries[0].payload, PayloadDigest::Normal { len: 12 });
        assert!(format!("{digest:?}").contains("Normal { len: 12 }"));
    }

    #[test]
    fn every_truncation_of_a_body_is_rejected() {
        let body = encode_append(request()).expect("encode");
        for len in 0..body.len() {
            let err = decode_append(Bytes::copy_from_slice(&body[..len]))
                .expect_err("a truncated body must not decode");
            assert!(
                matches!(err, FrameError::Truncated { .. } | FrameError::Digest(_)),
                "cut at {len}: {err}"
            );
        }
    }

    #[test]
    fn a_body_with_bytes_after_the_last_part_is_rejected() {
        let mut body = encode_append(request()).expect("encode");
        body.extend_from_slice(b"x");
        let err = decode_append(Bytes::from(body)).expect_err("trailing bytes");
        assert!(matches!(err, FrameError::TrailingBytes(1)), "{err}");
    }

    #[test]
    fn a_digest_longer_than_its_stated_length_is_rejected() {
        let mut body = encode_append(request()).expect("encode");
        let len = u64::from_le_bytes(body[..8].try_into().unwrap());
        body[..8].copy_from_slice(&(len - 1).to_le_bytes());
        let err = decode_append(Bytes::from(body)).expect_err("short stated length");
        assert!(matches!(err, FrameError::Digest(_)), "{err}");
    }

    #[test]
    fn a_digest_shorter_than_its_stated_length_is_rejected() {
        // No entries, so no part header follows that could fail first.
        let req = AppendEntriesRequest::<TypeConfig> {
            vote: Vote::new(1, NodeId::nil()),
            prev_log_id: None,
            entries: vec![],
            leader_commit: None,
        };
        let mut body = encode_append(req).expect("encode");
        let len = u64::from_le_bytes(body[..8].try_into().unwrap());
        body[..8].copy_from_slice(&(len + 1).to_le_bytes());
        body.push(0);
        let err = decode_append(Bytes::from(body)).expect_err("long stated length");
        assert!(matches!(err, FrameError::Digest(_)), "{err}");
    }

    /// A length inside the digest is read from the body, so a corrupt one must fail the decode
    /// rather than make the follower allocate that many bytes.
    #[test]
    fn a_huge_length_inside_the_digest_is_an_error_not_an_allocation() {
        let req = InstallSnapshotRequest::<TypeConfig> {
            vote: Vote::new(1, NodeId::nil()),
            meta: SnapshotMeta {
                snapshot_id: "zz".into(),
                ..SnapshotMeta::default()
            },
            offset: 0,
            data: vec![],
            done: true,
        };
        let body = encode_snapshot(req).expect("encode");
        let mut huge = (u64::MAX / 2).to_le_bytes().to_vec();
        huge.extend_from_slice(b"zz");
        let mut stated = 2u64.to_le_bytes().to_vec();
        stated.extend_from_slice(b"zz");
        let tampered = replace_once(&body, &stated, &huge);
        let err = decode_snapshot(Bytes::from(tampered)).expect_err("huge string length");
        assert!(matches!(err, FrameError::Digest(_)), "{err}");
    }

    /// One `Normal` entry whose payload is far longer than a part header may be.
    fn one_large_entry() -> Vec<u8> {
        encode_append(AppendEntriesRequest::<TypeConfig> {
            vote: Vote::new(1, NodeId::nil()),
            prev_log_id: None,
            entries: vec![normal(1, &[b'a'; 1000])],
            leader_commit: None,
        })
        .expect("encode")
    }

    /// The payload holds a header terminator past `MAX_PART_HEADER`, so a search that is not
    /// bounded would find it and fail differently, on a bad header line.
    #[test]
    fn a_part_header_with_no_end_is_rejected_after_a_bounded_search() {
        let mut payload = vec![b'a'; 1000];
        payload[400..404].copy_from_slice(b"\r\n\r\n");
        let body = encode_append(AppendEntriesRequest::<TypeConfig> {
            vote: Vote::new(1, NodeId::nil()),
            prev_log_id: None,
            entries: vec![normal(1, &payload)],
            leader_commit: None,
        })
        .expect("encode");
        let tampered = replace_once(&body, b"1000\r\n\r\n", b"1000\r\nXX");
        let err = decode_append(Bytes::from(tampered)).expect_err("no header end");
        assert!(
            matches!(&err, FrameError::Malformed(why) if why.contains("longer than")),
            "{err}"
        );
    }

    #[test]
    fn an_unknown_part_header_is_rejected() {
        let tampered = replace_once(&one_large_entry(), b"Content-Type", b"Content-Tipe");
        let err = decode_append(Bytes::from(tampered)).expect_err("unknown header");
        assert!(
            matches!(&err, FrameError::Malformed(why) if why.contains("unexpected")),
            "{err}"
        );
    }

    #[test]
    fn a_repeated_part_header_is_rejected() {
        // Each header in turn becomes a second copy of the other, at the same byte count.
        for (from, to) in [
            (&b"Content-Length: 1000"[..], &b"Content-Type: abcdef"[..]),
            (
                &b"Content-Type: message/global"[..],
                &b"Content-Length:         1000"[..],
            ),
        ] {
            let tampered = replace_once(&one_large_entry(), from, to);
            let err = decode_append(Bytes::from(tampered)).expect_err("repeated header");
            assert!(
                matches!(&err, FrameError::Malformed(why) if why.contains("twice")),
                "{err}"
            );
        }
    }

    #[test]
    fn a_part_length_that_disagrees_with_the_digest_is_rejected() {
        let body = encode_append(request()).expect("encode");
        // Same byte count, so only the disagreement can cause the failure.
        let tampered = replace_once(&body, b"Content-Length: 12\r\n", b"Content-Length: 13\r\n");
        let err = decode_append(Bytes::from(tampered)).expect_err("mismatched length");
        assert!(
            matches!(
                &err,
                FrameError::Malformed(why)
                    if why == "a part's Content-Length is 13, but the digest gives 12"
            ),
            "{err}"
        );
    }

    /// ADR 0008 decides on fixed-width little-endian integers and an 8-byte little-endian length
    /// prefix. Round trips cannot tell that layout from a variable-width one, so this checks the
    /// bytes themselves.
    #[test]
    fn the_digest_uses_fixed_width_little_endian_integers() {
        let body = encode_append(AppendEntriesRequest::<TypeConfig> {
            vote: Vote::new(1, NodeId::nil()),
            prev_log_id: None,
            entries: vec![],
            leader_commit: Some(log_id(5)),
        })
        .expect("encode");
        // With no entries there are no parts, so the digest runs to the end of the body.
        assert_eq!(
            body[..8],
            ((body.len() - 8) as u64).to_le_bytes(),
            "the length prefix"
        );
        // The digest ends with `leader_commit`'s index, then the length of `entries`.
        let tail: Vec<u8> = [5u64.to_le_bytes(), 0u64.to_le_bytes()].concat();
        assert!(body.ends_with(&tail), "{body:?}");
    }

    #[test]
    fn a_part_of_the_wrong_type_is_rejected() {
        let req = InstallSnapshotRequest::<TypeConfig> {
            vote: Vote::new(1, NodeId::nil()),
            meta: SnapshotMeta::default(),
            offset: 0,
            data: b"chunk".to_vec(),
            done: true,
        };
        let body = encode_snapshot(req).expect("encode");
        let tampered = replace_once(
            &body,
            b"Content-Type: application/octet-stream",
            b"Content-Type: application/octet-strean",
        );
        let err = decode_snapshot(Bytes::from(tampered)).expect_err("wrong type");
        assert!(matches!(err, FrameError::TypeMismatch { .. }), "{err}");
    }

    /// Replaces the first occurrence of `from` with `to`, which must be the same length, so that
    /// every other offset in the body stays where it was.
    fn replace_once(body: &[u8], from: &[u8], to: &[u8]) -> Vec<u8> {
        assert_eq!(from.len(), to.len());
        let at = body
            .windows(from.len())
            .position(|w| w == from)
            .expect("the text to replace");
        let mut out = body.to_vec();
        out[at..at + to.len()].copy_from_slice(to);
        out
    }
}
