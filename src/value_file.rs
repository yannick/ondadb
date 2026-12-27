//! The epoch-1 value file's optional extras: a trained zstd dictionary and
//! compression groups (yoloDB 0.24, row V2; `docs/formats.md` § Value-file
//! dictionaries and § Value-file groups).
//!
//! Two kinds of file carry them, with the same header and frames:
//!
//! * a common-profile table's own `<id>.vlog`, under
//!   [`CAP_VLOG_DICTIONARIES`] and [`CAP_VLOG_GROUPS_PER_TABLE`] — read and
//!   written by this binary ([`crate::sst`]);
//! * a wavesdb family's shared `<id>.blob`, read-only (`waves08::blob`).
//!
//! Everything both need lives here, outside the `waves08` feature, so the
//! common profile reads and writes its own extras in every build: the header
//! rules, the dictionary frame and its RFC 8878 checks, codec-7 decoding and
//! the group frame header. What differs between the two — how a pointer names
//! a frame, which capability allows which flag — stays with each caller.
//!
//! The writer half is [`VlogDictionary`], the per-job dictionary trainer that
//! every table writer of one flush or compaction shares.
//!
//! [`CAP_VLOG_DICTIONARIES`]: crate::format::CAP_VLOG_DICTIONARIES
//! [`CAP_VLOG_GROUPS_PER_TABLE`]: crate::format::CAP_VLOG_GROUPS_PER_TABLE

use std::sync::Arc;

use parking_lot::Mutex;

use crate::encoding::{checksum, put_u32, put_u64, read_u32, read_u64};
use crate::error::{OndaError, Result};
use crate::format::vlog_header::{
    CRC_AT, DICT_FRAME_HDR, DICT_LEN_AT, DICT_OFF_AT, FLAG_DICTIONARY, GROUP_FRAME_HDR, HEADER_LEN,
    KNOWN_FLAGS, MAGIC, MAX_DICT_BYTES, MAX_GROUP_BYTES, VERSION, ZSTD_DICT_MAGIC,
};

fn corrupt(what: impl std::fmt::Display) -> OndaError {
    OndaError::Corruption(format!("vlog: {what}"))
}

/// A decoded value-file header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Header {
    pub flags: u32,
    /// Offset of the dictionary frame (its CRC word); 0 without a dictionary.
    pub dict_off: u64,
    /// Length of the dictionary bytes alone; 0 without a dictionary.
    pub dict_len: u32,
}

impl Header {
    pub(crate) fn has_dictionary(&self) -> bool {
        self.flags & FLAG_DICTIONARY != 0
    }
    pub(crate) fn has_groups(&self) -> bool {
        self.flags & crate::format::vlog_header::FLAG_GROUPED != 0
    }
}

/// Encode a 32-byte value-file header.
pub(crate) fn encode_header(flags: u32, dict_off: u64, dict_len: u32) -> [u8; HEADER_LEN] {
    let mut b = [0u8; HEADER_LEN];
    b[..8].copy_from_slice(&MAGIC);
    put_u32(&mut b[8..], VERSION);
    put_u32(&mut b[12..], flags);
    put_u64(&mut b[DICT_OFF_AT..], dict_off);
    put_u32(&mut b[DICT_LEN_AT..], dict_len);
    let crc = checksum(&b[..CRC_AT]);
    put_u32(&mut b[CRC_AT..], crc);
    b
}

/// Validate a value-file header: magic and CRC32-C are `Corruption`; the
/// version (checked before the CRC: a later version may checksum
/// differently) and a flag outside [`KNOWN_FLAGS`] are `UnsupportedFormat`;
/// bytes 16..28 set without a dictionary, and a dictionary that starts inside
/// the header, is empty or is larger than [`MAX_DICT_BYTES`], are
/// `Corruption`. Whether the flags are allowed in this file is the caller's
/// question (a per-table file asks its footer word).
pub(crate) fn decode_header(b: &[u8]) -> Result<Header> {
    if b.len() < HEADER_LEN {
        return Err(corrupt("header: file shorter than its header"));
    }
    if b[..8] != MAGIC {
        return Err(corrupt("header: magic is not YOLODBVL"));
    }
    let version = read_u32(&b[8..]);
    if version != VERSION {
        return Err(OndaError::UnsupportedFormat(format!(
            "vlog header version {version} is not implemented by this binary"
        )));
    }
    if read_u32(&b[CRC_AT..]) != checksum(&b[..CRC_AT]) {
        return Err(corrupt("header: checksum mismatch"));
    }
    let flags = read_u32(&b[12..]);
    if flags & !KNOWN_FLAGS != 0 {
        return Err(OndaError::UnsupportedFormat(format!(
            "vlog header flags {flags:#x} are not implemented by this binary"
        )));
    }
    if flags & FLAG_DICTIONARY == 0 {
        if b[DICT_OFF_AT..CRC_AT].iter().any(|&x| x != 0) {
            return Err(corrupt("header: reserved bytes are not zero"));
        }
        return Ok(Header {
            flags,
            dict_off: 0,
            dict_len: 0,
        });
    }
    let h = Header {
        flags,
        dict_off: read_u64(&b[DICT_OFF_AT..]),
        dict_len: read_u32(&b[DICT_LEN_AT..]),
    };
    if h.dict_off < HEADER_LEN as u64 || h.dict_len == 0 || h.dict_len > MAX_DICT_BYTES {
        return Err(corrupt(format!(
            "header: dictionary at {} of length {}",
            h.dict_off, h.dict_len
        )));
    }
    Ok(h)
}

/// The dictionary frame's bounds against a file of `file_size` bytes:
/// `dict_off + 8 + dict_len ≤ size`.
pub(crate) fn check_dict_frame_bounds(h: &Header, file_size: u64) -> Result<()> {
    let end = h
        .dict_off
        .checked_add(DICT_FRAME_HDR as u64 + u64::from(h.dict_len));
    if end.is_none_or(|end| end > file_size) {
        return Err(corrupt(format!(
            "the dictionary frame at {} (+{}) lies outside the {file_size}-byte file",
            h.dict_off, h.dict_len
        )));
    }
    Ok(())
}

/// A value file's dictionary, prepared once for decoding.
pub(crate) struct Dict {
    ddict: zstd::zstd_safe::DDict<'static>,
    id: u32,
}

impl std::fmt::Debug for Dict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Dict")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

impl Dict {
    /// The dictionary's RFC 8878 id (never 0).
    #[cfg(test)]
    pub(crate) fn id(&self) -> u32 {
        self.id
    }
}

/// Check that `dict` is an RFC 8878 § 5 zstd dictionary: the magic, a
/// non-zero id, and entropy tables the decoder accepts. Returns its id and
/// the prepared decoder dictionary.
fn prepare_dict(dict: &[u8]) -> Result<Dict> {
    if dict.len() < 8 || dict[..4] != ZSTD_DICT_MAGIC {
        return Err(corrupt(
            "the dictionary is not an RFC 8878 zstd dictionary (no magic)",
        ));
    }
    let id = read_u32(&dict[4..]);
    if id == 0 {
        return Err(corrupt("the dictionary has id 0"));
    }
    // `try_create`, never `create`: libzstd answers NULL for entropy tables it
    // cannot load, and `create` would turn that into a panic.
    let ddict = zstd::zstd_safe::DDict::try_create(dict)
        .ok_or_else(|| corrupt("the zstd decoder rejects the dictionary"))?;
    Ok(Dict { ddict, id })
}

/// Check a dictionary a writer is about to embed, by the reader's rules.
pub(crate) fn validate_dict(dict: &[u8]) -> Result<u32> {
    if dict.is_empty() || dict.len() > MAX_DICT_BYTES as usize {
        return Err(corrupt(format!("a dictionary of {} bytes", dict.len())));
    }
    prepare_dict(dict).map(|d| d.id)
}

/// Prepare a dictionary frame's bytes (`crc32c(dict) u32 | dict_len u32 |
/// dict`): the length must be the header's, the CRC must cover the
/// dictionary, and the dictionary must be one the zstd decoder accepts.
pub(crate) fn load_dict(frame: &[u8], want_len: u32) -> Result<Dict> {
    if frame.len() < DICT_FRAME_HDR {
        return Err(corrupt("the dictionary frame is truncated"));
    }
    let n = read_u32(&frame[4..]);
    if n != want_len || DICT_FRAME_HDR + n as usize > frame.len() {
        return Err(corrupt(format!(
            "dictionary frame length {n}, header says {want_len}"
        )));
    }
    let dict = &frame[DICT_FRAME_HDR..DICT_FRAME_HDR + n as usize];
    if checksum(dict) != read_u32(frame) {
        return Err(corrupt("dictionary checksum mismatch"));
    }
    prepare_dict(dict)
}

/// Encode a dictionary frame.
pub(crate) fn encode_dict_frame(dict: &[u8]) -> Vec<u8> {
    let mut b = Vec::with_capacity(DICT_FRAME_HDR + dict.len());
    let mut hdr = [0u8; DICT_FRAME_HDR];
    put_u32(&mut hdr[0..], checksum(dict));
    put_u32(&mut hdr[4..], dict.len() as u32);
    b.extend_from_slice(&hdr);
    b.extend_from_slice(dict);
    b
}

/// Decode a checksummed codec-7 payload into exactly `raw_len` bytes with
/// `dict`. A zstd frame header naming another dictionary id is `Corruption`
/// (it may omit the id); so is any decode failure or a length mismatch. The
/// output is bounded by `raw_len`: a frame that decodes longer fails.
pub(crate) fn decode_with_dict(dict: &Dict, stored: &[u8], raw_len: usize) -> Result<Vec<u8>> {
    if stored.is_empty() || stored.len() > raw_len {
        return Err(corrupt(format!(
            "codec-7 frame of {} bytes for a {raw_len}-byte value",
            stored.len()
        )));
    }
    if let Some(id) = zstd::zstd_safe::get_dict_id_from_frame(stored) {
        if id.get() != dict.id {
            return Err(corrupt(format!(
                "codec-7 frame names dictionary {id}, the file's is {}",
                dict.id
            )));
        }
    }
    let mut out = Vec::new();
    out.try_reserve_exact(raw_len).map_err(|_| {
        OndaError::Memory(format!(
            "cannot allocate {raw_len} bytes for a codec-7 value"
        ))
    })?;
    let mut dctx = zstd::zstd_safe::DCtx::create();
    dctx.decompress_using_ddict(&mut out, stored, &dict.ddict)
        .map_err(|code| {
            corrupt(format!(
                "codec-7 frame: {}",
                zstd::zstd_safe::get_error_name(code)
            ))
        })?;
    if out.len() != raw_len {
        return Err(corrupt(format!(
            "codec-7 frame decoded to {} bytes, not {raw_len}",
            out.len()
        )));
    }
    Ok(out)
}

/// A group frame's header, checked: `0 < stored_len ≤ raw_len ≤ 64 MiB`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct GroupHeader {
    pub crc: u32,
    pub codec: u8,
    pub stored_len: u32,
    pub raw_len: u32,
}

/// Parse and check a 13-byte group frame header.
pub(crate) fn decode_group_header(b: &[u8]) -> Result<GroupHeader> {
    if b.len() < GROUP_FRAME_HDR {
        return Err(corrupt("group frame header is truncated"));
    }
    let g = GroupHeader {
        crc: read_u32(b),
        codec: b[4],
        stored_len: read_u32(&b[5..]),
        raw_len: read_u32(&b[9..]),
    };
    if g.stored_len == 0
        || g.raw_len == 0
        || g.stored_len > g.raw_len
        || g.raw_len > MAX_GROUP_BYTES
    {
        return Err(corrupt(format!(
            "group frame with stored_len {} and raw_len {}",
            g.stored_len, g.raw_len
        )));
    }
    Ok(g)
}

/// Encode a group frame header.
pub(crate) fn encode_group_header(
    crc: u32,
    codec: u8,
    stored_len: u32,
    raw_len: u32,
) -> [u8; GROUP_FRAME_HDR] {
    let mut b = [0u8; GROUP_FRAME_HDR];
    put_u32(&mut b[0..], crc);
    b[4] = codec;
    put_u32(&mut b[5..], stored_len);
    put_u32(&mut b[9..], raw_len);
    b
}

/// A member's slice bounds inside a group, checked against the group header
/// **before** anything is read or decompressed.
pub(crate) fn check_member(in_group: u64, len: usize, raw_len: u32) -> Result<()> {
    if in_group
        .checked_add(len as u64)
        .is_none_or(|end| end > u64::from(raw_len))
    {
        return Err(corrupt(format!(
            "member at {in_group} (+{len}) lies outside a {raw_len}-byte group"
        )));
    }
    Ok(())
}

// ===========================================================================
// Writer half: the per-job dictionary trainer
// ===========================================================================

/// Sample budget a writer collects before training when tag 37 is 0 — wavesdb's
/// `DefaultBlobDictTrainBytes`. The budget is a real cost: values inside it are
/// written before the dictionary exists, with plain zstd.
pub const DEFAULT_DICT_TRAIN_BYTES: usize = 2 << 20;
/// The longest prefix of one value kept as a training sample. Training wants
/// many samples, not long ones, and this keeps one huge value from filling the
/// budget alone.
const MAX_SAMPLE_BYTES: usize = 128 << 10;

/// A trained dictionary ready to embed: its bytes and id.
#[derive(Debug)]
pub(crate) struct TrainedDict {
    pub(crate) bytes: Vec<u8>,
}

enum DictState {
    Collecting {
        samples: Vec<Vec<u8>>,
        bytes: usize,
    },
    Ready(Arc<TrainedDict>),
    /// Training failed (too few or too uniform samples): this job writes
    /// plain zstd. Not an error — a dictionary is an optimization.
    Off,
}

/// The dictionary state of one flush or compaction job, shared by every table
/// writer the job opens (`WriterOptions::vlog`).
///
/// Values whose codec is zstd are sampled until the budget is reached; then
/// the trainer builds a dictionary once (with libzstd's `ZDICT` — the training
/// algorithm is not format) and every later `.vlog` of the job embeds its own
/// copy, at a frame boundary: a value file never refers to a dictionary in
/// another file, which is what keeps every table, and every part, detachable.
pub struct VlogDictionary {
    target: usize,
    train_bytes: usize,
    state: Mutex<DictState>,
}

impl std::fmt::Debug for VlogDictionary {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VlogDictionary")
            .field("target", &self.target)
            .field("train_bytes", &self.train_bytes)
            .finish_non_exhaustive()
    }
}

impl VlogDictionary {
    /// A trainer for dictionaries of `target_bytes` (config tag 36), trained
    /// from `train_bytes` of samples (tag 37; 0 is
    /// [`DEFAULT_DICT_TRAIN_BYTES`]).
    pub fn new(target_bytes: usize, train_bytes: usize) -> Arc<VlogDictionary> {
        let train_bytes = if train_bytes == 0 {
            DEFAULT_DICT_TRAIN_BYTES
        } else {
            train_bytes
        };
        Arc::new(VlogDictionary {
            target: target_bytes.clamp(1, MAX_DICT_BYTES as usize),
            train_bytes,
            state: Mutex::new(DictState::Collecting {
                samples: Vec::new(),
                bytes: 0,
            }),
        })
    }

    /// A job state that starts with `dict` already trained, for tools and
    /// fixtures that need a reproducible dictionary. `dict` must pass the
    /// reader's checks (RFC 8878 magic, non-zero id, loadable tables).
    pub fn from_trained(dict: Vec<u8>) -> Result<Arc<VlogDictionary>> {
        validate_dict(&dict).map_err(|e| match e {
            OndaError::Corruption(m) => OndaError::InvalidArgs(m),
            other => other,
        })?;
        Ok(Arc::new(VlogDictionary {
            target: dict.len(),
            train_bytes: 0,
            state: Mutex::new(DictState::Ready(Arc::new(TrainedDict { bytes: dict }))),
        }))
    }

    /// The trained dictionary, once there is one.
    pub(crate) fn ready(&self) -> Option<Arc<TrainedDict>> {
        match &*self.state.lock() {
            DictState::Ready(d) => Some(d.clone()),
            _ => None,
        }
    }

    /// The trained dictionary's bytes, once there is one.
    pub fn trained_bytes(&self) -> Option<Vec<u8>> {
        self.ready().map(|d| d.bytes.clone())
    }

    /// Whether the trainer still wants samples.
    pub(crate) fn collecting(&self) -> bool {
        matches!(&*self.state.lock(), DictState::Collecting { .. })
    }

    /// Offer one zstd value as a training sample; trains once the budget is
    /// reached. Returns the dictionary if this call made one ready.
    pub(crate) fn sample(&self, value: &[u8]) -> Option<Arc<TrainedDict>> {
        let mut st = self.state.lock();
        let DictState::Collecting { samples, bytes } = &mut *st else {
            return None;
        };
        if value.is_empty() {
            return None;
        }
        let s = &value[..value.len().min(MAX_SAMPLE_BYTES)];
        *bytes += s.len();
        samples.push(s.to_vec());
        if *bytes < self.train_bytes {
            return None;
        }
        let samples = std::mem::take(samples);
        *st = match train(&samples, self.target) {
            Some(d) => DictState::Ready(Arc::new(d)),
            None => DictState::Off,
        };
        match &*st {
            DictState::Ready(d) => Some(d.clone()),
            _ => None,
        }
    }
}

fn train(samples: &[Vec<u8>], target: usize) -> Option<TrainedDict> {
    let bytes = zstd::dict::from_samples(samples, target).ok()?;
    // What the writer embeds must pass every check its reader makes.
    validate_dict(&bytes).ok()?;
    Some(TrainedDict { bytes })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::vlog_header::FLAG_GROUPED;

    fn samples() -> Vec<Vec<u8>> {
        (0..400)
            .map(|i| {
                format!(
                    "{{\"id\":{i},\"city\":\"city-{}\",\"tags\":[\"a\",\"b\"],\"ok\":true}}",
                    i % 17
                )
                .into_bytes()
            })
            .collect()
    }

    #[test]
    fn header_round_trip_and_rules() {
        let h = decode_header(&encode_header(0, 0, 0)).unwrap();
        assert_eq!(
            h,
            Header {
                flags: 0,
                dict_off: 0,
                dict_len: 0
            }
        );
        let h = decode_header(&encode_header(3, 32, 9)).unwrap();
        assert!(h.has_dictionary() && h.has_groups());
        assert_eq!((h.dict_off, h.dict_len), (32, 9));
        let mut bad_crc = encode_header(0, 0, 0);
        bad_crc[29] ^= 1;
        let mut version = encode_header(0, 0, 0);
        version[8] = 2;
        for (b, unsupported) in [
            (bad_crc.to_vec(), false),
            (version.to_vec(), true),
            (encode_header(4, 0, 0).to_vec(), true),
            (encode_header(FLAG_GROUPED, 32, 0).to_vec(), false), // reserved without 0x1
            (encode_header(1, 31, 9).to_vec(), false),
            (encode_header(1, 32, 0).to_vec(), false),
            (encode_header(1, 32, MAX_DICT_BYTES + 1).to_vec(), false),
            (encode_header(0, 0, 0)[..31].to_vec(), false),
        ] {
            match decode_header(&b) {
                Err(OndaError::UnsupportedFormat(_)) if unsupported => {}
                Err(OndaError::Corruption(_)) if !unsupported => {}
                other => panic!("{other:?}"),
            }
        }
        let h = Header {
            flags: 1,
            dict_off: 32,
            dict_len: 10,
        };
        assert!(check_dict_frame_bounds(&h, 50).is_ok());
        assert!(check_dict_frame_bounds(&h, 49).is_err());
        let h = Header {
            flags: 1,
            dict_off: u64::MAX,
            dict_len: 10,
        };
        assert!(check_dict_frame_bounds(&h, u64::MAX).is_err());
    }

    #[test]
    fn dictionaries_are_checked_and_decode() {
        let s = samples();
        let dict = zstd::dict::from_samples(&s, 2048).unwrap();
        let frame = encode_dict_frame(&dict);
        let d = load_dict(&frame, dict.len() as u32).unwrap();
        assert_ne!(d.id(), 0);
        let value = s[7].clone();
        let stored = zstd::bulk::Compressor::with_dictionary(3, &dict)
            .unwrap()
            .compress(&value)
            .unwrap();
        assert_eq!(decode_with_dict(&d, &stored, value.len()).unwrap(), value);
        // Length disagreements both ways.
        assert!(decode_with_dict(&d, &stored, value.len() - 1).is_err());
        assert!(decode_with_dict(&d, &stored, value.len() + 1).is_err());
        // Header length and CRC.
        assert!(load_dict(&frame, dict.len() as u32 - 1).is_err());
        let mut f = frame.clone();
        f[DICT_FRAME_HDR + 9] ^= 1;
        assert!(load_dict(&f, dict.len() as u32).is_err());
        // No magic: a raw-content dictionary is refused even with a good CRC.
        let mut raw = dict.clone();
        raw[0] = 0;
        assert!(load_dict(&encode_dict_frame(&raw), raw.len() as u32).is_err());
        // Id 0.
        let mut zero = dict.clone();
        zero[4..8].copy_from_slice(&[0; 4]);
        assert!(load_dict(&encode_dict_frame(&zero), zero.len() as u32).is_err());
        // Entropy tables the decoder rejects (magic and id intact).
        let mut broken = dict.clone();
        for b in &mut broken[8..64] {
            *b = 0xff;
        }
        let e = load_dict(&encode_dict_frame(&broken), broken.len() as u32).unwrap_err();
        assert!(matches!(e, OndaError::Corruption(_)), "{e:?}");
        // A frame naming another dictionary id.
        let other = zstd::dict::from_samples(
            &(0..400)
                .map(|i| format!("other-{i}-{}", i * 7).into_bytes())
                .collect::<Vec<_>>(),
            1024,
        )
        .unwrap();
        let value = s[..8].concat();
        let foreign = zstd::bulk::Compressor::with_dictionary(3, &other)
            .unwrap()
            .compress(&value)
            .unwrap();
        let e = decode_with_dict(&d, &foreign, value.len()).unwrap_err();
        assert!(
            matches!(e, OndaError::Corruption(ref m) if m.contains("names dictionary")),
            "{e:?}"
        );
    }

    #[test]
    fn group_headers_are_bounded() {
        let ok = encode_group_header(1, 0, 10, 10);
        assert_eq!(decode_group_header(&ok).unwrap().raw_len, 10);
        for (s, r) in [(0, 10), (10, 0), (11, 10), (1, MAX_GROUP_BYTES + 1)] {
            assert!(
                decode_group_header(&encode_group_header(1, 0, s, r)).is_err(),
                "{s} {r}"
            );
        }
        assert!(check_member(5, 5, 10).is_ok());
        assert!(check_member(5, 6, 10).is_err());
        assert!(check_member(u64::MAX, 1, 10).is_err());
    }

    #[test]
    fn the_trainer_trains_once_at_its_budget() {
        let t = VlogDictionary::new(2048, 8 << 10);
        let mut ready = None;
        for s in samples() {
            if let Some(d) = t.sample(&s) {
                assert!(ready.is_none(), "trained twice");
                ready = Some(d);
            }
        }
        let d = ready.expect("a dictionary once the budget is reached");
        assert!(!t.collecting());
        assert_ne!(validate_dict(&d.bytes).unwrap(), 0);
        assert!(t.sample(b"more").is_none());
        // A budget never reached leaves the trainer collecting.
        let t = VlogDictionary::new(2048, 1 << 30);
        for s in samples() {
            assert!(t.sample(&s).is_none());
        }
        assert!(t.collecting() && t.ready().is_none());
        // `from_trained` refuses what a reader would.
        assert!(VlogDictionary::from_trained(b"not a dictionary".to_vec()).is_err());
    }
}
