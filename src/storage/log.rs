use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, Cursor, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use crate::error::{DbError, Result};
use crate::model::record::{Record, RecordType};

const FRAME_HEADER_LEN: u64 = 8;
const BATCH_META_LEN: usize = 16;
const REPLAY_BUF_CAPACITY: usize = 256 * 1024;
const COMPACT_WRITE_BUF: usize = 1024 * 1024;

fn crc32(data: &[u8]) -> u32 {
    crc32fast::hash(data)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SyncPolicy {
    #[default]
    Always,
    Interval(Duration),
    Never,
}

fn frame_size(frame_len: usize) -> Result<u32> {
    u32::try_from(frame_len)
        .map_err(|_| DbError::Serialization("record is too large for a log frame".to_string()))
}

fn enconde_frame(payload: &[u8], out: &mut Vec<u8>) -> Result<usize> {
    let len = u32::try_from(payload.len())
        .map_err(|_| DbError::Serialization("record is too large for a log frame".to_string()))?;
    out.extend_from_slice(&crc32(payload).to_le_bytes());
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(payload);
    Ok(FRAME_HEADER_LEN as usize + payload.len())
}

fn verify_frame(frame: &[u8]) -> Result<&[u8]> {
    if frame.len() < FRAME_HEADER_LEN as usize {
        return Err(DbError::Corruption(format!(
            "Frame of {} bytes is shorter than its header",
            frame.len()
        )));
    }
    let (header, payload) = frame.split_at(FRAME_HEADER_LEN as usize);
    let expected_checksum = u32::from_le_bytes([header[0], header[1], header[2], header[3]]);
    let len = u32::from_le_bytes([header[4], header[5], header[6], header[7]]) as usize;
    if len != payload.len() {
        return Err(DbError::Corruption(format!(
            "Frame length mismatch: header says {}, index says {}",
            len,
            payload.len()
        )));
    }
    let actual_checksum = crc32(payload);
    if actual_checksum != expected_checksum {
        return Err(DbError::Corruption(format!(
            "CRC32 checksum mismatch: expected {:x}, got {:x}",
            expected_checksum, actual_checksum
        )));
    }
    Ok(payload)
}

#[cfg(unix)]
fn read_exact_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<()> {
    std::os::unix::fs::FileExt::read_exact_at(file, buf, offset)
}

#[cfg(windows)]
fn read_exact_at(file: &File, mut buf: &mut [u8], mut offset: u64) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !buf.is_empty() {
        match file.seek_read(buf, offset) {
            Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
            Ok(n) => {
                buf = &mut buf[n..];
                offset += n as u64;
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

#[cfg(not(any(unix, windows)))]
compile_error!("positioned reads are only implemented for unix and windows");

pub fn read_record_at(file: &File, offset: u64, size: u32) -> Result<Record> {
    let mut frame = vec![0u8; size as usize];
    read_exact_at(file, &mut frame, offset)?;
    Record::deserialize(verify_frame(&frame)?)
}

fn read_exact_or_eof<R: Read>(reader: &mut R, buf: &mut [u8]) -> Result<bool> {
    match reader.read_exact(buf) {
        Ok(()) => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => Ok(false),
        Err(e) => Err(e.into()),
    }
}

fn read_frame<R: Read>(
    reader: &mut R,
    remaining: u64,
    scratch: &mut Vec<u8>,
) -> Result<Option<(Record, u64)>> {
    if remaining < FRAME_HEADER_LEN {
        return Ok(None);
    }

    let mut header = [0u8; FRAME_HEADER_LEN as usize];
    if !read_exact_or_eof(reader, &mut header)? {
        return Ok(None);
    }
    let expected_checksum = u32::from_le_bytes([header[0], header[1], header[2], header[3]]);
    let len = u64::from(u32::from_le_bytes([
        header[4], header[5], header[6], header[7],
    ]));

    if len > remaining - FRAME_HEADER_LEN {
        return Ok(None);
    }

    scratch.clear();
    scratch.resize(len as usize, 0);
    if !read_exact_or_eof(reader, scratch)? {
        return Ok(None);
    }
    if crc32(scratch) != expected_checksum {
        return Ok(None);
    }

    match Record::deserialize(scratch) {
        Ok(record) => Ok(Some((record, FRAME_HEADER_LEN + len))),
        Err(_) => Ok(None),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct BatchMeta {
    count: u32,
    body_len: u64,
    body_crc: u32,
}

impl BatchMeta {
    fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(BATCH_META_LEN);
        bytes.extend_from_slice(&self.count.to_le_bytes());
        bytes.extend_from_slice(&self.body_len.to_le_bytes());
        bytes.extend_from_slice(&self.body_crc.to_le_bytes());
        bytes
    }

    fn decode(bytes: &[u8]) -> Option<Self> {
        if bytes.len() != BATCH_META_LEN {
            return None;
        }
        Some(Self {
            count: u32::from_le_bytes(bytes[0..4].try_into().ok()?),
            body_len: u64::from_le_bytes(bytes[4..12].try_into().ok()?),
            body_crc: u32::from_le_bytes(bytes[12..16].try_into().ok()?),
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecordLocation {
    pub file_id: u32,
    pub offset: u64,
    pub size: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScannedRecord {
    pub location: RecordLocation,
    pub record: Record,
}

pub struct EncodedRecord {
    frame: Vec<u8>,
    size: u32,
}

pub fn encode_record(record: &Record) -> Result<EncodedRecord> {
    let payload = record.serialize()?;
    let mut frame = Vec::with_capacity(FRAME_HEADER_LEN as usize + payload.len());
    let frame_len = enconde_frame(&payload, &mut frame)?;
    Ok(EncodedRecord {
        frame,
        size: frame_size(frame_len)?,
    })
}

pub struct EncodedBatch {
    buf: Vec<u8>,
    header_len: u64,
    relative: Vec<(u64, u32)>,
}

pub fn encode_batch(records: &[Record]) -> Result<EncodedBatch> {
    let count = u32::try_from(records.len())
        .map_err(|_| DbError::Serialization("batch has too many operations".to_string()))?;

    let mut body = Vec::new();
    let mut relative = Vec::with_capacity(records.len());
    for record in records {
        let start = body.len() as u64;
        let frame_len = enconde_frame(&record.serialize()?, &mut body)?;
        relative.push((start, frame_size(frame_len)?));
    }

    let meta = BatchMeta {
        count,
        body_len: body.len() as u64,
        body_crc: crc32(&body),
    };
    let header = Record {
        recid: RecordType::BatchBegin as u8,
        key: Vec::new(),
        value: meta.encode(),
    };
    let header_payload = header.serialize()?;

    let mut buf = Vec::with_capacity(FRAME_HEADER_LEN as usize + header_payload.len() + body.len());
    let header_len = enconde_frame(&header_payload, &mut buf)? as u64;
    buf.extend_from_slice(&body);

    Ok(EncodedBatch {
        buf,
        header_len,
        relative,
    })
}

fn read_batch_body<R: Read>(
    reader: &mut R,
    header: &Record,
    file_id: u32,
    body_start: u64,
    remaining: u64,
    scratch: &mut Vec<u8>,
) -> Result<Option<(Vec<ScannedRecord>, u64)>> {
    let Some(meta) = BatchMeta::decode(&header.value) else {
        return Ok(None);
    };
    if meta.body_len > remaining {
        return Ok(None);
    }

    let mut body = vec![0u8; meta.body_len as usize];
    if !read_exact_or_eof(reader, &mut body)? {
        return Ok(None);
    }
    if crc32(&body) != meta.body_crc {
        return Ok(None);
    }

    let capacity = (meta.count as u64).min(meta.body_len / FRAME_HEADER_LEN) as usize;
    let mut records = Vec::with_capacity(capacity);
    let mut cursor = Cursor::new(&body[..]);
    let mut offset = 0u64;

    for _ in 0..meta.count {
        let Some((record, frame_len)) = read_frame(&mut cursor, meta.body_len - offset, scratch)?
        else {
            return Ok(None);
        };
        if !matches!(
            RecordType::try_from(record.recid),
            Ok(RecordType::Put | RecordType::Delete)
        ) {
            return Ok(None);
        }
        let Ok(size) = u32::try_from(frame_len) else {
            return Ok(None);
        };
        records.push(ScannedRecord {
            location: RecordLocation {
                file_id,
                offset: body_start + offset,
                size,
            },
            record,
        });
        offset += frame_len;
    }

    if offset != meta.body_len {
        return Ok(None);
    }
    Ok(Some((records, meta.body_len)))
}

fn scan_segment(path: &Path, file_id: u32) -> Result<(Vec<ScannedRecord>, u64, u64)> {
    let file = File::open(path)?;
    let file_len = file.metadata()?.len();
    let mut reader = BufReader::with_capacity(REPLAY_BUF_CAPACITY, file);

    let mut records = Vec::new();
    let mut scratch = Vec::new();
    let mut pos = 0u64;

    while pos < file_len {
        let Some((record, frame_len)) = read_frame(&mut reader, file_len - pos, &mut scratch)?
        else {
            break;
        };

        match RecordType::try_from(record.recid) {
            Ok(RecordType::Put | RecordType::Delete) => {
                let Ok(size) = u32::try_from(frame_len) else {
                    break;
                };
                records.push(ScannedRecord {
                    location: RecordLocation {
                        file_id,
                        offset: pos,
                        size,
                    },
                    record,
                });
                pos += frame_len;
            }
            Ok(RecordType::BatchBegin) => {
                let body_start = pos + frame_len;
                let Some((batch_records, body_len)) = read_batch_body(
                    &mut reader,
                    &record,
                    file_id,
                    body_start,
                    file_len - body_start,
                    &mut scratch,
                )?
                else {
                    break;
                };
                records.extend(batch_records);
                pos = body_start + body_len;
            }
            Err(_) => break,
        }
    }
    Ok((records, pos, file_len))
}

#[derive(Clone, Default)]
pub struct SegmentReader {
    files: Arc<RwLock<HashMap<u32, Arc<File>>>>,
}

impl SegmentReader {
    pub fn handle(&self, file_id: u32) -> Option<Arc<File>> {
        self.files.read().unwrap().get(&file_id).cloned()
    }

    pub fn read(&self, loc: RecordLocation) -> Result<Record> {
        let file = self.handle(loc.file_id).ok_or_else(|| {
            DbError::Corruption(format!("Log segment not found: {}", loc.file_id))
        })?;
        read_record_at(&file, loc.offset, loc.size)
    }

    fn insert(&self, file_id: u32, file: Arc<File>) {
        self.files.write().unwrap().insert(file_id, file);
    }

    fn remove(&self, file_id: u32) {
        self.files.write().unwrap().remove(&file_id);
    }

    #[cfg(test)]
    pub(crate) fn forget(&self, file_id: u32) {
        self.remove(file_id);
    }
}

pub struct LogManager {
    dir_path: PathBuf,
    max_file_size: u64,
    sync_policy: SyncPolicy,
    last_sync: Instant,
    unsynced: bool,
    active_file_id: u32,
    active_file: Arc<File>,
    active_file_size: u64,
    total_size: u64,
    read_only_files: BTreeMap<u32, PathBuf>,
    readers: SegmentReader,
}

impl LogManager {
    pub fn open<P: AsRef<Path>>(
        path: P,
        max_file_size: u64,
        sync_policy: SyncPolicy,
    ) -> Result<Self> {
        let dir_path = path.as_ref().to_path_buf();
        fs::create_dir_all(&dir_path)?;

        let mut segments = BTreeMap::new();
        let mut highest_id = 0;

        for entry in fs::read_dir(&dir_path)? {
            let entry = entry?;
            let name = entry.file_name();
            let name_str = name.to_string_lossy();
            if name_str.ends_with(".log")
                && let Some(id_str) = name_str.strip_suffix(".log")
                && let Ok(id) = id_str.parse::<u32>()
            {
                segments.insert(id, entry.path());
                if id > highest_id {
                    highest_id = id;
                }
            }
        }

        let active_file_id = if segments.is_empty() { 0 } else { highest_id };
        let active_path = dir_path.join(format!("{:010}.log", active_file_id));

        let active_file = OpenOptions::new()
            .read(true)
            .create(true)
            .append(true)
            .open(&active_path)?;
        let active_file_size = active_file.metadata()?.len();

        segments.remove(&active_file_id);

        let readers = SegmentReader::default();
        let mut total_size = active_file_size;
        for (&id, path) in &segments {
            let file = File::open(path)?;
            total_size += file.metadata()?.len();
            readers.insert(id, Arc::new(file));
        }

        let active_file = Arc::new(active_file);
        readers.insert(active_file_id, Arc::clone(&active_file));

        Ok(Self {
            dir_path,
            max_file_size,
            sync_policy,
            last_sync: Instant::now(),
            unsynced: false,
            active_file_id,
            active_file,
            active_file_size,
            total_size,
            read_only_files: segments,
            readers,
        })
    }

    pub fn reader(&self) -> SegmentReader {
        self.readers.clone()
    }

    fn sync_due(&self) -> bool {
        match self.sync_policy {
            SyncPolicy::Always => true,
            SyncPolicy::Never => false,
            SyncPolicy::Interval(every) => self.last_sync.elapsed() >= every,
        }
    }

    fn write_buf(&mut self, buf: &[u8], sync: bool) -> Result<()> {
        let mut file: &File = &self.active_file;
        let mut result = file.write_all(buf);
        if result.is_ok() && sync {
            result = self.active_file.sync_data();
        }

        if let Err(e) = result {
            let _ = self.active_file.set_len(self.active_file_size);
            return Err(e.into());
        }

        if sync {
            self.last_sync = Instant::now();
            self.unsynced = false;
        } else {
            self.unsynced = true;
        }
        self.active_file_size += buf.len() as u64;
        self.total_size += buf.len() as u64;
        Ok(())
    }

    fn write_durably(&mut self, buf: &[u8]) -> Result<()> {
        let sync = self.sync_due();
        self.write_buf(buf, sync)
    }

    pub fn sync(&mut self) -> Result<()> {
        if self.unsynced {
            self.active_file.sync_data()?;
            self.unsynced = false;
            self.last_sync = Instant::now();
        }
        Ok(())
    }

    pub fn append(&mut self, record: &EncodedRecord) -> Result<RecordLocation> {
        let len = record.frame.len() as u64;
        if self.active_file_size > 0 && self.active_file_size + len > self.max_file_size {
            self.rotate()?;
        }

        let offset = self.active_file_size;
        self.write_durably(&record.frame)?;

        Ok(RecordLocation {
            file_id: self.active_file_id,
            offset,
            size: record.size,
        })
    }

    pub fn append_batch(&mut self, batch: &EncodedBatch) -> Result<Vec<RecordLocation>> {
        if batch.relative.is_empty() {
            return Ok(Vec::new());
        }

        if self.active_file_size > 0
            && self.active_file_size + batch.buf.len() as u64 > self.max_file_size
        {
            self.rotate()?;
        }

        let base = self.active_file_size;
        self.write_durably(&batch.buf)?;

        let file_id = self.active_file_id;
        Ok(batch
            .relative
            .iter()
            .map(|&(start, size)| RecordLocation {
                file_id,
                offset: base + batch.header_len + start,
                size,
            })
            .collect())
    }

    fn rotate(&mut self) -> Result<()> {
        self.active_file.sync_all()?;
        self.unsynced = false;

        let old_id = self.active_file_id;
        let new_id = old_id + 1;
        let new_path = self.dir_path.join(format!("{:010}.log", new_id));
        let file = Arc::new(
            OpenOptions::new()
                .read(true)
                .create(true)
                .append(true)
                .open(&new_path)?,
        );

        self.readers.insert(new_id, Arc::clone(&file));
        self.read_only_files
            .insert(old_id, self.dir_path.join(format!("{:010}.log", old_id)));
        self.active_file_id = new_id;
        self.active_file = file;
        self.active_file_size = 0;

        self.sync_dir()
    }

    fn flush_pending(&mut self, pending: &mut Vec<u8>) -> Result<()> {
        if !pending.is_empty() {
            self.write_buf(pending, false)?;
            pending.clear();
        }
        Ok(())
    }

    pub fn rewrite_live(
        &mut self,
        live: &[RecordLocation],
    ) -> Result<(Vec<RecordLocation>, Vec<u32>)> {
        let obsolete: Vec<u32> = self
            .read_only_files
            .keys()
            .copied()
            .chain(std::iter::once(self.active_file_id))
            .collect();

        self.rotate()?;

        let mut order: Vec<usize> = (0..live.len()).collect();
        order.sort_unstable_by_key(|&i| (live[i].file_id, live[i].offset));

        let mut locations = vec![
            RecordLocation {
                file_id: 0,
                offset: 0,
                size: 0
            };
            live.len()
        ];
        let mut pending: Vec<u8> = Vec::with_capacity(COMPACT_WRITE_BUF);

        for i in order {
            let src = live[i];

            let pending_end = self.active_file_size + pending.len() as u64;
            if pending_end > 0 && pending_end + u64::from(src.size) > self.max_file_size {
                self.flush_pending(&mut pending)?;
                self.rotate()?;
            }

            let file = self.readers.handle(src.file_id).ok_or_else(|| {
                DbError::Corruption(format!("Log segment not found: {}", src.file_id))
            })?;

            let start = pending.len();
            pending.resize(start + src.size as usize, 0);
            read_exact_at(&file, &mut pending[start..], src.offset)?;
            let payload = verify_frame(&pending[start..])?;
            debug_assert!(
                Record::deserialize(payload).is_ok_and(|r| r.recid == RecordType::Put as u8),
                "index entry points to a non-put record during compaction"
            );

            locations[i] = RecordLocation {
                file_id: self.active_file_id,
                offset: self.active_file_size + start as u64,
                size: src.size,
            };

            if pending.len() >= COMPACT_WRITE_BUF {
                self.flush_pending(&mut pending)?;
            }
        }

        self.flush_pending(&mut pending)?;
        self.active_file.sync_all()?;
        self.unsynced = false;
        self.sync_dir()?;
        Ok((locations, obsolete))
    }

    pub fn remove_segments(&mut self, ids: &[u32]) -> Result<()> {
        let mut ids = ids.to_vec();
        ids.sort_unstable();
        for id in ids {
            if id == self.active_file_id {
                continue;
            }
            let Some(path) = self.read_only_files.get(&id) else {
                continue;
            };
            let len = fs::metadata(path).map(|m| m.len()).unwrap_or(0);
            match fs::remove_file(path) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
            self.read_only_files.remove(&id);
            self.readers.remove(id);
            self.total_size = self.total_size.saturating_sub(len);
        }
        self.sync_dir()
    }

    fn sync_dir(&self) -> Result<()> {
        if cfg!(unix) {
            File::open(&self.dir_path)?.sync_all()?;
        }
        Ok(())
    }

    fn scan_all(&self) -> Result<(Vec<ScannedRecord>, bool)> {
        let mut all_records = Vec::new();
        let mut active_damaged = false;

        let mut all_ids: Vec<u32> = self.read_only_files.keys().cloned().collect();
        all_ids.push(self.active_file_id);
        all_ids.sort();

        for file_id in all_ids {
            let path = if file_id == self.active_file_id {
                self.dir_path.join(format!("{:010}.log", file_id))
            } else {
                self.read_only_files.get(&file_id).unwrap().clone()
            };

            if !path.exists() {
                continue;
            }

            let (records, valid_len, file_len) = scan_segment(&path, file_id)?;
            all_records.extend(records);

            if file_id == self.active_file_id && valid_len < file_len {
                active_damaged = true;
            }
        }

        Ok((all_records, active_damaged))
    }

    pub fn read_all_segments(&self) -> Result<Vec<ScannedRecord>> {
        Ok(self.scan_all()?.0)
    }

    pub fn recover(&mut self) -> Result<Vec<ScannedRecord>> {
        let (records, active_damaged) = self.scan_all()?;
        if active_damaged {
            self.rotate()?;
        }
        Ok(records)
    }

    pub fn active_file_id(&self) -> u32 {
        self.active_file_id
    }

    pub fn total_size(&self) -> u64 {
        self.total_size
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::record::Record;
    use std::env;
    use tempfile::tempdir;

    fn open(dir: &Path, max: u64) -> LogManager {
        LogManager::open(dir, max, SyncPolicy::Always).unwrap()
    }

    fn append(log: &mut LogManager, record: &Record) -> RecordLocation {
        log.append(&encode_record(record).unwrap()).unwrap()
    }

    fn append_batch(log: &mut LogManager, records: &[Record]) -> Vec<RecordLocation> {
        log.append_batch(&encode_batch(records).unwrap()).unwrap()
    }

    fn read(log: &LogManager, loc: RecordLocation) -> Record {
        log.reader().read(loc).unwrap()
    }

    fn scanned(location: RecordLocation, record: Record) -> ScannedRecord {
        ScannedRecord { location, record }
    }

    fn records_of(scanned: Vec<ScannedRecord>) -> Vec<Record> {
        scanned.into_iter().map(|s| s.record).collect()
    }

    #[test]
    fn test_log_manager_append_and_read() {
        let mut path = env::temp_dir();
        path.push(format!("test_log_{}", uuid_or_random()));

        let _ = std::fs::remove_dir_all(&path);

        {
            let mut log_manager = open(&path, 1024 * 1024);

            let record1 = Record::new_put(b"key1".to_vec(), b"value1".to_vec());
            let record2 = Record::new_delete(b"key2".to_vec());

            let loc1 = append(&mut log_manager, &record1);
            let loc2 = append(&mut log_manager, &record2);

            assert_eq!(read(&log_manager, loc1), record1);
            assert_eq!(read(&log_manager, loc2), record2);

            let all_records = log_manager.read_all_segments().unwrap();
            assert_eq!(all_records.len(), 2);
            assert_eq!(all_records[0], scanned(loc1, record1));
            assert_eq!(all_records[1], scanned(loc2, record2));
        }

        let _ = std::fs::remove_dir_all(&path);
    }

    #[test]
    fn test_empty_log_read_all() {
        let mut path = env::temp_dir();
        path.push("empty_test_log");
        let _ = std::fs::remove_dir_all(&path);

        {
            let log_manager = open(&path, 1024 * 1024);
            let all_records = log_manager.read_all_segments().unwrap();
            assert!(all_records.is_empty());
        }

        let _ = std::fs::remove_dir_all(&path);
    }

    fn uuid_or_random() -> u128 {
        use std::time::{SystemTime, UNIX_EPOCH};
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    }

    fn segment_path(dir: &Path, id: u32) -> PathBuf {
        dir.join(format!("{:010}.log", id))
    }

    fn sample_batch() -> Vec<Record> {
        vec![
            Record::new_put(b"a".to_vec(), b"1".to_vec()),
            Record::new_put(b"b".to_vec(), b"22".to_vec()),
            Record::new_delete(b"a".to_vec()),
        ]
    }

    fn crc32_bitwise(data: &[u8]) -> u32 {
        let mut crc = !0u32;
        for &byte in data {
            crc ^= u32::from(byte);
            for _ in 0..8 {
                if (crc & 1) != 0 {
                    crc = (crc >> 1) ^ 0xEDB88320;
                } else {
                    crc >>= 1;
                }
            }
        }
        !crc
    }

    #[test]
    fn test_crc32_is_compatible_with_the_previous_implementation() {
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926, "CRC-32/IEEE check value");
        assert_eq!(crc32(b""), 0);

        let mut x = 0x9E37_79B9_7F4A_7C15u64;
        let data: Vec<u8> = (0..4096)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                x as u8
            })
            .collect();
        for len in (0..300).chain([1024, 4095, 4096]) {
            assert_eq!(
                crc32(&data[..len]),
                crc32_bitwise(&data[..len]),
                "len {len}"
            );
        }
    }

    #[test]
    fn test_batch_meta_roundtrip() {
        let meta = BatchMeta {
            count: 7,
            body_len: 123_456_789_012,
            body_crc: 0xDEADBEEF,
        };
        assert_eq!(BatchMeta::decode(&meta.encode()), Some(meta));
        assert_eq!(BatchMeta::decode(&[0u8; 3]), None);
    }

    #[test]
    fn test_append_batch_and_read_back() {
        let dir = tempdir().unwrap();
        let mut log = open(dir.path(), 1024 * 1024);

        let before = Record::new_put(b"before".to_vec(), b"x".to_vec());
        let after = Record::new_put(b"after".to_vec(), b"y".to_vec());
        let batch = sample_batch();

        let before_loc = append(&mut log, &before);
        let locations = append_batch(&mut log, &batch);
        let after_loc = append(&mut log, &after);

        assert_eq!(locations.len(), batch.len());
        for (record, loc) in batch.iter().zip(&locations) {
            assert_eq!(&read(&log, *loc), record);
            assert_eq!(
                loc.size as usize,
                8 + record.serialize().unwrap().len(),
                "size must be the full frame size, like for single appends"
            );
        }

        let all = log.read_all_segments().unwrap();
        let mut expected = vec![scanned(before_loc, before)];
        expected.extend(
            batch
                .into_iter()
                .zip(&locations)
                .map(|(r, loc)| scanned(*loc, r)),
        );
        expected.push(scanned(after_loc, after));
        assert_eq!(
            all, expected,
            "replay must report the same locations (sizes included) as the writes"
        );
    }

    #[test]
    fn test_append_empty_batch_is_noop() {
        let dir = tempdir().unwrap();
        let mut log = open(dir.path(), 1024);

        assert!(append_batch(&mut log, &[]).is_empty());
        assert_eq!(fs::metadata(segment_path(dir.path(), 0)).unwrap().len(), 0);
    }

    #[test]
    fn test_torn_batch_is_discarded_at_every_cut_point() {
        let source = tempdir().unwrap();
        let first = Record::new_put(b"first".to_vec(), b"ok".to_vec());

        let (first_end, full) = {
            let mut log = open(source.path(), 1024 * 1024);
            append(&mut log, &first);
            let first_end = fs::metadata(segment_path(source.path(), 0)).unwrap().len();
            append_batch(&mut log, &sample_batch());
            let full = fs::read(segment_path(source.path(), 0)).unwrap();
            (first_end as usize, full)
        };

        for cut in first_end..full.len() {
            let dir = tempdir().unwrap();
            fs::write(segment_path(dir.path(), 0), &full[..cut]).unwrap();

            let log = open(dir.path(), 1024 * 1024);
            let records = records_of(log.read_all_segments().unwrap());
            assert_eq!(records, vec![first.clone()], "cut at byte {cut}");
        }

        let dir = tempdir().unwrap();
        fs::write(segment_path(dir.path(), 0), &full).unwrap();
        let log = open(dir.path(), 1024 * 1024);
        assert_eq!(log.read_all_segments().unwrap().len(), 1 + 3);
    }

    #[test]
    fn test_corrupted_batch_is_discarded_entirely() {
        let source = tempdir().unwrap();
        let first = Record::new_put(b"first".to_vec(), b"ok".to_vec());

        let (first_end, full) = {
            let mut log = open(source.path(), 1024 * 1024);
            append(&mut log, &first);
            let first_end = fs::metadata(segment_path(source.path(), 0)).unwrap().len();
            append_batch(&mut log, &sample_batch());
            (
                first_end as usize,
                fs::read(segment_path(source.path(), 0)).unwrap(),
            )
        };

        for index in first_end..full.len() {
            let mut damaged = full.clone();
            damaged[index] ^= 0xFF;

            let dir = tempdir().unwrap();
            fs::write(segment_path(dir.path(), 0), &damaged).unwrap();

            let log = open(dir.path(), 1024 * 1024);
            let records = log.read_all_segments().unwrap();
            assert_eq!(records.len(), 1, "flipped byte {index}");
            assert_eq!(records[0].record, first);
        }
    }

    #[test]
    fn test_batch_never_spans_segments() {
        let dir = tempdir().unwrap();
        let mut log = open(dir.path(), 300);

        let filler = Record::new_put(b"filler".to_vec(), vec![7u8; 100]);
        let filler_loc = append(&mut log, &filler);

        let batch: Vec<Record> = (0..4)
            .map(|i| Record::new_put(format!("k{i}").into_bytes(), vec![i as u8; 60]))
            .collect();
        let locations = append_batch(&mut log, &batch);

        let batch_segment = locations[0].file_id;
        assert_ne!(batch_segment, filler_loc.file_id);
        assert!(locations.iter().all(|l| l.file_id == batch_segment));
        for (record, loc) in batch.iter().zip(&locations) {
            assert_eq!(&read(&log, *loc), record);
        }
        assert_eq!(log.read_all_segments().unwrap().len(), 1 + batch.len());
    }

    #[test]
    fn tests_oversized_batch_in_empty_segment_does_not_rotate() {
        let dir = tempdir().unwrap();
        let mut log = open(dir.path(), 64);

        let batch: Vec<Record> = (0..5)
            .map(|i| Record::new_put(format!("k{i}").into_bytes(), vec![0u8; 50]))
            .collect();
        let locations = append_batch(&mut log, &batch);

        assert!(locations.iter().all(|l| l.file_id == 0));
        assert!(!segment_path(dir.path(), 1).exists());
    }

    #[test]
    fn tests_oversized_record_in_empty_segment_does_not_rotate() {
        let dir = tempdir().unwrap();
        let mut log = open(dir.path(), 64);

        let big = Record::new_put(b"big".to_vec(), vec![1u8; 200]);
        let loc = append(&mut log, &big);

        assert_eq!(loc.file_id, 0);
        assert!(!segment_path(dir.path(), 1).exists());
        assert_eq!(read(&log, loc), big);
    }

    #[test]
    fn test_recover_seals_damaged_active_segment() {
        let dir = tempdir().unwrap();
        let first = Record::new_put(b"first".to_vec(), b"ok".to_vec());
        let later = Record::new_put(b"later".to_vec(), b"after crash".to_vec());

        {
            let mut log = open(dir.path(), 1024 * 1024);
            append(&mut log, &first);
            append_batch(&mut log, &sample_batch());
        }

        let path = segment_path(dir.path(), 0);
        let len = fs::metadata(&path).unwrap().len();
        OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(len - 3)
            .unwrap();

        {
            let mut log = open(dir.path(), 1024 * 1024);
            let records = log.recover().unwrap();
            assert_eq!(records.len(), 1);
            assert_eq!(records[0].record, first);
            assert_eq!(log.active_file_id(), 1, "damaged segment must be sealed");

            append(&mut log, &later);
        }

        let mut log = open(dir.path(), 1024 * 1024);
        let records = records_of(log.recover().unwrap());
        assert_eq!(records, vec![first, later]);
        assert_eq!(log.active_file_id(), 1, "healthy log must not rotate again");
    }

    #[test]
    fn test_reader_sees_rotated_segments_and_survives_removal() {
        let dir = tempdir().unwrap();
        let mut log = open(dir.path(), 300);
        let reader = log.reader();

        let filler = Record::new_put(b"filler".to_vec(), vec![7u8; 100]);
        let locs: Vec<_> = (0..4).map(|_| append(&mut log, &filler)).collect();

        let segments: std::collections::BTreeSet<_> = locs.iter().map(|l| l.file_id).collect();
        assert!(segments.len() > 1, "the test needs more than one segment");
        for loc in &locs {
            assert_eq!(reader.read(*loc).unwrap(), filler, "{loc:?}");
        }

        let sealed = locs[0];
        assert_ne!(sealed.file_id, log.active_file_id());
        let held = reader.handle(sealed.file_id).unwrap();

        log.remove_segments(&[sealed.file_id]).unwrap();

        assert!(reader.handle(sealed.file_id).is_none());
        assert!(matches!(reader.read(sealed), Err(DbError::Corruption(_))));
        assert_eq!(
            read_record_at(&held, sealed.offset, sealed.size).unwrap(),
            filler,
            "a handle cloned before the removal keeps working"
        );
    }

    #[test]
    fn test_reader_detects_corruption_and_bad_sizes() {
        let dir = tempdir().unwrap();
        let mut log = open(dir.path(), 1024 * 1024);
        let record = Record::new_put(b"key".to_vec(), b"value".to_vec());
        let loc = append(&mut log, &record);
        let reader = log.reader();

        let wrong_size = RecordLocation {
            size: loc.size - 1,
            ..loc
        };
        assert!(matches!(
            reader.read(wrong_size),
            Err(DbError::Corruption(_))
        ));
        let past_the_end = RecordLocation {
            offset: loc.offset + 1,
            ..loc
        };
        assert!(reader.read(past_the_end).is_err());

        let path = segment_path(dir.path(), 0);
        let mut bytes = fs::read(&path).unwrap();
        *bytes.last_mut().unwrap() ^= 0xFF;
        fs::write(&path, &bytes).unwrap();

        assert!(matches!(reader.read(loc), Err(DbError::Corruption(_))));
    }

    #[test]
    fn test_rewrite_live_copies_frames_and_keeps_input_order() {
        let dir = tempdir().unwrap();
        let probe = Record::new_put(b"k0".to_vec(), vec![0u8; 50]);
        let frame = encode_record(&probe).unwrap().size as u64;
        let mut log = open(dir.path(), frame * 5 / 2);

        let records: Vec<Record> = (0..10)
            .map(|i| Record::new_put(format!("k{i}").into_bytes(), vec![i as u8; 50]))
            .collect();
        let locs: Vec<_> = records.iter().map(|r| append(&mut log, r)).collect();
        let old_segments = locs.iter().map(|l| l.file_id).max().unwrap() + 1;
        assert!(old_segments >= 4);

        let picked = [7usize, 2, 9, 0, 5];
        let live: Vec<_> = picked.iter().map(|&i| locs[i]).collect();
        let (new_locs, obsolete) = log.rewrite_live(&live).unwrap();

        assert_eq!(new_locs.len(), live.len());
        assert_eq!(obsolete.len() as u32, old_segments);
        for (&i, loc) in picked.iter().zip(&new_locs) {
            assert_eq!(read(&log, *loc), records[i], "record {i}");
            assert_eq!(loc.size, locs[i].size);
            assert!(!obsolete.contains(&loc.file_id));
        }
        let new_segments: std::collections::BTreeSet<_> =
            new_locs.iter().map(|l| l.file_id).collect();
        assert!(
            new_segments.len() > 1,
            "the copy must respect max_file_size"
        );

        log.remove_segments(&obsolete).unwrap();
        for loc in &new_locs {
            assert!(
                fs::metadata(segment_path(dir.path(), loc.file_id))
                    .unwrap()
                    .len()
                    <= frame * 5 / 2
            );
        }
        assert_eq!(
            log.total_size(),
            new_locs.iter().map(|l| u64::from(l.size)).sum::<u64>()
        );

        drop(log);
        let log = open(dir.path(), frame * 5 / 2);
        let mut replayed: Vec<Record> = records_of(log.read_all_segments().unwrap());
        replayed.sort_by(|a, b| a.key.cmp(&b.key));
        let mut expected: Vec<Record> = picked.iter().map(|&i| records[i].clone()).collect();
        expected.sort_by(|a, b| a.key.cmp(&b.key));
        assert_eq!(replayed, expected);
    }

    #[test]
    fn test_rewrite_live_refuses_to_copy_a_damaged_frame() {
        let dir = tempdir().unwrap();
        let mut log = open(dir.path(), 1024 * 1024);
        let loc = append(&mut log, &Record::new_put(b"k".to_vec(), vec![3u8; 40]));

        let path = segment_path(dir.path(), 0);
        let mut bytes = fs::read(&path).unwrap();
        bytes[(loc.offset + 10) as usize] ^= 0xFF;
        fs::write(&path, &bytes).unwrap();

        assert!(matches!(
            log.rewrite_live(&[loc]),
            Err(DbError::Corruption(_))
        ));
    }

    #[test]
    fn test_sync_policies() {
        let dir = tempdir().unwrap();
        let record = Record::new_put(b"k".to_vec(), b"v".to_vec());

        let mut always =
            LogManager::open(dir.path().join("a"), 1 << 20, SyncPolicy::Always).unwrap();
        append(&mut always, &record);
        assert!(!always.unsynced);

        let mut never = LogManager::open(dir.path().join("n"), 1 << 20, SyncPolicy::Never).unwrap();
        append(&mut never, &record);
        assert!(never.unsynced);
        never.sync().unwrap();
        assert!(!never.unsynced);

        let hour = SyncPolicy::Interval(Duration::from_secs(3600));
        let mut lazy = LogManager::open(dir.path().join("l"), 1 << 20, hour).unwrap();
        append(&mut lazy, &record);
        assert!(lazy.unsynced, "an hour has not passed yet");

        let zero = SyncPolicy::Interval(Duration::ZERO);
        let mut eager = LogManager::open(dir.path().join("e"), 1 << 20, zero).unwrap();
        append(&mut eager, &record);
        assert!(!eager.unsynced);

        let mut sealed = LogManager::open(dir.path().join("s"), 70, SyncPolicy::Never).unwrap();
        append(&mut sealed, &record);
        append(&mut sealed, &record);
        append(&mut sealed, &record);
        assert!(sealed.active_file_id() > 0);
    }
}
