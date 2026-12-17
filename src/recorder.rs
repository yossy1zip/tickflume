use chrono::{DateTime, Utc};
use fs2::FileExt;
use serde_json::Value;
use std::{
    collections::HashMap,
    fs::{self, File, OpenOptions},
    io::{self, BufRead, BufReader, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    time::Instant,
};

/// Whether to write raw upstream JSON key order directly (`false` canonicalizes keys via `serde_json::Value`).
const RAW_REC_UPSTREAM_ORDER: bool = false;

struct Buffer {
    day_num: i64,
    day: String,
    dir: PathBuf,
    dir_created: bool,
    path: PathBuf,
    bytes: Vec<u8>,
    rows: usize,
    since: Instant,
    last: f64,
    checked_bytes: u64,
}

pub struct DailyZstdRecorder {
    root: PathBuf,
    buffers: HashMap<String, Buffer>,
    compressor: zstd::bulk::Compressor<'static>,
    compressed: Vec<u8>,
    ryu_buf: ryu::Buffer,
}

fn format_day(secs: i64) -> io::Result<String> {
    Ok(DateTime::<Utc>::from_timestamp(secs, 0)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "timestamp"))?
        .format("%Y%m%d")
        .to_string())
}

fn write_kind_json(out: &mut Vec<u8>, kind: &str) -> io::Result<()> {
    if kind
        .bytes()
        .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
    {
        out.push(b'"');
        out.extend_from_slice(kind.as_bytes());
        out.push(b'"');
        Ok(())
    } else {
        serde_json::to_writer(out, kind).map_err(io::Error::other)
    }
}

impl DailyZstdRecorder {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            root: root.into(),
            buffers: HashMap::new(),
            compressor: zstd::bulk::Compressor::new(1).expect("zstd compressor"),
            compressed: Vec::with_capacity(64 * 1024),
            ryu_buf: ryu::Buffer::new(),
        }
    }

    fn prepare_venue(&mut self, venue: &str, recv_ts: f64) -> io::Result<(f64, bool)> {
        if !recv_ts.is_finite() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid record",
            ));
        }
        let exists = self.buffers.contains_key(venue);
        if !exists
            && (venue.is_empty()
                || !venue
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || c == b'_'))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid record",
            ));
        }
        let ts = if let Some(b) = self.buffers.get(venue) {
            recv_ts.max(b.last)
        } else {
            recv_ts
        };
        let secs = ts.floor() as i64;
        let day_num = secs.div_euclid(86400);
        if exists {
            let need_rotate = self.buffers.get(venue).unwrap().day_num != day_num;
            if need_rotate {
                let day = format_day(secs)?;
                self.flush_venue(venue)?;
                let b = self.buffers.get_mut(venue).unwrap();
                b.day_num = day_num;
                b.path = b.dir.join(format!("{day}.jsonl.zst"));
                b.day = day;
                b.checked_bytes = 0;
            }
            let b = self.buffers.get_mut(venue).unwrap();
            b.last = ts;
        } else {
            let day = format_day(secs)?;
            let dir = self.root.join(venue);
            let path = dir.join(format!("{day}.jsonl.zst"));
            self.buffers.insert(
                venue.to_string(),
                Buffer {
                    day_num,
                    day,
                    dir,
                    dir_created: false,
                    path,
                    bytes: Vec::with_capacity(64 * 1024),
                    rows: 0,
                    since: Instant::now(),
                    last: ts,
                    checked_bytes: 0,
                },
            );
        }
        Ok((ts, false))
    }

    pub fn write_record(
        &mut self,
        venue: &str,
        recv_ts: f64,
        kind: &str,
        raw_msg: &Value,
    ) -> io::Result<()> {
        let (ts, _) = self.prepare_venue(venue, recv_ts)?;
        let ts_str = self.ryu_buf.format_finite(ts);
        let should_flush = {
            let b = self.buffers.get_mut(venue).unwrap();
            b.bytes.push(b'[');
            b.bytes.extend_from_slice(ts_str.as_bytes());
            b.bytes.push(b',');
            write_kind_json(&mut b.bytes, kind)?;
            b.bytes.push(b',');
            serde_json::to_writer(&mut b.bytes, raw_msg)?;
            b.bytes.extend_from_slice(b"]\n");
            b.rows += 1;
            b.rows >= 200 || b.since.elapsed().as_secs() >= 5
        };
        if should_flush {
            self.flush_venue(venue)?;
        }
        Ok(())
    }

    /// Fast path: write already-validated compact JSON directly without Value parse/serialize.
    pub fn write_raw_json(
        &mut self,
        venue: &str,
        recv_ts: f64,
        kind: &str,
        raw_json: &str,
    ) -> io::Result<()> {
        let trimmed = raw_json.trim();
        // Re-parse into `Value` when canonical key ordering is enabled so downstream parsers see deterministic JSON.
        if !RAW_REC_UPSTREAM_ORDER || memchr::memchr2(b'\n', b'\r', trimmed.as_bytes()).is_some() {
            let v: Value = serde_json::from_str(trimmed)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
            return self.write_record(venue, recv_ts, kind, &v);
        }
        let (ts, _) = self.prepare_venue(venue, recv_ts)?;
        let ts_str = self.ryu_buf.format_finite(ts);
        let should_flush = {
            let b = self.buffers.get_mut(venue).unwrap();
            b.bytes.reserve(trimmed.len() + kind.len() + 32);
            b.bytes.push(b'[');
            b.bytes.extend_from_slice(ts_str.as_bytes());
            b.bytes.push(b',');
            write_kind_json(&mut b.bytes, kind)?;
            b.bytes.push(b',');
            b.bytes.extend_from_slice(trimmed.as_bytes());
            b.bytes.extend_from_slice(b"]\n");
            b.rows += 1;
            b.rows >= 200 || b.since.elapsed().as_secs() >= 5
        };
        if should_flush {
            self.flush_venue(venue)?;
        }
        Ok(())
    }

    fn flush_venue(&mut self, venue: &str) -> io::Result<()> {
        let Some(b) = self.buffers.get_mut(venue) else {
            return Ok(());
        };
        if b.rows == 0 {
            return Ok(());
        }
        if !b.dir_created {
            fs::create_dir_all(&b.dir)?;
            b.dir_created = true;
        }
        let max_len = zstd::zstd_safe::compress_bound(b.bytes.len());
        if self.compressed.len() < max_len {
            self.compressed.resize(max_len, 0);
        }
        let n = self
            .compressor
            .compress_to_buffer(b.bytes.as_slice(), self.compressed.as_mut_slice())?;
        let bytes = &self.compressed[..n];
        let mut f = match OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(&b.path)
        {
            Ok(f) => f,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                fs::create_dir_all(&b.dir)?;
                OpenOptions::new()
                    .create(true)
                    .append(true)
                    .read(true)
                    .open(&b.path)?
            }
            Err(e) => return Err(e),
        };
        f.lock_exclusive()?;
        let result = (|| {
            let end = recover_tail(&mut f, &b.path, b.checked_bytes)?;
            f.write_all(bytes)?;
            f.flush()?;
            b.checked_bytes = end + bytes.len() as u64;
            Ok::<_, io::Error>(())
        })();
        FileExt::unlock(&f)?;
        result?;
        b.bytes.clear();
        b.rows = 0;
        b.since = Instant::now();
        Ok(())
    }

    pub fn flush_frame(&mut self) -> io::Result<()> {
        let venues: Vec<String> = self.buffers.keys().cloned().collect();
        for venue in venues {
            self.flush_venue(&venue)?;
        }
        Ok(())
    }
}

// Validate frame boundaries while holding flock and move any incomplete trailing bytes aside.
fn recover_tail(file: &mut File, path: &Path, start: u64) -> io::Result<u64> {
    // After an abrupt power loss, the tail may be zero-filled (partial filesystem block), which
    // triggers an "Unknown frame descriptor" error on zstd decode. When the final byte is zero,
    // treat any unreadable trailing frame as an incomplete tail and move it to a backup file.
    let len = file.seek(SeekFrom::End(0))?;
    if len == start {
        return Ok(start);
    }
    let start = start.min(len);
    let mut last = [1u8; 1];
    if len > start {
        file.seek(SeekFrom::End(-1))?;
        file.read_exact(&mut last)?;
    }
    let zero_tail = last[0] == 0;
    file.seek(SeekFrom::Start(start))?;
    let mut reader = BufReader::new(&mut *file);
    let mut end = start;
    while !reader.fill_buf()?.is_empty() {
        let mut decoder = zstd::stream::read::Decoder::with_buffer(&mut reader)?.single_frame();
        let result = io::copy(&mut decoder, &mut io::sink());
        drop(decoder);
        match result {
            Ok(_) => end = reader.stream_position()?,
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof || zero_tail => {
                drop(reader);
                file.seek(SeekFrom::Start(end))?;
                // Keep backup filenames outside `*.jsonl*` globs.
                let day = path
                    .file_name()
                    .unwrap()
                    .to_str()
                    .unwrap()
                    .trim_end_matches(".jsonl.zst");
                let backup = path.with_file_name(format!(
                    "{}.incomplete.{}",
                    day,
                    Utc::now().format("%Y%m%dT%H%M%S%.9f")
                ));
                let mut tail = OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(backup)?;
                io::copy(file, &mut tail)?;
                tail.sync_all()?;
                file.set_len(end)?;
                file.sync_all()?;
                return Ok(end);
            }
            Err(e) => return Err(e),
        }
    }
    Ok(end)
}
