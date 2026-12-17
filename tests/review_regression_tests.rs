//! Regression tests for Extended book delta semantics and zstd recorder tail recovery.
use serde_json::{json, Value};
use std::{
    fs::{self, OpenOptions},
    io::Write,
    path::Path,
};
use tickflume::{recorder::DailyZstdRecorder, state::HubState, venues};

#[test]
fn extended_absolute_and_relative_quantities_on_both_sides() {
    let state = HubState::new(None, String::new());
    let messages = [
        json!({"type":"SNAPSHOT","seq":1,"data":{
            "b":[{"p":"100","q":"50","c":"5"}],"a":[{"p":"101","q":"8"}]}}),
        json!({"type":"DELTA","seq":2,"data":{
            "b":[{"p":"100","q":"2"},{"p":"99","q":"3"}],
            "a":[{"p":"101","q":"-3"},{"p":"102","q":"2","c":"4"}]}}),
        json!({"type":"DELTA","seq":3,"data":{
            "b":[{"p":"100","q":"-7"},{"p":"99","q":"-1","c":"2"}],
            "a":[{"p":"101","q":"-5"},{"p":"102","q":"-4","c":"0"}]}}),
        json!({"type":"SNAPSHOT","seq":4,"data":{
            "b":[{"p":"98","q":"6"}],"a":[]}}),
    ];
    let expected = [
        json!({"bids":[[100.,5.]],"asks":[[101.,8.]]}),
        json!({"bids":[[100.,7.],[99.,3.]],"asks":[[101.,5.],[102.,4.]]}),
        json!({"bids":[[99.,2.]],"asks":[]}),
        json!({"bids":[[98.,6.]],"asks":[]}),
    ];
    for (msg, expected) in messages.iter().zip(expected) {
        for u in venues::normalize("extended", "BTC-USD", "orderbooks", msg) {
            state.apply("e", "extended", u, 1., 1).unwrap();
        }
        assert_eq!(state.book("extended", "BTC-USD", 20)["data"], expected);
    }
}

fn record(writer: &mut DailyZstdRecorder, n: u64) {
    writer
        .write_record("hyperliquid", 1704067200. + n as f64, "hl", &json!({"n":n}))
        .unwrap();
    writer.flush_frame().unwrap();
}
fn values(path: &Path) -> Vec<u64> {
    let plain = zstd::stream::decode_all(fs::File::open(path).unwrap()).unwrap();
    String::from_utf8(plain)
        .unwrap()
        .lines()
        .map(|line| {
            serde_json::from_str::<Value>(line).unwrap()[2]["n"]
                .as_u64()
                .unwrap()
        })
        .collect()
}
fn backups(dir: &Path) -> Vec<Vec<u8>> {
    fs::read_dir(dir)
        .unwrap()
        .map(|p| p.unwrap().path())
        .filter(|p| {
            p.file_name()
                .unwrap()
                .to_str()
                .unwrap()
                .contains(".incomplete.")
        })
        .map(|p| fs::read(p).unwrap())
        .collect()
}
#[test]
fn every_truncated_frame_prefix_is_saved_before_resume() {
    let frame = zstd::stream::encode_all(&b"[1704067202,\"hl\",{\"n\":2}]\n"[..], 3).unwrap();
    for cut in 1..frame.len() {
        for first_frame in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let dir = root.path().join("hyperliquid");
            fs::create_dir_all(&dir).unwrap();
            let path = dir.join("20240101.jsonl.zst");
            if !first_frame {
                let mut writer = DailyZstdRecorder::new(root.path());
                record(&mut writer, 0);
                record(&mut writer, 1);
            }
            OpenOptions::new()
                .create(true)
                .append(true)
                .open(&path)
                .unwrap()
                .write_all(&frame[..cut])
                .unwrap();
            let mut writer = DailyZstdRecorder::new(root.path());
            record(&mut writer, 3);
            record(&mut writer, 4);
            assert_eq!(
                values(&path),
                if first_frame {
                    vec![3, 4]
                } else {
                    vec![0, 1, 3, 4]
                },
                "cut={cut}"
            );
            assert_eq!(backups(&dir), vec![frame[..cut].to_vec()], "cut={cut}");
        }
    }
}
#[test]
fn repeated_interruption_preserves_each_tail() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("hyperliquid");
    let path = dir.join("20240101.jsonl.zst");
    record(&mut DailyZstdRecorder::new(root.path()), 1);
    let frame = zstd::stream::encode_all(&b"interrupted"[..], 3).unwrap();
    for (n, cut) in [(2, 5), (3, 6)] {
        OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(&frame[..cut])
            .unwrap();
        record(&mut DailyZstdRecorder::new(root.path()), n);
    }
    assert_eq!(values(&path), vec![1, 2, 3]);
    let mut saved = backups(&dir);
    saved.sort_by_key(Vec::len);
    assert_eq!(saved, vec![frame[..5].to_vec(), frame[..6].to_vec()]);
}
#[test]
fn zero_padded_tail_after_power_loss_is_saved_and_cut() {
    // Power loss can leave a zero-padded partial filesystem block at the tail of the zstd archive.
    let frame = zstd::stream::encode_all(&b"[1704067202,\"hl\",{\"n\":2}]\n"[..], 3).unwrap();
    for (partial, pad) in [(0usize, 4096usize), (0, 7), (5, 2000)] {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("hyperliquid");
        let path = dir.join("20240101.jsonl.zst");
        record(&mut DailyZstdRecorder::new(root.path()), 1);
        let mut tail = frame[..partial].to_vec();
        tail.extend(std::iter::repeat_n(0u8, pad));
        OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(&tail)
            .unwrap();
        record(&mut DailyZstdRecorder::new(root.path()), 3);
        assert_eq!(values(&path), vec![1, 3], "partial={partial} pad={pad}");
        assert_eq!(backups(&dir), vec![tail], "partial={partial} pad={pad}");
    }
}
