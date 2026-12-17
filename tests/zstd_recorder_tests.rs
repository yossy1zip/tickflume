use serde_json::{json, Value};
use tickflume::recorder::DailyZstdRecorder;
#[test]
fn frames_rotation_monotonic_and_interruption() {
    let root = tempfile::tempdir().unwrap();
    let mut r = DailyZstdRecorder::new(root.path());
    for n in 0..200 {
        r.write_record("hyperliquid", 1704067200. + n as f64, "hl", &json!({"n":n}))
            .unwrap();
    }
    let path = root.path().join("hyperliquid/20240101.jsonl.zst");
    let first = std::fs::read(&path).unwrap();
    assert!(!first.is_empty());
    r.write_record("hyperliquid", 1704067200., "g", &json!({}))
        .unwrap();
    r.flush_frame().unwrap();
    let bytes = std::fs::read(&path).unwrap();
    let plain = zstd::stream::decode_all(bytes.as_slice()).unwrap();
    let rows: Vec<Value> = String::from_utf8(plain)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(rows.len(), 201);
    assert!(rows.iter().all(|r| r.as_array().unwrap().len() == 3));
    assert_eq!(rows[200][0], rows[199][0]);
    let mut interrupted = first.clone();
    interrupted.extend_from_slice(&bytes[first.len()..first.len() + 5]);
    let mut dec = zstd::stream::read::Decoder::new(interrupted.as_slice())
        .unwrap()
        .single_frame();
    let mut text = String::new();
    std::io::Read::read_to_string(&mut dec, &mut text).unwrap();
    assert_eq!(text.lines().count(), 200);
    r.write_record("hyperliquid", 1704153600., "hl", &json!({}))
        .unwrap();
    r.flush_frame().unwrap();
    assert!(root.path().join("hyperliquid/20240102.jsonl.zst").exists());
}
#[test]
fn invalid_timestamp_and_path_rejected() {
    let root = tempfile::tempdir().unwrap();
    let mut r = DailyZstdRecorder::new(root.path());
    assert!(r.write_record("../x", 0., "s", &json!({})).is_err());
    assert!(r.write_record("hl", f64::NAN, "s", &json!({})).is_err());
}
