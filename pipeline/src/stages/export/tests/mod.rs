use super::*;

fn output(path: &Path) -> File {
    OpenOptions::new().read(true).append(true).open(path).unwrap()
}

fn fee() -> ExecutionAnalyticsRow {
    ExecutionAnalyticsRow {
        status: "ResupplyFee".into(),
        liquidation_tx_id: Some("first".into()),
        ..Default::default()
    }
}

#[test]
fn failed_append_does_not_publish_prepared_ids() {
    let csv = tempfile::NamedTempFile::new().unwrap();
    let path = csv.path();
    let read_only = File::open(path).unwrap();
    let mut batch = FeeBatch::begin(path, &read_only).unwrap();
    batch.ids.insert("first".into());
    assert!(append_rows(path, [fee()], Some((read_only, batch))).is_err());
    assert!(!CSV_APPEND.lock().unwrap().contains_key(path));
}

#[test]
fn execution_during_fee_scan_writes_one_header_and_keeps_fee_ids_after_restart() {
    let csv = tempfile::NamedTempFile::new().unwrap();
    let path = csv.path();
    let file = output(path);
    let mut batch = FeeBatch::begin(path, &file).unwrap();
    batch.ids.insert("first".into());
    append_rows(path, [ExecutionAnalyticsRow::default()], None).unwrap();
    append_rows(path, [fee()], Some((file, batch))).unwrap();
    assert_eq!(csv::Reader::from_path(path).unwrap().records().count(), 2);

    let cached = CSV_APPEND.lock().unwrap().remove(path).unwrap();
    let loaded = FeeBatch::begin(path, &output(path)).unwrap();
    assert!(loaded.ids.contains("first"));
    assert_eq!(cached.ids.unwrap(), loaded.ids);
}

#[test]
fn rotation_during_fee_scan_keeps_the_new_execution_file() {
    let csv = tempfile::NamedTempFile::new().unwrap();
    let path = csv.path();
    let file = output(path);
    let batch = FeeBatch::begin(path, &file).unwrap();
    tempfile::NamedTempFile::new().unwrap().persist(path).unwrap();
    append_rows(path, [ExecutionAnalyticsRow::default()], None).unwrap();
    assert!(append_rows(path, [fee()], Some((file, batch))).is_err());
    assert_eq!(csv::Reader::from_path(path).unwrap().records().count(), 1);
    assert_eq!(csv.as_file().metadata().unwrap().len(), 0);
}
