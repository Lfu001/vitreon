#![cfg(any(target_os = "linux", target_os = "macos"))]

use std::collections::BTreeMap;
use std::env;
use std::fs;
use std::io::{self, BufRead, BufReader};
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use tempfile::{TempDir, tempdir};
use vitreon_storage::{
    AccessMode, CommitError, FaultPoint, Publication, RequestId, RequestStatus, Snapshot,
    StorageError, Store,
};

const FIRST: RequestId = RequestId(25);
const SECOND: RequestId = RequestId(26);
const OLD: &[u8] = b"old rows | old indexes | old catalog";
const NEW: &[u8] = b"new rows | new indexes | new catalog | new schema history";

struct Case {
    name: &'static str,
    point: FaultPoint,
    published: bool,
    pending: bool,
}

const CASES: [Case; 7] = [
    Case {
        name: "partial-snapshot",
        point: FaultPoint::SnapshotPayloadWritten,
        published: false,
        pending: false,
    },
    Case {
        name: "before-publish",
        point: FaultPoint::BeforePublish,
        published: false,
        pending: true,
    },
    Case {
        name: "after-publish",
        point: FaultPoint::AfterPublish,
        published: true,
        pending: true,
    },
    Case {
        name: "after-directory-sync",
        point: FaultPoint::AfterDirectorySync,
        published: true,
        pending: true,
    },
    Case {
        name: "after-durability",
        point: FaultPoint::AfterDurability,
        published: true,
        pending: true,
    },
    Case {
        name: "after-witness",
        point: FaultPoint::AfterWitness,
        published: true,
        pending: true,
    },
    Case {
        name: "before-response",
        point: FaultPoint::BeforeResponse,
        published: true,
        pending: false,
    },
];

fn fixture() -> (TempDir, PathBuf, Store) {
    let temporary = tempdir().unwrap();
    let path = temporary.path().join("db");
    let mut store = Store::create(&path, b"").unwrap();
    assert_eq!(
        store.commit(0, FIRST, OLD).unwrap(),
        Publication::Published { generation: 1 }
    );
    (temporary, path, store)
}

fn assert_state(store: &mut Store, published: bool) {
    let (generation, payload, second_status) = if published {
        (2, NEW, RequestStatus::Committed { generation: 2 })
    } else {
        (1, OLD, RequestStatus::NotCommitted)
    };
    assert_eq!(
        store.read_snapshot().unwrap(),
        Snapshot {
            generation,
            bytes: payload.to_vec(),
        }
    );
    assert_eq!(
        store.request_status(FIRST).unwrap(),
        RequestStatus::Committed { generation: 1 }
    );
    assert_eq!(store.request_status(SECOND).unwrap(), second_status);
}

fn evidence(path: &Path) -> BTreeMap<String, Vec<u8>> {
    fs::read_dir(path)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            (
                entry.file_name().into_string().unwrap(),
                fs::read(entry.path()).unwrap(),
            )
        })
        .collect()
}

fn inject(store: &mut Store, case: &Case) -> CommitError {
    store
        .commit_with_observer(1, SECOND, NEW, |point| {
            if point == case.point {
                return Err(io::Error::other("injected I/O error"));
            }
            Ok(())
        })
        .unwrap_err()
}

fn assert_recovery(path: &Path, case: &Case) {
    let before = evidence(path);
    let readonly = Store::open(path, AccessMode::ReadOnly);
    if case.pending {
        assert!(matches!(readonly, Err(StorageError::RecoveryRequired)));
    } else {
        assert_state(&mut readonly.unwrap(), case.published);
    }
    assert_eq!(evidence(path), before);

    let mut recovered = Store::open(path, AccessMode::ReadWrite).unwrap();
    assert_state(&mut recovered, case.published);
    drop(recovered);
    assert!(!path.join("INTENT").exists());
    assert_state(
        &mut Store::open(path, AccessMode::ReadOnly).unwrap(),
        case.published,
    );
}

#[test]
fn acknowledged_commit_is_reopened_atomically_and_retry_deduplicates() {
    let (_temporary, path, mut store) = fixture();
    assert!(matches!(
        Store::create(&path, b"overwrite"),
        Err(StorageError::Io { source, .. }) if source.kind() == io::ErrorKind::AlreadyExists
    ));
    assert!(matches!(
        Store::open(&path, AccessMode::ReadOnly),
        Err(StorageError::Busy)
    ));
    assert_eq!(
        store.commit(1, SECOND, NEW).unwrap(),
        Publication::Published { generation: 2 }
    );
    drop(store);

    let mut recovered = Store::open(&path, AccessMode::ReadWrite).unwrap();
    assert_state(&mut recovered, true);
    assert_eq!(
        recovered.commit(1, FIRST, b"ignored").unwrap(),
        Publication::AlreadyCommitted { generation: 1 }
    );
    assert_eq!(
        recovered.commit(1, SECOND, NEW).unwrap(),
        Publication::AlreadyCommitted { generation: 2 }
    );
    assert!(matches!(
        recovered.commit(1, RequestId(27), b"stale"),
        Err(CommitError::NotCommitted(StorageError::StaleSnapshot {
            expected: 1,
            actual: 2
        }))
    ));
    assert_state(&mut recovered, true);
    drop(recovered);

    let before = evidence(&path);
    let mut readonly = Store::open(&path, AccessMode::ReadOnly).unwrap();
    assert!(matches!(
        readonly.commit(2, RequestId(27), b"unauthorized"),
        Err(CommitError::NotCommitted(StorageError::ReadOnly))
    ));
    assert_state(&mut readonly, true);
    assert_eq!(evidence(&path), before);
}

#[test]
fn injected_io_before_and_after_publication_stops_the_handle() {
    for case in &CASES {
        let (_temporary, path, mut store) = fixture();
        match (inject(&mut store, case), case.published) {
            (CommitError::NotCommitted(StorageError::Io { .. }), false)
            | (CommitError::OutcomeUnknown(StorageError::Io { .. }), true) => {}
            (other, _) => panic!("{} returned {other:?}", case.name),
        }
        assert!(matches!(store.read_snapshot(), Err(StorageError::Stopped)));
        assert!(matches!(
            store.request_status(SECOND),
            Err(StorageError::Stopped)
        ));
        assert!(matches!(
            store.commit(1, SECOND, NEW),
            Err(CommitError::OutcomeUnknown(StorageError::Stopped))
        ));
        assert!(matches!(
            Store::open(&path, AccessMode::ReadWrite),
            Err(StorageError::Busy)
        ));
        drop(store);
        assert_recovery(&path, case);
    }
}

#[test]
fn sigkill_between_persistence_calls_then_open_again() {
    for case in &CASES {
        let (_temporary, path, store) = fixture();
        drop(store);
        kill_writer_at(&path, case);
        assert_recovery(&path, case);
    }
}

#[test]
fn dropping_the_response_waiter_allows_publication_to_finish() {
    let (_temporary, path, mut store) = fixture();
    let (entered, after_publish) = mpsc::channel();
    let (resume, proceed) = mpsc::channel();
    let (response, waiter) = mpsc::channel();
    let writer = thread::spawn(move || {
        let result = store.commit_with_observer(1, SECOND, NEW, |point| {
            if point == FaultPoint::AfterPublish {
                entered.send(()).unwrap();
                proceed.recv().unwrap();
            }
            Ok(())
        });
        assert_eq!(result.unwrap(), Publication::Published { generation: 2 });
        assert!(response.send(()).is_err());
    });

    after_publish.recv_timeout(Duration::from_secs(15)).unwrap();
    drop(waiter);
    resume.send(()).unwrap();
    writer.join().unwrap();
    assert_state(&mut Store::open(path, AccessMode::ReadOnly).unwrap(), true);
}

#[test]
fn rename_error_leaves_the_previous_generation_and_receipt_intact() {
    let (_temporary, path, mut store) = fixture();
    let result = store.commit_with_observer(1, SECOND, NEW, |point| {
        if point == FaultPoint::BeforePublish {
            fs::remove_file(path.join("manifest.next")).unwrap();
        }
        Ok(())
    });
    assert!(matches!(
        result,
        Err(CommitError::OutcomeUnknown(StorageError::Io { source, .. }))
            if source.kind() == io::ErrorKind::NotFound
    ));
    drop(store);
    assert_recovery(&path, &CASES[1]);
}

fn kill_writer_at(path: &Path, case: &Case) {
    let mut child = Command::new(env::current_exe().unwrap())
        .args(["--exact", "crash_worker", "--nocapture"])
        .env("VITREON_TEST_RESTART_PATH", path)
        .env("VITREON_TEST_RESTART_CASE", case.name)
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let (sender, receiver) = mpsc::channel();
    let output = thread::spawn(move || {
        let reached = BufReader::new(stdout)
            .lines()
            .map_while(Result::ok)
            .any(|line| line == "persistence boundary reached");
        let _ = sender.send(reached);
    });

    let reached = receiver.recv_timeout(Duration::from_secs(15));
    let kill = child.kill();
    let status = child.wait().unwrap();
    output.join().unwrap();
    assert_eq!(reached, Ok(true), "writer did not reach {}", case.name);
    kill.unwrap();
    assert_eq!(status.signal(), Some(libc::SIGKILL));
}

#[test]
fn crash_worker() {
    let Some(path) = env::var_os("VITREON_TEST_RESTART_PATH") else {
        return;
    };
    let name = env::var("VITREON_TEST_RESTART_CASE").unwrap();
    let case = CASES.iter().find(|case| case.name == name).unwrap();
    let mut store = Store::open(PathBuf::from(path), AccessMode::ReadWrite).unwrap();
    store
        .commit_with_observer(1, SECOND, NEW, |point| {
            if point == case.point {
                println!("persistence boundary reached");
                loop {
                    thread::park();
                }
            }
            Ok(())
        })
        .unwrap();
    panic!("writer missed {}", case.name);
}

#[test]
fn simulated_old_directory_after_unknown_outcome_can_retry() {
    let (_temporary, path, mut store) = fixture();
    let old_publication = fs::read(path.join("CURRENT")).unwrap();
    let case = &CASES[2];
    assert!(matches!(
        inject(&mut store, case),
        CommitError::OutcomeUnknown(StorageError::Io { .. })
    ));
    drop(store);

    // Model the allowed pre-sync old directory image. This fixture edit is not a power cut.
    fs::write(path.join("CURRENT"), old_publication).unwrap();
    assert!(matches!(
        Store::open(&path, AccessMode::ReadOnly),
        Err(StorageError::RecoveryRequired)
    ));
    let mut recovered = Store::open(&path, AccessMode::ReadWrite).unwrap();
    assert_state(&mut recovered, false);
    assert_eq!(
        recovered.commit(1, SECOND, NEW).unwrap(),
        Publication::Published { generation: 2 }
    );
    drop(recovered);
    assert_state(&mut Store::open(&path, AccessMode::ReadOnly).unwrap(), true);
}

fn flip(path: &Path, offset: usize) {
    let mut bytes = fs::read(path).unwrap();
    bytes[offset] ^= 1;
    fs::write(path, bytes).unwrap();
}

#[test]
fn missing_or_invalid_publication_evidence_refuses_to_fall_back() {
    for damage in [
        "missing current",
        "current bit",
        "missing snapshot",
        "short snapshot",
    ] {
        let (_temporary, path, mut store) = fixture();
        store.commit(1, SECOND, NEW).unwrap();
        drop(store);
        let current = path.join("CURRENT");
        let active = path.join("snapshot-0");
        assert!(path.join("snapshot-1").is_file());
        match damage {
            "missing current" => fs::remove_file(&current).unwrap(),
            "current bit" => flip(&current, 0),
            "missing snapshot" => fs::remove_file(&active).unwrap(),
            "short snapshot" => {
                let mut bytes = fs::read(&active).unwrap();
                bytes.pop().unwrap();
                fs::write(&active, bytes).unwrap();
            }
            _ => unreachable!(),
        }
        let before = evidence(&path);
        for mode in [AccessMode::ReadOnly, AccessMode::ReadWrite] {
            assert!(
                matches!(
                    Store::open(&path, mode),
                    Err(StorageError::Corruption { .. })
                ),
                "{damage}"
            );
            assert_eq!(evidence(&path), before);
        }
    }
}

#[test]
fn valid_stale_head_or_missing_witness_refuses_to_fall_back() {
    for (name, replace) in [("CURRENT", true), ("SEALED", true), ("SEALED", false)] {
        let (_temporary, path, mut store) = fixture();
        let record = path.join(name);
        let previous = fs::read(&record).unwrap();
        store.commit(1, SECOND, NEW).unwrap();
        drop(store);
        if replace {
            fs::write(record, previous).unwrap();
        } else {
            fs::remove_file(record).unwrap();
        }

        let before = evidence(&path);
        for mode in [AccessMode::ReadOnly, AccessMode::ReadWrite] {
            assert!(matches!(
                Store::open(&path, mode),
                Err(StorageError::Corruption { .. })
            ));
            assert_eq!(evidence(&path), before);
        }
    }
}

#[test]
fn a_newer_witness_rules_out_the_old_directory_view_during_recovery() {
    let (_temporary, path, mut store) = fixture();
    let old_current = fs::read(path.join("CURRENT")).unwrap();
    let case = CASES
        .iter()
        .find(|case| case.point == FaultPoint::AfterWitness)
        .unwrap();
    assert!(matches!(
        inject(&mut store, case),
        CommitError::OutcomeUnknown(StorageError::Io { .. })
    ));
    drop(store);

    fs::write(path.join("CURRENT"), old_current).unwrap();
    let before = evidence(&path);
    for mode in [AccessMode::ReadOnly, AccessMode::ReadWrite] {
        assert!(matches!(
            Store::open(&path, mode),
            Err(StorageError::Corruption { .. })
        ));
        assert_eq!(evidence(&path), before);
    }
}

#[test]
fn ordinary_reads_detect_payload_and_receipt_bits_and_stop_all_further_use() {
    for payload_corruption in [true, false] {
        let (_temporary, path, mut store) = fixture();
        store.commit(1, SECOND, NEW).unwrap();
        drop(store);
        flip(
            &path.join("snapshot-0"),
            if payload_corruption {
                2
            } else {
                NEW.len() + 16
            },
        );

        let before = evidence(&path);
        for mode in [AccessMode::ReadOnly, AccessMode::ReadWrite] {
            let mut store = Store::open(&path, mode).unwrap();
            let error = if payload_corruption {
                store.read_snapshot().unwrap_err()
            } else {
                store.request_status(SECOND).unwrap_err()
            };
            assert!(matches!(error, StorageError::Corruption { .. }));
            assert!(matches!(store.read_snapshot(), Err(StorageError::Stopped)));
            assert!(matches!(
                store.request_status(SECOND),
                Err(StorageError::Stopped)
            ));
            assert!(matches!(
                store.commit(2, RequestId(27), b"post-corruption"),
                Err(CommitError::OutcomeUnknown(StorageError::Stopped))
            ));
            assert_eq!(evidence(&path), before);

            drop(store);
            let mut reopened = Store::open(&path, mode).unwrap();
            let error = if payload_corruption {
                reopened.request_status(SECOND).unwrap_err()
            } else {
                reopened.read_snapshot().unwrap_err()
            };
            assert!(matches!(error, StorageError::Corruption { .. }));
            assert_eq!(evidence(&path), before);
        }
    }
}

#[test]
fn recovery_checks_committed_data_before_any_write() {
    for file in ["INTENT", "snapshot-0"] {
        let (_temporary, path, mut store) = fixture();
        assert!(matches!(
            inject(&mut store, &CASES[2]),
            CommitError::OutcomeUnknown(StorageError::Io { .. })
        ));
        drop(store);
        flip(&path.join(file), 2);

        let before = evidence(&path);
        for mode in [AccessMode::ReadOnly, AccessMode::ReadWrite] {
            assert!(matches!(
                Store::open(&path, mode),
                Err(StorageError::Corruption { .. })
            ));
            assert_eq!(evidence(&path), before);
        }
    }
}

#[test]
fn publication_and_reads_follow_the_locked_directory() {
    let (temporary, path, mut store) = fixture();
    let moved = temporary.path().join("moved");
    fs::rename(&path, &moved).unwrap();

    let mut replacement = Store::create(&path, b"unrelated").unwrap();
    assert!(matches!(
        Store::open(&moved, AccessMode::ReadOnly),
        Err(StorageError::Busy)
    ));
    store.commit(1, SECOND, NEW).unwrap();
    assert_state(&mut store, true);
    assert_eq!(replacement.read_snapshot().unwrap().bytes, b"unrelated");
    drop(store);

    let mut reopened = Store::open(&moved, AccessMode::ReadOnly).unwrap();
    assert_state(&mut reopened, true);
    assert_eq!(
        reopened.commit(1, SECOND, b"retry").unwrap(),
        Publication::AlreadyCommitted { generation: 2 }
    );
}
