//! The one writer of a development store file in this process.
//!
//! Each write to the store used to take the file's write lock on its own
//! connection, and SQLite's busy handler sleeps a loser instead of queueing
//! it. Under a few dozen concurrent uploads a dev node confirmed fewer
//! writes than one writer would, some waited past the durability budget
//! (`DurabilityUnproven`), and lease renewals stalled behind them
//! (denoland/celld#310). Now a write queues itself, and when no commit is
//! running, the write that finds it so commits everything queued in one
//! transaction: concurrent writes share one commit and its fsync.

use super::{already_exists, connect, db_error, encode_attributes, message_error, precondition};
use bytes::Bytes;
use object_store::{PutMode, PutOptions};
use rusqlite::{params, Connection, OptionalExtension as _, TransactionBehavior};
use std::collections::BTreeMap;
use std::fmt;
use std::panic::AssertUnwindSafe;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, Weak};

/// The ETag a write leaves on its key: none after a delete.
type Outcome = object_store::Result<Option<String>>;

pub(super) enum Write {
    Put {
        key: String,
        body: Bytes,
        options: PutOptions,
        modified_ms: i64,
    },
    Delete {
        key: String,
    },
}

/// The process's one writer of a store file, which commits queued writes
/// together. The simulated fleet keeps its bucket elsewhere
/// (`sim/io/store.rs`), so no simulated node reaches the registry or waits
/// on a writer.
pub(super) struct Writer {
    database: PathBuf,
    state: Mutex<State>,
    /// Signalled when a commit ends.
    committed: Condvar,
}

#[derive(Default)]
struct State {
    /// Writes waiting for the next commit, by number.
    queue: Vec<(u64, Write)>,
    next: u64,
    /// Outcomes of committed writes whose callers have not taken them yet.
    outcomes: BTreeMap<u64, Outcome>,
    committing: bool,
    /// The writing connection while no commit runs, once one has opened it.
    connection: Option<Connection>,
}

impl fmt::Debug for Writer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("Writer").finish_non_exhaustive()
    }
}

impl Writer {
    /// The writer every store on `database` in this process shares; a dev
    /// node opens several. A path spelled another way gets a writer of its
    /// own, which stays correct: SQLite's file lock orders the two.
    pub(super) fn for_file(database: &Path) -> Arc<Self> {
        static WRITERS: Mutex<BTreeMap<PathBuf, Weak<Writer>>> = Mutex::new(BTreeMap::new());
        let mut writers = WRITERS.lock().unwrap();
        writers.retain(|_, writer| writer.strong_count() > 0);
        if let Some(writer) = writers.get(database).and_then(Weak::upgrade) {
            return writer;
        }
        let writer = Arc::new(Self {
            database: database.to_path_buf(),
            state: Mutex::default(),
            committed: Condvar::new(),
        });
        writers.insert(database.to_path_buf(), Arc::downgrade(&writer));
        writer
    }

    /// Commit `write` with every write queued beside it.
    pub(super) fn write(&self, write: Write) -> Outcome {
        let mut state = self.state.lock().unwrap();
        let id = state.next;
        state.next += 1;
        state.queue.push((id, write));
        while state.committing {
            state = self.committed.wait(state).unwrap();
            if let Some(outcome) = state.outcomes.remove(&id) {
                return outcome;
            }
        }
        // No commit runs, and none that ran took this write: it is queued.
        state.committing = true;
        let batch = std::mem::take(&mut state.queue);
        let connection = state.connection.take();
        drop(state);
        // A panic must still end the commit, or every later write would wait
        // for it forever. Release builds abort on a panic instead.
        let ended = std::panic::catch_unwind(AssertUnwindSafe(|| {
            let mut connection = connection.map_or_else(|| connect(&self.database), Ok)?;
            let outcomes = commit(&mut connection, &batch);
            Ok::<_, object_store::Error>((connection, outcomes))
        }));
        let (connection, outcomes) = match ended {
            // A connection a failed rollback left in its transaction would
            // refuse every later commit: the next one opens another.
            Ok(Ok((connection, outcomes))) => {
                (connection.is_autocommit().then_some(connection), outcomes)
            }
            Ok(Err(error)) => (None, fail(&batch, &error)),
            Err(_) => (None, fail(&batch, &"the commit panicked")),
        };
        debug_assert_eq!(outcomes.len(), batch.len());
        let mut state = self.state.lock().unwrap();
        state.connection = connection;
        state.committing = false;
        (state.outcomes).extend(batch.iter().map(|(id, _)| *id).zip(outcomes));
        self.committed.notify_all();
        (state.outcomes.remove(&id)).expect("this commit held this write")
    }
}

fn fail(batch: &[(u64, Write)], error: &dyn fmt::Display) -> Vec<Outcome> {
    batch
        .iter()
        .map(|_| Err(message_error(error.to_string())))
        .collect()
}

/// Commit `batch` in one transaction. A write whose condition fails fails
/// alone, having changed nothing. A write the database refuses, such as one
/// too big, fails alone too: the others then commit one by one, as they
/// did before writes shared commits. A transaction that cannot begin or
/// commit fails every write in it.
fn commit(connection: &mut Connection, batch: &[(u64, Write)]) -> Vec<Outcome> {
    let transaction = match connection.transaction_with_behavior(TransactionBehavior::Immediate) {
        Ok(transaction) => transaction,
        Err(error) => return fail(batch, &error),
    };
    let mut outcomes = Vec::with_capacity(batch.len());
    for (_, write) in batch {
        match write.apply(&transaction) {
            Ok(outcome) => outcomes.push(outcome),
            Err(_) if batch.len() > 1 => {
                drop(transaction);
                return (batch.chunks(1))
                    .flat_map(|write| commit(connection, write))
                    .collect();
            }
            Err(error) => return vec![Err(db_error(error))],
        }
    }
    match transaction.commit() {
        Ok(()) => outcomes,
        Err(error) => fail(batch, &error),
    }
}

impl Write {
    fn apply(&self, connection: &Connection) -> rusqlite::Result<Outcome> {
        match self {
            Write::Put {
                key,
                body,
                options,
                modified_ms,
            } => put(connection, key, body, options, *modified_ms),
            Write::Delete { key } => {
                connection.execute("DELETE FROM objects WHERE key = ?1", [key])?;
                Ok(Ok(None))
            }
        }
    }
}

fn put(
    connection: &Connection,
    key: &str,
    body: &[u8],
    options: &PutOptions,
    modified_ms: i64,
) -> rusqlite::Result<Outcome> {
    let attributes = match encode_attributes(&options.attributes) {
        Ok(attributes) => attributes,
        Err(error) => return Ok(Err(error)),
    };
    let current = connection
        .query_row("SELECT etag FROM objects WHERE key = ?1", [key], |row| {
            row.get::<_, i64>(0)
        })
        .optional()?;
    match &options.mode {
        PutMode::Overwrite => {}
        PutMode::Create if current.is_some() => return Ok(Err(already_exists(key))),
        PutMode::Create => {}
        PutMode::Update(version) => {
            let current = current.map(|etag| etag.to_string());
            if current.as_deref().is_none() || version.e_tag.as_deref() != current.as_deref() {
                return Ok(Err(precondition(key)));
            }
        }
    }
    let etag = connection.query_row(
        "UPDATE store_sequence SET next_etag = next_etag + 1
         WHERE singleton = 1 RETURNING next_etag - 1",
        [],
        |row| row.get::<_, i64>(0),
    )?;
    connection.execute(
        "INSERT INTO objects(key, body, etag, modified_ms, attributes)
         VALUES (?1, ?2, ?3, ?4, ?5)
         ON CONFLICT(key) DO UPDATE SET
           body = excluded.body,
           etag = excluded.etag,
           modified_ms = excluded.modified_ms,
           attributes = excluded.attributes",
        params![key, body, etag, modified_ms, attributes],
    )?;
    Ok(Ok(Some(etag.to_string())))
}

// The real SQLite backend on the host's disk, as `super::tests`.
#[cfg(all(test, not(celld_internal_tests)))]
mod tests {
    use super::super::LocalStore;
    use super::*;
    use object_store::{Error, PutResult};

    fn stores() -> (LocalStore, LocalStore, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let first = LocalStore::open(dir.path().join("objects.sqlite3")).unwrap();
        // A dev node opens several stores on its file; they share a writer.
        let second = LocalStore::open(dir.path().join("objects.sqlite3")).unwrap();
        (first, second, dir)
    }

    /// Put `writes`, alternating between the two stores, in one commit:
    /// the writer is held as a running commit would hold it until every
    /// write has queued behind it.
    fn together(
        stores: [&LocalStore; 2],
        writes: &[(String, PutMode)],
    ) -> Vec<object_store::Result<PutResult>> {
        let writer = &stores[0].writer;
        writer.state.lock().unwrap().committing = true;
        std::thread::scope(|scope| {
            let threads: Vec<_> = (writes.iter().enumerate())
                .map(|(index, (key, mode))| {
                    let (store, options) = (stores[index % 2], PutOptions::from(mode.clone()));
                    scope.spawn(move || {
                        store.put_sync(key.clone(), vec![index as u8].into(), options)
                    })
                })
                .collect();
            while writer.state.lock().unwrap().queue.len() < writes.len() {
                std::thread::yield_now();
            }
            writer.state.lock().unwrap().committing = false;
            writer.committed.notify_all();
            threads
                .into_iter()
                .map(|thread| thread.join().unwrap())
                .collect()
        })
    }

    fn assert_stored(
        store: &LocalStore,
        key: &str,
        put: &object_store::Result<PutResult>,
        body: u8,
    ) {
        let stored = store.read(key).unwrap();
        assert_eq!(stored.body, [body]);
        assert_eq!(put.as_ref().unwrap().e_tag, Some(stored.etag.to_string()));
    }

    // Writes that share a commit keep the outcomes they would have had one
    // by one: a conditional write sees every write committed before it,
    // even in its own commit, and one that loses fails alone.
    #[test]
    fn conditions_in_one_commit_fail_alone() {
        let (first, second, _dir) = stores();
        let cas = second.put_sync("cas".into(), b"0".to_vec().into(), PutOptions::default());
        let version = object_store::UpdateVersion {
            e_tag: cas.unwrap().e_tag,
            version: None,
        };
        let writes: Vec<_> = (0..48)
            .map(|index| match index / 16 {
                0 => ("create".to_string(), PutMode::Create),
                1 => ("cas".to_string(), PutMode::Update(version.clone())),
                _ => (format!("plain/{index}"), PutMode::Overwrite),
            })
            .collect();
        let outcomes = together([&first, &second], &writes);
        let won =
            |range: std::ops::Range<usize>| outcomes[range].iter().filter(|o| o.is_ok()).count();
        assert_eq!(won(0..16), 1, "exactly one create wins: {outcomes:?}");
        assert!((outcomes[0..16].iter())
            .all(|outcome| matches!(outcome, Ok(_) | Err(Error::AlreadyExists { .. }))));
        assert_eq!(won(16..32), 1, "exactly one update wins: {outcomes:?}");
        assert!((outcomes[16..32].iter())
            .all(|outcome| matches!(outcome, Ok(_) | Err(Error::Precondition { .. }))));
        for (index, outcome) in outcomes.iter().enumerate().skip(32) {
            assert_stored(&first, &format!("plain/{index}"), outcome, index as u8);
        }
    }

    // A commit that fails leaves no connection stuck in a transaction: the
    // next write commits.
    #[test]
    fn a_failed_commit_does_not_fail_the_next() {
        let (store, _, dir) = stores();
        let stuck = connect(&dir.path().join("objects.sqlite3")).unwrap();
        stuck.execute_batch("BEGIN").unwrap();
        store.writer.state.lock().unwrap().connection = Some(stuck);
        let put =
            |key: &str| store.put_sync(key.into(), b"x".to_vec().into(), PutOptions::default());
        assert!(matches!(put("first"), Err(Error::Generic { .. })));
        assert_stored(&store, "second", &put("second"), b'x');
    }

    // A write the database refuses fails alone, and the writes that shared
    // its commit still land.
    #[test]
    fn a_refused_write_fails_alone() {
        let (first, second, dir) = stores();
        let refusing = connect(&dir.path().join("objects.sqlite3")).unwrap();
        refusing
            .execute_batch(
                "CREATE TEMP TRIGGER refuse BEFORE INSERT ON objects WHEN NEW.key = 'refused'
                 BEGIN SELECT RAISE(ABORT, 'refused'); END;",
            )
            .unwrap();
        first.writer.state.lock().unwrap().connection = Some(refusing);
        let writes: Vec<_> = (0..16)
            .map(|index| match index {
                7 => ("refused".to_string(), PutMode::Overwrite),
                _ => (format!("plain/{index}"), PutMode::Overwrite),
            })
            .collect();
        let outcomes = together([&first, &second], &writes);
        assert!(
            matches!(&outcomes[7], Err(Error::Generic { source, .. }) if source.to_string().contains("refused")),
            "{outcomes:?}"
        );
        for (index, outcome) in outcomes.iter().enumerate() {
            if index != 7 {
                assert_stored(&second, &format!("plain/{index}"), outcome, index as u8);
            }
        }
        assert!(matches!(
            second.read("refused"),
            Err(Error::NotFound { .. })
        ));
    }
}
