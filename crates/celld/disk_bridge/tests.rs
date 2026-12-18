use super::*;
use moonpool_core::{OpenOptions, StorageFile as _, StorageProvider as _};
use moonpool_sim::{SimStorageProvider, SimWorld, StorageConfiguration};
use std::sync::atomic::{AtomicBool, Ordering};

fn world() -> (SimWorld, SimStorageProvider) {
    let mut sim = SimWorld::new();
    sim.set_storage_config(StorageConfiguration::fast_local());
    let storage = sim.storage_provider("10.0.0.1".parse().unwrap());
    (sim, storage)
}

/// A synchronous job's file calls are simulated operations: they need the
/// world to advance. The job runs on moonpool's executor, which panics on a
/// wake from any other thread.
#[test]
fn a_job_runs_its_file_calls_as_simulated_operations() {
    let (mut sim, storage) = world();
    let started = sim.current_time();
    let read = sim
        .block_on(1, write_then_read(storage))
        .expect("the job's calls succeed");
    assert_eq!(read, b"bridg");
    assert!(
        sim.current_time() > started,
        "the calls took no simulated time"
    );
}

/// A job that writes a file and reads part of it back, suspending at each
/// call.
fn write_then_read(storage: SimStorageProvider) -> Bridged<io::Result<Vec<u8>>> {
    run(move || -> io::Result<Vec<u8>> {
        let s = storage.clone();
        call(async move { s.create_dir_all("/data").await })?;
        let s = storage.clone();
        let file = Arc::new(call(async move {
            s.open("/data/a.db", OpenOptions::create_write().read(true))
                .await
        })?);
        let f = file.clone();
        assert_eq!(
            call(async move { f.write_at(0, b"hello bridge").await })?,
            12
        );
        let f = file.clone();
        call(async move { f.sync_all().await })?;
        call(async move {
            let mut bytes = vec![0; 5];
            let read = file.read_at(6, &mut bytes).await?;
            bytes.truncate(read);
            Ok(bytes)
        })
    })
}

/// A panic in the job resumes in the poller, and the next job runs on the
/// stack it leaves.
#[test]
fn a_job_panic_resumes_in_the_poller() {
    let (mut sim, storage) = world();
    let job = run(|| -> () { panic!("the job broke") });
    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| sim.block_on(1, job)))
        .expect_err("the panic resumes");
    assert_eq!(panic.downcast_ref::<&str>(), Some(&"the job broke"));
    let read = sim.block_on(1, write_then_read(storage));
    assert_eq!(read.expect("the next job's calls succeed"), b"bridg");
}

/// A dead process's job dropped in the middle of a call is abandoned: that
/// call and every later one fail instead of panicking, and the job has run
/// to its end by the time the drop returns. The next job runs on the stack
/// it leaves.
#[test]
fn dropping_a_job_fails_its_calls_and_finishes_it() {
    let (mut sim, storage) = world();
    let next = storage.clone();
    let finished = Arc::new(AtomicBool::new(false));
    let errors = Arc::new(Mutex::new(Vec::new()));
    let (done, seen) = (finished.clone(), errors.clone());
    let job = run(move || {
        for path in ["/data/a", "/data/b"] {
            let storage = storage.clone();
            let opened = call(async move { storage.open(path, OpenOptions::create_write()).await });
            seen.lock()
                .unwrap()
                .push(opened.err().map(|error| error.to_string()));
        }
        done.store(true, Ordering::SeqCst);
    });
    let mut job = Box::pin(job);
    let mut cx = Context::from_waker(std::task::Waker::noop());
    assert!(
        job.as_mut().poll(&mut cx).is_pending(),
        "the open waits on the world"
    );
    assert!(!finished.load(Ordering::SeqCst));
    crashed(|| drop(job));
    assert!(finished.load(Ordering::SeqCst));
    let abandoned = Some(abandoned().to_string());
    assert_eq!(*errors.lock().unwrap(), [abandoned.clone(), abandoned]);
    let read = sim.block_on(1, write_then_read(next));
    assert_eq!(read.expect("the next job's calls succeed"), b"bridg");
}

/// A job that never started is dropped without running.
#[test]
fn dropping_an_unpolled_job_never_runs_it() {
    let ran = Arc::new(AtomicBool::new(false));
    let flag = ran.clone();
    drop(run(move || flag.store(true, Ordering::SeqCst)));
    assert!(!ran.load(Ordering::SeqCst));
}

/// Outside a job, a storage call is a bug: it would block the thread.
#[test]
#[should_panic(expected = "outside a storage job")]
fn a_call_outside_a_job_panics() {
    let _ = call(async { Ok(7) });
}

/// The job sees the poller's thread-locals, such as the node's domain.
#[test]
fn a_job_runs_on_the_polling_thread() {
    let (mut sim, _storage) = world();
    let here = std::thread::current().id();
    let job = run(move || std::thread::current().id());
    assert_eq!(sim.block_on(1, job), here);
}

/// A job waits for a lock another job holds across a storage call by
/// suspending, so the holder runs on and releases it: a blocking wait would
/// stop the thread both share.
#[test]
fn a_job_waits_for_a_lock_a_suspended_job_holds() {
    let (mut sim, storage) = world();
    let lock = Arc::new(crate::asyncrt::JobMutex::new(Vec::new()));
    let held = lock.clone();
    let holder = run(move || {
        let mut order = held.lock().unwrap();
        order.push("holder takes the lock");
        call(async move { storage.create_dir_all("/data").await }).unwrap();
        order.push("holder releases it");
    });
    let waited = lock.clone();
    let waiter = run(move || waited.lock().unwrap().push("waiter takes it"));
    sim.block_on(1, futures_util::future::join(holder, waiter));
    assert_eq!(
        *lock.lock().unwrap(),
        [
            "holder takes the lock",
            "holder releases it",
            "waiter takes it"
        ]
    );
}
