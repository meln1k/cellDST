use super::*;
use crate::ltx_repl::{LtxRepl, Shipper};
use std::sync::atomic::{AtomicBool, AtomicU64};

/// Only the network scheduler is replaced. Appends, seals, disk restart,
/// tail codecs, ack-all decisions, recovery and SQLite restore are real.
struct Transport {
    followers: Mutex<BTreeMap<String, Arc<FollowerStore>>>,
    hold: AtomicBool,
    entered: tokio::sync::Semaphore,
    release: tokio::sync::Semaphore,
}

impl LogTransport for Transport {
    fn post<'a>(
        &'a self,
        node: &'a str,
        _addr: &'a str,
        path: &'a str,
        body: Vec<u8>,
        _deadline: Option<std::time::Duration>,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = anyhow::Result<bytes::Bytes>> + Send + 'a>,
    > {
        Box::pin(async move {
            let bytes = match path {
                "/peer/log/append" => {
                    let request = decode_append(&body)?;
                    if request.entries.iter().any(|entry| entry.seq > 1)
                        && self.hold.load(Ordering::SeqCst)
                    {
                        self.entered.add_permits(1);
                        self.release.acquire().await?.forget();
                    }
                    let follower = self.followers.lock().unwrap()[node].clone();
                    serde_json::to_vec(&follower.append(request).await)?
                }
                "/peer/log/seal" => {
                    let follower = self.followers.lock().unwrap()[node].clone();
                    serde_json::to_vec(&follower.seal(&serde_json::from_slice(&body)?).await?)?
                }
                "/peer/log/tail" => {
                    let follower = self.followers.lock().unwrap()[node].clone();
                    let request: TailWireReq = serde_json::from_slice(&body)?;
                    request.encode_response(&follower.tail(&request.request).await?)?
                }
                _ => anyhow::bail!("unexpected log route {path}"),
            };
            Ok(bytes.into())
        })
    }
}

#[test]
fn fleet_proof_survives_recovery_and_a_delayed_append_cannot_cross_the_seal() {
    crate::asyncrt::test_runtime().block_on(async {
        for append_before_seal in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let bucket_path = root.path().join("bucket.sqlite");
            let bucket = Arc::new(Bucket::open_dev(&bucket_path).unwrap());
            bucket.put("nodes/old.json", serde_json::to_vec(&serde_json::json!({
                "node": "old", "expires_ms": 0, "ownership_index_generation": "g1",
                "log": { "state": "open", "epoch": 7, "ensemble": ["f1", "f2"],
                    "tiered": 0, "active": true }
            })).unwrap()).await.unwrap();
            let transport = Arc::new(Transport {
                followers: Mutex::new(BTreeMap::new()),
                hold: AtomicBool::new(!append_before_seal),
                entered: tokio::sync::Semaphore::new(0),
                release: tokio::sync::Semaphore::new(0),
            });
            for member in ["f1", "f2"] {
                bucket.put(&format!("nodes/{member}.json"), serde_json::to_vec(&serde_json::json!({
                    "node": member, "expires_ms": u64::MAX / 2, "addr": member,
                    "ownership_index_generation": "follower-generation"
                })).unwrap()).await.unwrap();
                transport.followers.lock().unwrap().insert(member.into(), Arc::new(
                    FollowerStore::new(&root.path().join(member), Some(bucket.clone()), member)
                ));
            }
            let own_log = |node: &str| Arc::new(OwnLog {
                ownership: Arc::new(crate::ownership_store::BucketOwnership::new(
                    (*bucket).clone(), (*bucket).clone(), node.into(), String::new(),
                )),
                nudge: Box::new(|| {}),
                write_lock: tokio::sync::Mutex::new(()),
            });
            let ltx = Arc::new(LtxRepl::start(
                &root.path().join("successor"), crate::bucket::StorageBackend::Local,
                bucket_path.display().to_string(), String::new(), None, "test".into(), None, "next",
            ).unwrap());
            let tasks = ltx.take_task_owner();
            let manager = NodeLogManager::new(
                "next/g2", bucket.clone(), own_log("next"), ltx.clone(), transport.clone(),
                celld_logic::log_evict::EvictionPolicy::default(),
            );
            let record = read_record(&bucket, "old/g1").await.unwrap().unwrap().record;
            let members: Vec<_> = ["f1", "f2"].into_iter().map(|node| Member {
                node: node.into(), addr: node.into(),
            }).collect();
            let mut lanes = Vec::new();
            let mut workers = Vec::new();
            for member in &members {
                let (send, receive) = tokio::sync::mpsc::unbounded_channel();
                workers.push(crate::asyncrt::spawn(member_lane(
                    member.clone(), transport.clone(), manager.policy.clone(), manager.health.clone(),
                    LaneTuning { hedge: HedgeMode::Fixed(0), stream: None, stream_transport: false },
                    receive, manager.task_stop.clone(),
                )));
                lanes.push(send);
            }
            // The fixture starts AFTER activation: the real authoritative
            // record above already carries active=true. It does not replace
            // the lease writer or claim to test first-activation publication.
            let shipper = FleetShipper {
                node: "old/g1".into(), transport: transport.clone(),
                live_log: Arc::new(LiveLogTransitions::new(own_log("old"))), record,
                activated: Arc::new(AtomicBool::new(true)), epoch: 7, members, lanes, pipeline: 1,
                seq: AtomicU64::new(0), degraded: Arc::new(AtomicBool::new(false)),
                outstanding: Arc::new(AtomicU64::new(0)), policy: manager.policy.clone(), stream: None,
            };
            let database = root.path().join("source.sqlite");
            let connection = rusqlite::Connection::open(&database).unwrap();
            connection.execute_batch("PRAGMA page_size=4096; CREATE TABLE items(name TEXT PRIMARY KEY, value INTEGER); INSERT INTO items VALUES ('first',17);").unwrap();
            let entry = |txid| {
                let image = crate::asyncrt::fs().read(&database).unwrap();
                let pages: Vec<_> = image.as_chunks::<4096>().0.iter().enumerate()
                    .map(|(i, page)| (i as u32 + 1, page.to_vec())).collect();
                let header = celld_ltx::ltx::Header {
                    version: celld_ltx::ltx::VERSION, flags: celld_ltx::ltx::HEADER_FLAG_NO_CHECKSUM,
                    page_size: 4096, commit: pages.len() as u32,
                    min_txid: celld_ltx::TXID(txid), max_txid: celld_ltx::TXID(txid),
                    ..Default::default()
                };
                ShipEntry { cell: "c".into(), epoch: 3, txid,
                    bytes: celld_ltx::ltx::encode_file(&header, &pages, 0).unwrap() }
            };
            assert_eq!(shipper.ship(vec![entry(1)], 0).await.last_seq(), Some(1));
            assert!(bucket.list("cells/c/ltx/").await.unwrap().is_empty(), "fleet proof must not rely on a bucket copy");
            connection.execute("INSERT INTO items VALUES ('second',29)", []).unwrap();
            let pending = shipper.ship(vec![entry(2)], 0);
            let expected = if append_before_seal {
                assert_eq!(pending.await.last_seq(), Some(2));
                manager.recover("old/g1").await.unwrap();
                vec![("first".to_string(), 17), ("second".to_string(), 29)]
            } else {
                transport.entered.acquire_many(2).await.unwrap().forget();
                manager.recover("old/g1").await.unwrap();
                // Restart both disks before releasing the old owner's
                // queued append: a persisted seal, not process memory,
                // must prevent a second fleet proof.
                for member in ["f1", "f2"] {
                    transport.followers.lock().unwrap().insert(member.into(), Arc::new(
                        FollowerStore::new(&root.path().join(member), Some(bucket.clone()), member)
                    ));
                }
                transport.hold.store(false, Ordering::SeqCst);
                transport.release.add_permits(2);
                assert_eq!(pending.await.last_seq(), None);
                vec![("first".to_string(), 17)]
            };
            assert_eq!(read_record(&bucket, "old/g1").await.unwrap().unwrap().record.state, LogState::Sealed);
            let owner = &manager.ownership;
            assert_eq!(owner.cas_owner("c", celld_logic::CasGuard::Absent, 4).await.unwrap(), celld_logic::CasOutcome::Applied);
            let restored = ltx.activate(crate::replication::ActivationOptions {
                cell: "c", epoch: 4, fresh: false, took_over: true, resume_local: false,
                prior: Some("old/g1".into()),
            }).await.unwrap();
            assert!(restored.restored);
            assert!(restored.vfs.is_none());
            let restored = rusqlite::Connection::open(&restored.path).unwrap();
            let actual: Vec<(String,i64)> = restored.prepare("SELECT name,value FROM items ORDER BY name").unwrap()
                .query_map([], |row| Ok((row.get(0)?,row.get(1)?))).unwrap().collect::<Result<_,_>>().unwrap();
            assert_eq!(actual, expected);
            drop(restored);
            ltx.release("c", 4).await.unwrap();
            manager.task_stop.request_stop();
            for worker in workers { worker.await.unwrap(); }
            tasks.request_stop();
            tasks.join().await;
        }
    });
}

/// Serves one follower's tail, or fails as an unreachable peer does.
struct TailOnly(Mutex<Option<Arc<FollowerStore>>>);

impl LogTransport for TailOnly {
    fn post<'a>(
        &'a self,
        _node: &'a str,
        _addr: &'a str,
        path: &'a str,
        body: Vec<u8>,
        _deadline: Option<std::time::Duration>,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = anyhow::Result<bytes::Bytes>> + Send + 'a>,
    > {
        Box::pin(async move {
            anyhow::ensure!(path == "/peer/log/tail", "unexpected log route {path}");
            let follower = self.0.lock().unwrap().clone();
            let follower = follower.ok_or_else(|| anyhow!("peer is unreachable"))?;
            let request: TailWireReq = serde_json::from_slice(&body)?;
            Ok(request
                .encode_response(&follower.tail(&request.request).await?)?
                .into())
        })
    }
}

/// A live session's only follower lost its disk: it answers with no
/// fragment of the log epoch that may have fleet acks. The fold must fail
/// while that answer can still change (the member does not answer, or a
/// round is still out at that epoch), and declare the loss, once, when it
/// cannot, rather than fail every activation of the cell forever. An active
/// shipper with no round out never resends what the member lost, so the
/// fold degrades it and declares: the cell may be the session's only
/// writer, and no later frame would degrade it.
#[test]
fn a_fold_declares_a_loss_only_when_every_answer_is_final() {
    crate::asyncrt::test_runtime().block_on(async {
        let root = tempfile::tempdir().unwrap();
        let bucket_path = root.path().join("bucket.sqlite");
        let bucket = Arc::new(Bucket::open_dev(&bucket_path).unwrap());
        bucket.put("nodes/n0.json", serde_json::to_vec(&serde_json::json!({
            "node": "n0", "expires_ms": u64::MAX / 2, "addr": "n0", "ownership_index_generation": "g1",
            "log": { "state": "open", "epoch": 1, "ensemble": ["f1"], "tiered": 0, "active": true }
        })).unwrap()).await.unwrap();
        bucket.put("nodes/f1.json", serde_json::to_vec(&serde_json::json!({
            "node": "f1", "expires_ms": u64::MAX / 2, "addr": "f1",
            "ownership_index_generation": "follower-generation"
        })).unwrap()).await.unwrap();
        let transport = Arc::new(TailOnly(Mutex::new(None)));
        let own_log = Arc::new(OwnLog {
            ownership: Arc::new(crate::ownership_store::BucketOwnership::new(
                (*bucket).clone(), (*bucket).clone(), "n0".into(), String::new(),
            )),
            nudge: Box::new(|| {}),
            write_lock: tokio::sync::Mutex::new(()),
        });
        let ltx = Arc::new(LtxRepl::start(
            &root.path().join("n0"), crate::bucket::StorageBackend::Local,
            bucket_path.display().to_string(), String::new(), None, "test".into(), None, "n0",
        ).unwrap());
        let tasks = ltx.take_task_owner();
        let manager = NodeLogManager::new(
            "n0/g1", bucket.clone(), own_log.clone(), ltx.clone(), transport.clone(),
            celld_logic::log_evict::EvictionPolicy::default(),
        );
        let record = read_record(&bucket, "n0/g1").await.unwrap().unwrap().record;
        let degraded = Arc::new(AtomicBool::new(false));
        let outstanding = Arc::new(AtomicU64::new(0));
        *manager.inner.lock().unwrap() = Some(Arc::new(FleetShipper {
            node: "n0/g1".into(), transport: transport.clone(),
            live_log: Arc::new(LiveLogTransitions::new(own_log)), record,
            activated: Arc::new(AtomicBool::new(true)), epoch: 1, members: Vec::new(),
            lanes: Vec::new(), pipeline: 1, seq: AtomicU64::new(0), degraded: degraded.clone(),
            outstanding: outstanding.clone(), policy: manager.policy.clone(), stream: None,
        }));
        let loss = "log/n0/g1.e1.loss.json";

        // The member does not answer, and the shipper is degraded: the
        // member's disk may still hold the epoch.
        degraded.store(true, Ordering::SeqCst);
        let error = manager.fold_cell("c").await.unwrap_err();
        assert!(error.to_string().contains("no complete follower tail"), "{error:#}");
        assert!(bucket.get(loss).await.unwrap().is_none());

        // The member answers with an empty disk, but a round is still out
        // at the record's epoch, so the member may yet receive it.
        *transport.0.lock().unwrap() =
            Some(Arc::new(FollowerStore::new(&root.path().join("f1"), Some(bucket.clone()), "f1")));
        degraded.store(false, Ordering::SeqCst);
        outstanding.store(1, Ordering::SeqCst);
        let error = manager.fold_cell("c").await.unwrap_err();
        assert!(error.to_string().contains("no complete follower tail"), "{error:#}");
        assert!(bucket.get(loss).await.unwrap().is_none());
        assert!(!degraded.load(Ordering::SeqCst));

        // Every member answered and no round is out: the active shipper
        // will never resend the lost rows, so the fold degrades it.
        outstanding.store(0, Ordering::SeqCst);
        manager.fold_cell("c").await.unwrap();
        assert!(degraded.load(Ordering::SeqCst), "the fold left the shipper active");
        let (first, _) = bucket.get(loss).await.unwrap().expect("the fold declared a loss");
        let declared: serde_json::Value = serde_json::from_slice(&first).unwrap();
        assert_eq!(
            (declared["leader"].as_str(), declared["epoch"].as_u64(), declared["cause"].as_str()),
            (Some("n0/g1"), Some(1), Some("fold"))
        );
        // A later fold of the same epoch succeeds and keeps the first record.
        manager.fold_cell("c").await.unwrap();
        assert_eq!(bucket.get(loss).await.unwrap().unwrap().0, first);

        manager.task_stop.request_stop();
        tasks.request_stop();
        tasks.join().await;
    });
}

/// A restore applies an epoch's transactions as one unbroken chain, so a
/// recovery uploads only the gathered rows that continue the bucket's chain
/// (finding them from the bucket, not from what this node remembers), and
/// discards rows past a hole only under a loss its session recorded.
#[test]
fn recovery_uploads_only_rows_that_continue_the_chain() {
    crate::asyncrt::test_runtime().block_on(async {
        let root = tempfile::tempdir().unwrap();
        let bucket_path = root.path().join("bucket.sqlite");
        let bucket = Arc::new(Bucket::open_dev(&bucket_path).unwrap());
        let ltx = Arc::new(
            LtxRepl::start(
                &root.path().join("n0"),
                crate::bucket::StorageBackend::Local,
                bucket_path.display().to_string(),
                String::new(),
                None,
                "test".into(),
                None,
                "n0",
            )
            .unwrap(),
        );
        let tasks = ltx.take_task_owner();
        let manager = NodeLogManager::new(
            "n0/g1",
            bucket.clone(),
            Arc::new(OwnLog {
                ownership: Arc::new(crate::ownership_store::BucketOwnership::new(
                    (*bucket).clone(),
                    (*bucket).clone(),
                    "n0".into(),
                    String::new(),
                )),
                nudge: Box::new(|| {}),
                write_lock: tokio::sync::Mutex::new(()),
            }),
            ltx.clone(),
            Arc::new(TailOnly(Mutex::new(None))),
            celld_logic::log_evict::EvictionPolicy::default(),
        );
        let row = |min: u64, max: u64| {
            celld_ltx::ltx::Header {
                min_txid: celld_ltx::TXID(min),
                max_txid: celld_ltx::TXID(max),
                ..Default::default()
            }
            .marshal()
            .to_vec()
        };
        let file = |cell: &str, min: u64, max: u64| {
            format!("cells/{cell}/ltx/e1/0000/{min:016x}-{max:016x}.ltx")
        };
        // Uploaded through this node, which then remembers the coverage.
        let uploaded = |cell: &'static str, min: u64, max: u64| {
            let (ltx, bytes) = (ltx.clone(), row(min, max));
            async move {
                ltx.upload_raw_l0(cell, 1, "n0", min, max, &bytes)
                    .await
                    .unwrap()
            }
        };
        // Written by another node: this one does not know of it.
        let foreign = |cell: &str, min: u64, max: u64| {
            let (bucket, key, bytes) = (bucket.clone(), file(cell, min, max), row(min, max));
            async move { bucket.put(&key, bytes).await.unwrap() }
        };
        let gathered = |cell: &str, txids: &[u64]| -> BTreeMap<(String, u64, u64), Vec<u8>> {
            (txids.iter())
                .map(|&txid| ((cell.to_string(), 1, txid), row(txid, txid)))
                .collect()
        };
        let files = |cell: &str| {
            let bucket = bucket.clone();
            let prefix = format!("cells/{cell}/ltx/e1/");
            async move {
                let mut keys: Vec<String> = (bucket.list(&prefix).await.unwrap().into_iter())
                    .map(|meta| meta.location.to_string())
                    .collect();
                keys.sort();
                keys
            }
        };

        // Another node uploaded 3-4, so 5 and 6 continue the chain even
        // though this node remembers it only through 2.
        uploaded("a", 1, 2).await;
        foreign("a", 3, 4).await;
        let count = manager
            .upload_gathered(gathered("a", &[5, 6]), None)
            .await
            .unwrap();
        assert_eq!(count, 2);
        assert_eq!(
            files("a").await,
            [
                file("a", 1, 2),
                file("a", 3, 4),
                file("a", 5, 5),
                file("a", 6, 6)
            ]
        );

        // The bucket holds an orphan past its own hole: 3 and 4 fill the
        // hole, and are not covered by the orphan's higher txids.
        foreign("b", 1, 2).await;
        foreign("b", 5, 6).await;
        let count = manager
            .upload_gathered(gathered("b", &[3, 4]), None)
            .await
            .unwrap();
        assert_eq!(count, 2);
        assert_eq!(
            files("b").await,
            [
                file("b", 1, 2),
                file("b", 3, 3),
                file("b", 4, 4),
                file("b", 5, 6)
            ]
        );

        // A hole the session recorded no loss for: nothing is uploaded or
        // discarded, and the pass fails.
        uploaded("c", 1, 2).await;
        let error = manager
            .upload_gathered(gathered("c", &[3, 5, 6]), None)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("recorded no loss"), "{error:#}");
        assert_eq!(files("c").await, [file("c", 1, 2)]);

        // Under a recorded loss, the rows past the hole are discarded, and
        // the chain runs through the last row kept, not the last gathered.
        bucket
            .put("log/n0/g1.e1.loss.json", b"{}".to_vec())
            .await
            .unwrap();
        let chain = ltx
            .chain_rows("c", 1, vec![(3, row(3, 3)), (5, row(5, 5))])
            .await
            .unwrap();
        assert_eq!(chain.through, 3);
        let count = manager
            .upload_gathered(gathered("c", &[3, 5, 6]), None)
            .await
            .unwrap();
        assert_eq!(count, 1);
        assert_eq!(files("c").await, [file("c", 1, 2), file("c", 3, 3)]);

        // A recovery's progress record learns only what the bucket holds:
        // after the cut it covers the dead session's cell through 3, so a
        // later pass that gathers the missing 4 fills the hole.
        let dead = "n2/g9";
        bucket
            .put("log/n2/g9.e1.loss.json", b"{}".to_vec())
            .await
            .unwrap();
        uploaded("d", 1, 2).await;
        let mut beat = ClaimBeat::new();
        let mut progress = recovery_progress::Progress::load(&manager, dead, &mut beat)
            .await
            .unwrap();
        let claim = Some((dead, &mut beat, &mut progress));
        manager
            .upload_gathered(gathered("d", &[3, 5, 6]), claim)
            .await
            .unwrap();
        assert_eq!(progress.through("d", 1), Some(3));
        let claim = Some((dead, &mut beat, &mut progress));
        let count = manager
            .upload_gathered(gathered("d", &[4, 5, 6]), claim)
            .await
            .unwrap();
        assert_eq!(count, 3);
        assert_eq!(progress.through("d", 1), Some(6));

        manager.task_stop.request_stop();
        tasks.request_stop();
        tasks.join().await;
    });
}

/// A recovery counts a member gone only on the refusal of a request signed
/// for another node. A replay is a 409 too, and proves nothing about the
/// member: counting it would seal away rows its disk still holds.
#[test]
fn only_a_wrong_target_refusal_proves_a_member_gone() {
    use crate::peer_auth::VerifyError;
    let stale_owner = |status, headers: &axum::http::HeaderMap| {
        let error = check_peer_answer("member", status, headers).unwrap_err();
        error.downcast_ref::<PeerHttpError>().unwrap().stale_owner
    };
    for error in [
        VerifyError::Unauthorized,
        VerifyError::WrongTarget,
        VerifyError::IncompatibleVersion,
        VerifyError::Replay,
        VerifyError::ReplayCapacity,
    ] {
        let answer = crate::peer_routes::refusal(&error);
        assert_eq!(
            stale_owner(answer.status, &answer.headers()),
            matches!(error, VerifyError::WrongTarget),
            "{error:?}"
        );
    }
    // The mark on any other status is not that refusal.
    let marked = crate::peer_routes::refusal(&VerifyError::WrongTarget).headers();
    assert!(!stale_owner(
        reqwest::StatusCode::SERVICE_UNAVAILABLE,
        &marked
    ));
}
