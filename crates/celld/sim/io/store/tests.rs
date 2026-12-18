//! Tests of the simulated store.

use super::*;
use crate::sim::moonpool::clock::WALL_EPOCH_MS;
use object_store::{PutMode, UpdateVersion};

fn put_mode(mode: PutMode) -> PutOptions {
    PutOptions {
        mode,
        ..Default::default()
    }
}

/// Create and update are compare-and-swap on the tag, the clock is the
/// simulation's, and a listing groups by `/`.
#[test]
fn the_store_swaps_on_tags_and_stamps_virtual_time() {
    let mut world = moonpool_sim::SimWorld::new();
    let store = SimStore::new(StoreFaults {
        latency_ms: 10..11,
        ..Default::default()
    });
    let client = store.client(WorldLink::new(world.downgrade(), "n0"));
    world.block_on(1, async move {
        let store = client;
        let key = Path::from("cells/a/own.json");
        let first = store
            .put_opts(&key, "1".into(), put_mode(PutMode::Create))
            .await
            .unwrap();
        let again = store
            .put_opts(&key, "2".into(), put_mode(PutMode::Create))
            .await;
        assert!(
            matches!(again, Err(object_store::Error::AlreadyExists { .. })),
            "{again:?}"
        );

        let stale = UpdateVersion {
            e_tag: Some("999".into()),
            version: None,
        };
        let lost = store
            .put_opts(&key, "3".into(), put_mode(PutMode::Update(stale)))
            .await;
        assert!(
            matches!(lost, Err(object_store::Error::Precondition { .. })),
            "{lost:?}"
        );

        let current = UpdateVersion {
            e_tag: first.e_tag.clone(),
            version: None,
        };
        let second = store
            .put_opts(&key, "4".into(), put_mode(PutMode::Update(current)))
            .await
            .unwrap();
        assert_ne!(second.e_tag, first.e_tag);

        let meta = store.head(&key).await.unwrap();
        // Two failed writes and two applied ones, 10 ms each, then half a
        // head: the store stamped the second applied write at 35 ms.
        assert_eq!(meta.last_modified.timestamp_millis(), WALL_EPOCH_MS + 35);
        assert_eq!(store.get(&key).await.unwrap().bytes().await.unwrap(), "4");

        store
            .put(&Path::from("cells/b/ltx/e1/x"), "x".into())
            .await
            .unwrap();
        let listed = store
            .list_with_delimiter(Some(&Path::from("cells")))
            .await
            .unwrap();
        let prefixes: Vec<String> = listed
            .common_prefixes
            .iter()
            .map(|p| p.to_string())
            .collect();
        assert_eq!(prefixes, ["cells/a", "cells/b"]);
    });
}

/// A partitioned node reaches nothing, and reaches the store again once
/// healed.
#[test]
fn a_partitioned_node_reaches_nothing() {
    let mut world = moonpool_sim::SimWorld::new();
    let store = SimStore::default();
    let client = store.client(WorldLink::new(world.downgrade(), "n0"));
    store.set_partitioned("n0", true);
    let cut = world.block_on(1, client.put(&Path::from("partitioned"), "x".into()));
    store.set_partitioned("n0", false);
    let healed = world.block_on(1, client.put(&Path::from("healed"), "x".into()));
    assert!(cut.is_err() && healed.is_ok());
    let mutations: Vec<(String, bool)> = store
        .mutations()
        .into_iter()
        .map(|mutation| (mutation.path, mutation.answered))
        .collect();
    assert_eq!(mutations, [("healed".into(), true)]);
}

/// On moonpool, a request takes world time and its faults are named
/// buggify sites: forced on, an unavailable request changes nothing and a
/// lost response changes the store all the same.
#[test]
fn a_world_link_request_takes_world_time_and_fails_at_named_sites() {
    let mut world = moonpool_sim::SimWorld::new();
    let store = SimStore::new(StoreFaults {
        latency_ms: 10..11,
        unavailable_per_mille: 1_000,
        lost_response_per_mille: 1_000,
        slow_per_mille: 0,
        hang_per_mille: 1_000,
    });
    let client = store.client(WorldLink::new(world.downgrade(), "n0"));
    moonpool_sim::buggify_init(1.0);
    moonpool_sim::set_activation("celld.store.slow", false);
    moonpool_sim::set_activation("celld.store.unavailable", true);
    moonpool_sim::set_activation("celld.store.lost-response", false);
    moonpool_sim::set_activation("celld.store.hang", false);
    let unavailable = world.block_on(1, client.put(&Path::from("a"), "x".into()));
    moonpool_sim::set_activation("celld.store.unavailable", false);
    moonpool_sim::set_activation("celld.store.lost-response", true);
    let lost = world.block_on(1, client.put(&Path::from("b"), "x".into()));
    moonpool_sim::set_activation("celld.store.lost-response", false);
    let answered = world.block_on(1, client.put(&Path::from("c"), "x".into()));
    // Half of the failed request, then two whole ones.
    assert_eq!(world.now(), std::time::Duration::from_millis(25));
    moonpool_sim::set_activation("celld.store.hang", true);
    let hung = world.block_on(1, client.put(&Path::from("d"), "x".into()));
    moonpool_sim::buggify_reset();
    assert!(unavailable.is_err() && lost.is_err() && answered.is_ok() && hung.is_err());
    // A hang outlasts the core's 15 s operation deadline.
    let hung_ms = world.now().as_millis() - 30;
    assert!((15_000..30_000).contains(&hung_ms), "hung {hung_ms} ms");
    let applied: Vec<(String, bool, i64)> = store
        .mutations()
        .into_iter()
        .map(|mutation| {
            (
                mutation.path,
                mutation.answered,
                mutation.at_ms - WALL_EPOCH_MS,
            )
        })
        .collect();
    assert_eq!(applied, [("b".into(), false, 10), ("c".into(), true, 20)]);
}

/// A first claim does not land over a lost owner record. The core claims
/// from an owner read that found neither a record nor LTX, and it may act
/// on that read long after it; by then another node may have claimed the
/// cell, shipped LTX, and lost the record (counterexample 8 of the shell
/// catalogue). The claim must be refused and leave the record missing.
#[test]
fn a_first_claim_does_not_land_over_a_lost_record() {
    let mut world = moonpool_sim::SimWorld::new();
    let store = SimStore::new(StoreFaults::default());
    let bucket = bucket(&store.client(WorldLink::new(world.downgrade(), "n0")), "");
    let ownership = crate::actor::Ownership::Bucket(std::sync::Arc::new(
        crate::ownership_store::BucketOwnership::new(
            bucket.clone(),
            bucket.clone(),
            "n0".into(),
            "generation".into(),
        ),
    ));
    let (outcome, record) = world.block_on(1, async move {
        // What another node's epoch left once its record was lost.
        bucket
            .put(
                "cells/do:c0/ltx/e1/0000/0000000000000001-0000000000000001.ltx",
                b"ltx".to_vec(),
            )
            .await
            .expect("the LTX lands");
        let outcome = ownership
            .cas_owner("do:c0", celld_logic::CasGuard::Absent, 1)
            .await;
        (
            outcome,
            bucket.get("cells/do:c0/own.json").await.expect("a read"),
        )
    });
    assert!(
        matches!(outcome, Ok(celld_logic::CasOutcome::Rejected)),
        "{outcome:?}"
    );
    assert!(record.is_none(), "the claim wrote a record over a lost one");
}
