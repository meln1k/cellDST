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
        hang_per_mille: 0,
        duplicate_late: false,
    });
    let client = store.client(WorldLink::new(world.downgrade(), "n0"));
    moonpool_sim::buggify_init(1.0);
    moonpool_sim::set_activation("celld.store.slow", false);
    moonpool_sim::set_activation("celld.store.unavailable", true);
    moonpool_sim::set_activation("celld.store.lost-response", false);
    let unavailable = world.block_on(1, client.put(&Path::from("a"), "x".into()));
    moonpool_sim::set_activation("celld.store.unavailable", false);
    moonpool_sim::set_activation("celld.store.lost-response", true);
    let lost = world.block_on(1, client.put(&Path::from("b"), "x".into()));
    moonpool_sim::set_activation("celld.store.lost-response", false);
    let answered = world.block_on(1, client.put(&Path::from("c"), "x".into()));
    moonpool_sim::buggify_reset();
    assert!(unavailable.is_err() && lost.is_err() && answered.is_ok());
    // Half of the failed request, then two whole ones.
    assert_eq!(world.now(), std::time::Duration::from_millis(25));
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

/// A stalled endpoint, as production's client meets it: a retried request
/// answers late, or fails before or after the store applied it, each after
/// the 30 s budget at most; a conditional write is never retried, so it
/// fails once its 15 s attempt times out, applied or not. Each outcome's
/// time and effect on the store must agree.
#[test]
fn a_stalled_request_answers_late_or_fails_applied_or_not() {
    let mut world = moonpool_sim::SimWorld::new();
    let store = SimStore::new(StoreFaults {
        latency_ms: 10..11,
        hang_per_mille: 1_000,
        ..Default::default()
    });
    let client = store.client(WorldLink::new(world.downgrade(), "n0"));
    moonpool_sim::buggify_init(1.0);
    moonpool_sim::set_activation("celld.store.hang", true);
    let mut seen = BTreeSet::new();
    for (i, conditional) in (0..80).map(|i| (i, i % 2 == 1)) {
        let key = Path::from(format!("k{i}"));
        let start = world.now().as_millis();
        let result = world.block_on(1, async {
            match conditional {
                true => {
                    client
                        .put_opts(&key, "x".into(), put_mode(PutMode::Create))
                        .await
                }
                false => client.put(&key, "x".into()).await,
            }
        });
        let took = world.now().as_millis() - start;
        let applied = store
            .mutations()
            .into_iter()
            .find(|m| m.path == key.as_ref());
        let outcome = match (&result, &applied) {
            (Ok(_), Some(m)) if m.answered && (15_010..30_010).contains(&took) => "late",
            (Err(_), None) if took == 5 + if conditional { 15_000 } else { 30_000 } => "unapplied",
            (Err(_), Some(m))
                if !m.answered && took == 10 + if conditional { 15_000 } else { 30_000 } =>
            {
                "applied"
            }
            _ => panic!("request {i}: {result:?} after {took} ms, applied {applied:?}"),
        };
        assert!(
            !(conditional && outcome == "late"),
            "a conditional write was retried"
        );
        seen.insert((conditional, outcome));
    }
    moonpool_sim::buggify_reset();
    let all: BTreeSet<_> = [
        (false, "late"),
        (false, "unapplied"),
        (false, "applied"),
        (true, "unapplied"),
        (true, "applied"),
    ]
    .into();
    assert_eq!(seen, all);
}

/// A paginated listing serves the keys under a raw prefix in key order, at
/// most `LIST_PAGE_KEYS` a page, and its opaque token resumes after the
/// page's last key until no token comes back.
#[test]
fn a_paginated_listing_pages_through_every_key_once() {
    use object_store::list::{PaginatedListOptions, PaginatedListStore as _};
    let mut world = moonpool_sim::SimWorld::new();
    let store = SimStore::default();
    let client = store.client(WorldLink::new(world.downgrade(), "n0"));
    let keys: Vec<String> = (0..8).map(|i| format!("wake/entries/1/c/{i}")).collect();
    for key in keys.iter().chain([&"wake/retired/c.json".to_string()]) {
        store.outside_put(key, "x".into(), WALL_EPOCH_MS);
    }
    let pages = world.block_on(1, async move {
        let mut pages = Vec::new();
        let mut token = None;
        loop {
            let options = PaginatedListOptions {
                max_keys: Some(128),
                page_token: token,
                ..Default::default()
            };
            let page = client
                .list_paginated(Some("wake/entries/"), options)
                .await
                .unwrap();
            pages.push(
                (page.result.objects.iter())
                    .map(|object| object.location.to_string())
                    .collect::<Vec<_>>(),
            );
            token = page.page_token;
            if token.is_none() {
                return pages;
            }
        }
    });
    assert!(pages.iter().all(|page| page.len() <= LIST_PAGE_KEYS));
    assert_eq!(pages.len(), keys.len().div_ceil(LIST_PAGE_KEYS));
    assert_eq!(pages.concat(), keys);
}
