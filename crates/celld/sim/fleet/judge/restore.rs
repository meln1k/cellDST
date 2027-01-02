//! The audits that restore every cell from the final bucket alone, once the
//! run is over.
//!
//! They run the shipped restore code over a copy of the final `SimStore`
//! objects in an `object_store` `InMemory` store, on a thread and a Tokio
//! runtime of their own, outside moonpool: nothing here draws from the
//! run's stream, so a run's trace does not depend on them.
//!
//! - **bucket-lost-ack** (watched): a restore of a cell from the bucket
//!   alone, of the chain production restores (`EpochChain::build` over
//!   every non-empty epoch, as `LtxRepl::epoch_chain` builds it), lacks a
//!   value a client saw acknowledged. Excused as `lost-write` is: a loss
//!   record its node declared after the ack, or an answer from a node the
//!   owner record did not name. Not judged with the `bundles` extra, where
//!   an acknowledged row can live only in its session's bundles.
//!   **bucket-unrestorable**: the chain does not build or restore, though
//!   a client saw a write to the cell acknowledged.
//! - **paged-diverged** (watched): the paged reader's page map over the
//!   restore plan (`build_page_map`, `PageMap::read_page`) serves a page,
//!   a page count or a page size other than the full restore of that plan.
//!   No excuses: both read the same objects.

use super::super::options::Mutation as Planted;
use super::super::CELLS;
use super::{Input, Judged};
use celld_ltx::client::epochs::EpochChain;
use celld_ltx::object_store::{memory::InMemory, path::Path, ObjectStore as _};
use celld_ltx::{ObjectStoreClient, ObjectStoreConfig, TXID};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// One cell's restore, as the audit thread saw it.
enum Outcome {
    /// The chain restored: the log the database holds, and what the paged
    /// reader disagreed on.
    Restored {
        log: Vec<String>,
        diverged: Vec<String>,
        from_earlier: bool,
    },
    Unrestorable(String),
}

/// Restore every cell of the final bucket and judge it against the ops,
/// with `check`'s excuses. Counts the cells restored and judged against
/// their acks (`bucket-restore-judged`), those of them whose LTX lost an
/// object to GC after an ack (`bucket-restore-after-gc`), and the plans
/// whose page map takes a page from an object before the last
/// (`paged-page-from-earlier-object`).
pub(super) fn audit(input: &Input<'_>, judged: &mut Judged) {
    let (store, ops, options) = (input.store, input.ops, input.options);
    let (declared, unowned) = (input.declared, input.unowned);
    let objects: Vec<(String, bytes::Bytes)> = (store.keys("cells/").into_iter())
        .filter(|key| key.contains("/ltx/e"))
        .filter_map(|key| Some((key.clone(), store.object(&key)?)))
        .collect();
    let drop_top = options.planted(Planted::PagedDropsTop);
    let outcomes = std::thread::scope(|scope| {
        scope
            .spawn(|| {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("an audit runtime")
                    .block_on(restore_all(objects, drop_top))
            })
            .join()
            .expect("the restore audit thread")
    });
    let deletes = store.mutations();
    for (cell, outcome) in outcomes {
        let acked: Vec<(&str, i64)> = (ops.iter().enumerate())
            .filter(|(_, op)| op.cell == cell && op.result.is_ok())
            .filter(|(index, _)| !unowned.contains(index))
            .filter(|(_, op)| {
                let node = op.served.as_ref().map(|(node, _)| node.as_str());
                !(declared.iter())
                    .any(|(leader, at_ms)| Some(leader.as_str()) == node && op.end_ms < *at_ms)
            })
            .filter_map(|(_, op)| Some((op.write.as_deref()?, op.end_ms)))
            .collect();
        match outcome {
            Outcome::Restored {
                log,
                diverged,
                from_earlier,
            } => {
                for finding in diverged {
                    judged.hit("paged-diverged", finding);
                }
                judged.add("paged-page-from-earlier-object", u64::from(from_earlier));
                if options.extras.bundles || acked.is_empty() {
                    continue;
                }
                judged.count("bucket-restore-judged");
                let first_ack = acked.iter().map(|(_, at)| *at).min().unwrap_or_default();
                let prefix = format!("cells/{cell}/ltx/");
                let after_gc = deletes.iter().any(|change| {
                    change.e_tag.is_none()
                        && change.path.starts_with(&prefix)
                        && change.at_ms > first_ack
                });
                judged.add("bucket-restore-after-gc", u64::from(after_gc));
                let held: BTreeSet<&str> = log.iter().map(String::as_str).collect();
                for (value, acked_ms) in &acked {
                    if !held.contains(value) {
                        judged.hit(
                            "bucket-lost-ack",
                            format!(
                                "{cell} acknowledged {value} at {acked_ms}, and a restore from \
                                 the final bucket lacks it ({} values restored)",
                                log.len()
                            ),
                        );
                    }
                }
            }
            Outcome::Unrestorable(error) => {
                if options.extras.bundles || acked.is_empty() {
                    continue;
                }
                judged.hit(
                    "bucket-unrestorable",
                    format!(
                        "{cell}, with {} acknowledged writes, does not restore from the final \
                         bucket: {error}",
                        acked.len()
                    ),
                );
            }
        }
    }
}

/// Restore each cell from `objects`, on the audit's own runtime.
async fn restore_all(
    objects: Vec<(String, bytes::Bytes)>,
    drop_top: bool,
) -> Vec<(&'static str, Outcome)> {
    let memory = Arc::new(InMemory::new());
    let mut epochs: BTreeMap<&str, BTreeSet<u64>> = BTreeMap::new();
    for (key, data) in objects {
        if let Some(cell) = CELLS
            .iter()
            .find(|cell| key.starts_with(&format!("cells/{cell}/")))
        {
            let epoch = key
                .split("/ltx/e")
                .nth(1)
                .and_then(|rest| rest.split('/').next());
            if let Some(epoch) = epoch.and_then(|epoch| epoch.parse().ok()) {
                epochs.entry(cell).or_default().insert(epoch);
            }
        }
        memory
            .put(&Path::from(key), data.into())
            .await
            .expect("an in-memory put");
    }
    let dir = tempfile::tempdir().expect("an audit directory");
    let mut outcomes = Vec::new();
    for (cell, epochs) in epochs {
        let output = dir.path().join(format!("{}.db", cell.replace(':', "_")));
        let outcome = restore_cell(&memory, cell, epochs, &output, drop_top).await;
        outcomes.push((cell, outcome.unwrap_or_else(Outcome::Unrestorable)));
    }
    for cell in CELLS {
        if !outcomes.iter().any(|(of, _)| of == &cell) {
            outcomes.push((cell, Outcome::Unrestorable("it has no LTX".into())));
        }
    }
    outcomes
}

/// Restore `cell` from its non-empty `epochs` into `output`, read its log,
/// and compare the paged reader with the full restore.
async fn restore_cell(
    memory: &Arc<InMemory>,
    cell: &str,
    epochs: BTreeSet<u64>,
    output: &std::path::Path,
    drop_top: bool,
) -> Result<Outcome, String> {
    let clients = (epochs.into_iter())
        .map(|epoch| {
            let config = ObjectStoreConfig {
                bucket: "sim".into(),
                path: format!("cells/{cell}/ltx/e{epoch}"),
                ..Default::default()
            };
            (epoch, ObjectStoreClient::with_store(config, memory.clone()))
        })
        .collect();
    let chain = EpochChain::build(clients)
        .await
        .map_err(|error| format!("the epoch chain: {error}"))?;
    let plan = celld_ltx::replica::calc_restore_plan(&chain, TXID(0))
        .await
        .map_err(|error| format!("the restore plan: {error}"))?;
    celld_ltx::replica::restore_with_host_and_download_slots(
        &chain,
        output,
        TXID(0),
        celld_ltx::LtxHost::default(),
        Arc::new(tokio::sync::Semaphore::new(4)),
    )
    .await
    .map_err(|error| format!("the restore: {error}"))?;
    #[allow(clippy::disallowed_methods)]
    let image = std::fs::read(output).map_err(|error| format!("read the restore: {error}"))?;
    let log = read_log(output)?;
    // The paged reader over the same plan.
    let mut diverged = Vec::new();
    let mut map = celld_ltx::paged::build_page_map(&chain, &plan)
        .await
        .map_err(|error| format!("the page map: {error}"))?;
    if drop_top {
        map.pages.remove(&map.commit);
    }
    let page_size = map.page_size as usize;
    let header_page_size = image
        .get(16..18)
        .map(|size| match u16::from_be_bytes([size[0], size[1]]) {
            1 => 65_536,
            size => usize::from(size),
        })
        .unwrap_or_default();
    if page_size == 0 || header_page_size != page_size || image.len() % page_size != 0 {
        diverged.push(format!(
            "{cell}'s page map has page size {page_size}, the full restore \
             {header_page_size} over {} bytes",
            image.len()
        ));
        return Ok(Outcome::Restored {
            log,
            diverged,
            from_earlier: false,
        });
    }
    let pages = (image.len() / page_size) as u32;
    if pages != map.commit {
        diverged.push(format!(
            "{cell}'s page map commits {} pages, the full restore {pages}",
            map.commit
        ));
    }
    let last = plan.last();
    let from_earlier = (map.pages.values()).any(|locator| Some(&locator.info) != last);
    for pgno in 1..=map.commit.min(pages) {
        let full = &image[(pgno as usize - 1) * page_size..pgno as usize * page_size];
        let paged = map
            .read_page(&chain, pgno)
            .await
            .map_err(|error| format!("the paged read of page {pgno}: {error}"))?;
        let same = match &paged {
            Some(paged) => paged.as_slice() == full,
            None => full.iter().all(|byte| *byte == 0),
        };
        if !same {
            diverged.push(format!(
                "{cell} page {pgno} of {pages} differs: the paged reader serves {}, the \
                 full restore {} bytes",
                paged.map_or("nothing".to_string(), |page| format!(
                    "{} bytes",
                    page.len()
                )),
                full.len()
            ));
        }
    }
    Ok(Outcome::Restored {
        log,
        diverged,
        from_earlier,
    })
}

/// The scripted host's append log (`sim_log`) in a restored database.
fn read_log(path: &std::path::Path) -> Result<Vec<String>, String> {
    let connection = rusqlite::Connection::open(path)
        .map_err(|error| format!("open the restored database: {error}"))?;
    let has_log = connection
        .query_row(
            "SELECT count(*) FROM sqlite_master WHERE name = 'sim_log'",
            [],
            |row| row.get::<_, i64>(0),
        )
        .map_err(|error| format!("read the restored schema: {error}"))?;
    if has_log == 0 {
        return Ok(Vec::new());
    }
    let mut statement = connection
        .prepare("SELECT v FROM sim_log ORDER BY rowid")
        .map_err(|error| format!("read the restored log: {error}"))?;
    let rows = statement
        .query_map([], |row| row.get::<_, String>(0))
        .and_then(|rows| rows.collect::<Result<Vec<_>, _>>())
        .map_err(|error| format!("read the restored log: {error}"));
    rows
}
