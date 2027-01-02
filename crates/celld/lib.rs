// Copyright 2026 Deno Land Inc. Apache-2.0 license.

#![warn(clippy::disallowed_methods, clippy::disallowed_types)]

//! Effect adapters for the clean-sheet core.
//!
//! The executable owns one serial actor which is the only caller of
//! `celld_logic::on_event`. Adapter futures never borrow core state; they send
//! versioned completion events back through its mailbox.

mod tokio_select;
#[doc(hidden)]
pub use tokio_select::__asyncrt_select_support;

pub mod accept_backoff;
pub mod actor;
pub mod assets;
pub mod asyncrt;
pub mod bucket;
pub mod cell_cli;
pub mod cell_dispatch;
mod cell_host;
pub mod cell_runtime;
pub mod clean_reload;
pub mod cli_options;
pub mod cli_output;
pub mod container;
pub mod control_plane;
pub mod core_audit;
pub mod d1_cli;
pub mod dead_node_gc;
pub mod deploy;
pub mod dev;
#[cfg(celld_internal_tests)]
pub(crate) mod disk_bridge;
pub mod docker;
pub mod drain_token;
pub mod engine_api;
pub mod env_vars;
pub(crate) mod facet_streams;
pub(crate) mod fetch_limits;
pub mod fleet;
pub mod generation;
pub mod host_channels;
pub mod host_services;
pub mod http_streams;
pub mod js;
pub mod kv_blob;
pub mod kv_cli;
pub(crate) mod local_store;
pub mod ltx_repl;
pub mod ltx_replication;
pub mod machine;
pub mod memory;
pub mod node_boot;
#[cfg(celld_internal_tests)]
pub mod node_disk;
pub mod node_log;
pub(crate) mod opaque_id;
pub(crate) mod operator_cell;
#[doc(hidden)]
pub mod otlp;
pub mod ownership_store;
pub mod peer_auth;
pub mod peer_probe;
pub mod peer_routes;
mod plant;
pub mod pool;
pub mod protocol;
pub(crate) mod queue_batching;
pub mod queue_cli;
pub mod queue_policy;
pub mod r2_cli;
pub(crate) mod r2_store;
pub mod replication;
pub mod runtime;
pub mod shutdown_drain;
pub mod startup;
pub mod storage;
pub mod telemetry;
pub mod wake;
pub mod wake_entry;
pub mod wake_format;
pub mod ws_client;
pub mod ws_registry;

/// The system DST's simulated world: `sim.rs` describes it.
#[cfg(celld_internal_tests)]
#[doc(hidden)]
pub mod sim;

/// Completion token for a resident-isolate reservation made by the decision
/// core. Dropping the queued/running job reports that the cell is idle again;
/// the token contains no selection or lifecycle policy of its own.
pub struct CellActivityGuard {
    finish: Option<Box<dyn FnOnce() + Send>>,
}

impl CellActivityGuard {
    pub fn new(finish: impl FnOnce() + Send + 'static) -> Self {
        Self {
            finish: Some(Box::new(finish)),
        }
    }
}

impl Drop for CellActivityGuard {
    fn drop(&mut self) {
        if let Some(finish) = self.finish.take() {
            finish();
        }
    }
}

/// A stateless entrypoint selected for one fetch request.
#[derive(Clone, Debug, PartialEq)]
pub struct WorkerFetchEntrypoint {
    pub name: String,
    /// The caller's `ctx.props` as V8 structured-clone bytes. An empty vector
    /// represents an omitted or `undefined` props value.
    pub props: Vec<u8>,
}

/// Resource limits selected by a Worker Loader stub for one invocation.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkerInvocationLimits {
    pub cpu_ms: Option<u32>,
    pub sub_requests: Option<u32>,
}

/// One operation on a Worker entrypoint. A property read has no arguments,
/// while a call owns its complete receiver path and structured-clone payload.
pub enum WorkerRpcOperation {
    Get { path: Vec<String> },
    Call { path: Vec<String>, args: Vec<u8> },
}

pub enum WorkerJob {
    Fetch {
        queued_at: std::time::Instant,
        /// An entrypoint dispatcher target, or the direct default export when
        /// absent.
        entrypoint: Option<WorkerFetchEntrypoint>,
        invocation_limits: Option<WorkerInvocationLimits>,
        url: String,
        method: String,
        body: js::RequestBody,
        headers: Vec<(String, String)>,
        request_id: Option<js::RequestId>,
        /// Receives one completed invocation report for Dynamic Worker tails.
        /// Ordinary fetches leave this empty.
        tail_report: Option<tokio::sync::oneshot::Sender<String>>,
        reply: tokio::sync::oneshot::Sender<anyhow::Result<js::HttpResponse>>,
    },
    Rpc {
        entrypoint: String,
        operation: WorkerRpcOperation,
        /// The caller's `ctx.props` as V8 structured-clone bytes, the same
        /// encoding as `args`. It is empty when the caller sent none, which no
        /// encoded value can be. A Worker Loader entrypoint or a transferred
        /// Service Binding can set it.
        props: Vec<u8>,
        invocation_limits: Option<WorkerInvocationLimits>,
        reply: tokio::sync::oneshot::Sender<anyhow::Result<Vec<u8>>>,
    },
    Queue {
        queued_at: std::time::Instant,
        batch: js::QueueBatch,
        reply: tokio::sync::oneshot::Sender<anyhow::Result<js::QueueDispatchResult>>,
    },
}

/// Temporary host seam required by the verbatim JS adapter. The runtime
/// adapter will construct the real shared Worker queue; lifecycle policy does
/// not move into this type.
/// Compatibility switches copied with the JS adapter. These are runtime
/// semantics, not lifecycle decisions.
pub fn worker_compat(metadata: &serde_json::Value) -> js::Compat {
    let flags = metadata
        .get("compatibility_flags")
        .and_then(serde_json::Value::as_array);
    let has_flag = |name: &str| {
        flags.is_some_and(|flags| {
            flags
                .iter()
                .any(|flag| flag.as_str().is_some_and(|flag| flag == name))
        })
    };
    let date = metadata
        .get("compatibility_date")
        .and_then(serde_json::Value::as_str);
    let switch = |enable: &str, disable: &str, since: &str| {
        if has_flag(enable) {
            return true;
        }
        if has_flag(disable) {
            return false;
        }
        date.is_some_and(|date| date >= since)
    };
    js::Compat {
        delete_all_deletes_alarm: switch(
            "delete_all_deletes_alarm",
            "delete_all_preserves_alarm",
            "2026-02-24",
        ),
        js_rpc: has_flag("js_rpc"),
        fetcher_get_put_delete: !switch(
            "fetcher_no_get_put_delete",
            "fetcher_has_get_put_delete",
            "2024-03-26",
        ),
        sqlite_vec: has_flag("sqlite_vec"),
        websocket_standard_binary_type: has_flag("websocket_standard_binary_type"),
        queue_json_messages: switch("queue_json_messages", "queue_v8_messages", "2024-03-18"),
        request_signal: switch(
            "enable_request_signal",
            "disable_request_signal",
            "2026-11-17",
        ),
        // workerd's populateProcessEnv: implied by `nodejs_compat` (the flag,
        // or its 2026-08-04 date) from 2025-04-01. `disallow_importable_env`
        // leaves the Worker env unset, so `process.env` stays empty too.
        populate_process_env: switch("nodejs_compat", "no_nodejs_compat", "2026-08-04")
            && switch(
                "nodejs_compat_populate_process_env",
                "nodejs_compat_do_not_populate_process_env",
                "2025-04-01",
            )
            && !has_flag("disallow_importable_env"),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    /// workerd's compatibility-date-test.c++, "incoming Request.signal
    /// defaults on at 2026-11-17".
    #[test]
    fn request_signal_defaults_on_at_2026_11_17() {
        let on = |date: &str, flags: &[&str]| {
            super::worker_compat(&json!({
                "compatibility_date": date,
                "compatibility_flags": flags,
            }))
            .request_signal
        };
        assert!(!on("2026-11-16", &[]));
        assert!(on("2026-11-17", &[]));
        assert!(on("2026-11-16", &["enable_request_signal"]));
        assert!(!on("2026-11-17", &["disable_request_signal"]));
    }

    /// workerd's compatibility-date.capnp: populateProcessEnv is implied by
    /// nodeJsCompat from 2025-04-01, and nodeJsCompat by the date from
    /// 2026-08-04. `nodejs_compat_v2` alone implies neither.
    #[test]
    fn process_env_follows_nodejs_compat_from_2025_04_01() {
        let on = |date: &str, flags: &[&str]| {
            super::worker_compat(&json!({
                "compatibility_date": date,
                "compatibility_flags": flags,
            }))
            .populate_process_env
        };
        assert!(!on("2025-03-31", &["nodejs_compat"]));
        assert!(on("2025-04-01", &["nodejs_compat"]));
        assert!(on(
            "2025-03-31",
            &["nodejs_compat", "nodejs_compat_populate_process_env"]
        ));
        assert!(!on("2026-01-01", &[]));
        assert!(!on("2026-01-01", &["nodejs_compat_v2"]));
        assert!(on("2026-08-04", &[]));
        assert!(!on("2026-08-04", &["no_nodejs_compat"]));
        let off = ["nodejs_compat", "nodejs_compat_do_not_populate_process_env"];
        assert!(!on("2026-01-01", &off));
        assert!(!on(
            "2026-01-01",
            &["nodejs_compat", "disallow_importable_env"]
        ));
    }
}
