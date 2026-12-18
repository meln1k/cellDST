//! A client's request to a cell, as a simulated node serves it: the shell's
//! local path, from routing to the output gate. `moonpool::wire` carries
//! the request to it and the answer back.

use crate::actor::AppHandle;
use crate::sim::io::cell_host::EPOCH_HEADER;
use anyhow::Context as _;

/// How a node answered one request.
#[derive(Debug)]
pub(crate) enum Served {
    /// The cell ran here, at this epoch, and its answer passed the output
    /// gate.
    Answer(String, u64),
    /// Another node owns the cell.
    Elsewhere(String),
    /// Routing, the handler or the output gate refused.
    Failed(String),
}

/// One request to `cell` through the shell's local path: route, run the
/// handler, and hold the answer behind the output gate.
pub(crate) async fn serve(app: &AppHandle, cell: &str, method: &str, body: &str) -> Served {
    use crate::engine_api::{RequestBody, RuntimeFetch};
    let routed = match app.request(cell.to_string()).await {
        Ok(routed) => routed,
        Err(error) => return Served::Failed(format!("route: {error:?}")),
    };
    if let celld_logic::Route::Remote { node, .. } = routed.route {
        return Served::Elsewhere(node);
    }
    let completed = app
        .local_request(routed.request, cell.to_string(), None, "sim")
        .run(|settled| async {
            let host = app.execution_host().context("no cell host")?;
            host.fetch_cell(
                cell.to_string(),
                None,
                RuntimeFetch {
                    url: format!("http://sim/{cell}"),
                    method: method.to_string(),
                    body: RequestBody::Bytes(body.to_string().into()),
                    headers: Vec::new(),
                    request_id: None,
                    order: None,
                    parent: None,
                },
                None,
                settled,
            )
            .await
        })
        .await;
    match completed.result {
        Ok(response) => {
            let epoch = response
                .headers
                .iter()
                .find(|(name, _)| name == EPOCH_HEADER)
                .and_then(|(_, epoch)| epoch.parse().ok())
                .expect("the scripted host names its epoch");
            Served::Answer(String::from_utf8_lossy(&response.body).into_owned(), epoch)
        }
        Err(failure) => Served::Failed(format!(
            "{:#}",
            crate::cell_dispatch::local_request_error(failure)
        )),
    }
}
