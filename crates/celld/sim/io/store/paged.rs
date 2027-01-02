//! The paginated listing (`PaginatedListStore`), as a provider serves it.

use super::faulted::{Kind, Request};
use super::{StoreClient, StoreState};
use async_trait::async_trait;
use object_store::{ListResult, ObjectMeta};

/// How many keys one page of a paginated listing holds at most, whatever
/// the caller asks for: small, so a listing of a few dozen keys pages, and
/// the caller's cursor and its wrap after the last page run. Fixed, so a
/// listing draws nothing beyond its request's own trip.
pub const LIST_PAGE_KEYS: usize = 3;

/// The opaque token that resumes a listing after `key`.
fn page_token(key: &str) -> String {
    let hex: String = key.bytes().map(|byte| format!("{byte:02x}")).collect();
    format!("sim-page-{hex}")
}

/// The key a token from [`page_token`] resumes after.
fn page_token_key(token: &str) -> Option<String> {
    let hex = token.strip_prefix("sim-page-")?;
    let bytes = (0..hex.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(hex.get(at..at + 2)?, 16).ok())
        .collect::<Option<Vec<u8>>>()?;
    String::from_utf8(bytes).ok()
}

impl StoreState {
    /// One page of the keys under the raw string `prefix`, as a provider's
    /// paginated LIST serves it: in key order, after `offset` and after
    /// the key the token names, at most `max_keys` and [`LIST_PAGE_KEYS`],
    /// with a token when keys remain.
    fn list_page(
        &self,
        prefix: &str,
        options: &object_store::list::PaginatedListOptions,
    ) -> object_store::Result<object_store::list::PaginatedListResult> {
        let after = match options.page_token.as_deref() {
            Some(token) => {
                Some(
                    page_token_key(token).ok_or_else(|| object_store::Error::Generic {
                        store: "SimStore",
                        source: format!("no such page token {token}").into(),
                    })?,
                )
            }
            None => None,
        };
        let limit = (options.max_keys.unwrap_or(LIST_PAGE_KEYS)).clamp(1, LIST_PAGE_KEYS);
        let mut listed = (self.objects.iter())
            .filter(|(key, _)| key.as_ref().starts_with(prefix))
            .filter(|(key, _)| options.offset.as_deref().is_none_or(|o| key.as_ref() > o))
            .filter(|(key, _)| after.as_deref().is_none_or(|a| key.as_ref() > a));
        let objects: Vec<ObjectMeta> = (listed.by_ref().take(limit))
            .map(|(key, object)| object.meta(key))
            .collect();
        let more = listed.next().is_some();
        let page_token =
            (more.then(|| objects.last()).flatten()).map(|last| page_token(last.location.as_ref()));
        Ok(object_store::list::PaginatedListResult {
            result: ListResult {
                objects,
                common_prefixes: Vec::new(),
            },
            page_token,
        })
    }
}

#[async_trait]
impl object_store::list::PaginatedListStore for StoreClient {
    async fn list_paginated(
        &self,
        prefix: Option<&str>,
        options: object_store::list::PaginatedListOptions,
    ) -> object_store::Result<object_store::list::PaginatedListResult> {
        if options.delimiter.is_some() {
            return Err(object_store::Error::NotImplemented);
        }
        let prefix = prefix.unwrap_or_default().to_string();
        self.request(
            Request::new("list", prefix.clone(), Kind::Retried),
            Box::new(move |state, _| state.list_page(&prefix, &options)),
        )
        .await
    }
}
