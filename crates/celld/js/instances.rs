//! Durable Object instances and stateless requests: which one each event runs
//! for, whether it still runs, and its promises, as workerd keeps them with
//! its V8 patches (`Implement-Promise-Context-Tagging` and
//! `Implement-cross-request-context-promise-resolve-handling`).
//!
//! An instance runs from its scope's first event until it is aborted, reset
//! or released; the scope's next event starts another. A stateless request
//! (a fetch, an entrypoint RPC or a queue batch) is an instance of its own
//! with one event, which ends with the request's context, as workerd ends a
//! request's `IoContext`: everything below then holds for its promises, so a
//! later request awaiting one it left pending gets an error. The context may
//! drop on any thread, so it only queues the request; the isolate's next
//! checkpoint ends it. An event of the cron cell, which runs scheduled
//! handlers, is such a request too, one that the cell's instance owns: it
//! also ends when that instance is aborted, reset or released. Every event's
//! context id carries a serial of its instance, so code knows its instance
//! after its event ended. Ending an instance:
//!
//! - fails its events still in flight (`IoContext::end_instance`), as
//!   workerd tears down an actor's contexts with it;
//! - drops every op its code starts from then on, with its resolver, so that
//!   code never resumes (`js::adopt`), as workerd cancels the continuations
//!   of an ended context with a warning;
//! - and stops whoever waits on a promise it left pending, below.
//!
//! The isolate carries the tag of the instance whose turn runs, so every
//! promise records the instance that created it. V8 then calls back in two
//! cases:
//!
//! - Code follows (`await`, `then()`) a pending promise of another instance.
//!   It gets a promise of its own that settles when that one does, so its
//!   reactions run under its own tag. When the other instance has ended, or
//!   ends while the code waits, that promise rejects: nothing settles a
//!   promise of an ended instance any more.
//! - Code settles a pending promise of another instance. The settlement waits
//!   until the turn's microtasks are done and then runs under the owner's tag,
//!   so the owner's reactions never run as another instance's code. When the
//!   owner has ended by then, the settlement is dropped with workerd's
//!   warning.
//!
//! Code of an ended instance carries no tag, and neither do promises created
//! outside any instance; those take neither path.
//!
//! rusty_v8 has no bindings for this API; the C++ shims come with the
//! patched archive (`nix/rusty-v8/promise-context-bindings.patch`).

use super::{actor_runtime_state, ActorRuntimeState, IoContext};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::ffi::c_void;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

/// A context id is a serial of its instance above the event's number under
/// that serial. An instance takes another serial when its events fill one,
/// so neither part runs out: 2^40 serials, one a microsecond, take 35 years.
/// Serials are process-wide, so no id repeats in another isolate: the
/// process-wide cell gates name their owners by these ids.
const EVENT_BITS: u32 = 24;
static NEXT_SERIAL: AtomicU64 = AtomicU64::new(1);

/// How many followers of one instance are kept before those already settled
/// are dropped.
const FOLLOWERS_KEPT: usize = 1024;

/// Workerd's message for a wait on a promise whose creator has ended,
/// without its last sentence, which names a workerd compatibility flag.
const ENDED: &str = "This promise was created by a request that has since ended, so it can \
                     never settle.";

/// Workerd's message for I/O of a context that has ended.
pub(super) const CONTEXT_ENDED: &str =
    "The execution context which hosts this callback is no longer running.";

/// The serial of the instance an event context id was allocated for.
fn serial_of(id: u64) -> u64 {
    id >> EVENT_BITS
}

/// What an instance runs for: a Durable Object's scope, or one stateless
/// request, named by its serial.
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(super) enum Owner {
    Cell(String),
    Request(u64),
}

/// The instances of an isolate (`ActorRuntimeState::instances`). Only the
/// isolate's lock holder touches the V8 handles here, and only it removes an
/// instance (`end`): `follow` relies on that.
#[derive(Default)]
pub(super) struct Instances {
    by_owner: BTreeMap<Owner, Instance>,
    /// The owner of every serial of every running instance.
    owner_of: BTreeMap<u64, Owner>,
    /// The serial whose instance's tag the isolate carries, and V8's scope
    /// for it.
    entered: Option<(u64, Raw)>,
    deferred: VecDeque<Deferred>,
    /// Requests that ended away from the isolate; the next checkpoint ends
    /// their instances (`end_request`).
    ending: Vec<u64>,
}

#[derive(Default)]
struct Instance {
    /// The serial its events take ids under now is the last.
    serials: Vec<u64>,
    events: u64,
    tag: Option<v8::Global<v8::Object>>,
    /// Promises given out to code following a pending promise of this
    /// instance, so they reject when it ends.
    followers: Vec<v8::Global<v8::PromiseResolver>>,
    prune_at: usize,
    /// A request's cell, whose instance owns it: it ends with that
    /// instance too.
    cell: Option<String>,
    /// A cell instance's requests that still run.
    requests: Vec<u64>,
}

struct Deferred {
    serial: u64,
    promise: v8::Global<v8::Promise>,
    argument: v8::Global<v8::Value>,
    settle: Settle,
}

/// A pointer V8 handed over. Used only by the isolate's lock holder.
struct Raw(*mut c_void);
// SAFETY: see above; the isolate lock serialises every use.
unsafe impl Send for Raw {}

/// A settlement V8 handed over; dropping it drops the settlement.
#[repr(transparent)]
struct Settle(*mut c_void);
// SAFETY: as `Raw`.
unsafe impl Send for Settle {}

impl Drop for Settle {
    fn drop(&mut self) {
        // SAFETY: V8 handed over ownership; it is called or deleted once.
        unsafe { v8__PromiseCrossContextSettle__DELETE(self.0) }
    }
}

type FollowCallback = for<'s> unsafe extern "C" fn(
    v8::Local<'s, v8::Context>,
    v8::Local<'s, v8::Promise>,
    v8::Local<'s, v8::Object>,
) -> *const v8::Promise;

/// The shim declares the promise as `v8::Data`, as V8's header does (which
/// names it `reactions`); V8 passes the promise being settled.
type ResolveCallback = for<'s> unsafe extern "C" fn(
    v8::UnsafeRawIsolatePtr,
    v8::Local<'s, v8::Value>,
    v8::Local<'s, v8::Promise>,
    v8::Local<'s, v8::Value>,
    Settle,
);

unsafe extern "C" {
    fn v8__Isolate__SetPromiseCrossContextCallback(
        isolate: v8::UnsafeRawIsolatePtr,
        callback: Option<FollowCallback>,
    );
    fn v8__Isolate__SetPromiseCrossContextResolveCallback(
        isolate: v8::UnsafeRawIsolatePtr,
        callback: Option<ResolveCallback>,
    );
    fn v8__PromiseCrossContextSettle__Call(
        settle: *mut c_void,
        isolate: v8::UnsafeRawIsolatePtr,
        promise: *const v8::Promise,
        argument: *const v8::Value,
    );
    fn v8__PromiseCrossContextSettle__DELETE(settle: *mut c_void);
    fn v8__Isolate__PromiseContextScope__NEW(
        isolate: v8::UnsafeRawIsolatePtr,
        tag: *const v8::Object,
    ) -> *mut c_void;
    fn v8__Isolate__PromiseContextScope__DELETE(scope: *mut c_void);
}

impl Instances {
    /// The running instance of `scope`, started when it has none.
    fn instance(&mut self, scope: &str) -> &mut Instance {
        let owner = Owner::Cell(scope.to_string());
        let instance = self.by_owner.entry(owner.clone()).or_default();
        if instance.serials.is_empty() || instance.events + 1 >= 1 << EVENT_BITS {
            let serial = NEXT_SERIAL.fetch_add(1, Ordering::Relaxed);
            instance.serials.push(serial);
            instance.events = 0;
            self.owner_of.insert(serial, owner);
        }
        instance
    }

    /// A context id for the next event of `scope`, and whether that event is
    /// a request of its own, which ends when its context drops
    /// (`end_request`). An event of the cron cell runs scheduled handlers,
    /// which workerd runs as requests of their own: it is a request that
    /// `scope`'s running instance owns, so it also ends with that instance.
    /// Any other event is one of that instance's events.
    pub(super) fn next_event_id(&mut self, scope: &str) -> (u64, bool) {
        if celld_logic::cron::is_reserved_cell(scope) {
            let id = self.start_request(Some(scope.to_string()));
            self.instance(scope).requests.push(serial_of(id));
            return (id, true);
        }
        let instance = self.instance(scope);
        instance.events += 1;
        let serial = *instance.serials.last().expect("an instance has a serial");
        (serial << EVENT_BITS | instance.events, false)
    }

    /// A serial of `scope`'s running instance, which `end` takes to end it.
    pub(super) fn serial(&mut self, scope: &str) -> u64 {
        *self
            .instance(scope)
            .serials
            .last()
            .expect("an instance has a serial")
    }

    /// Whether the instance the event context `id` ran for still runs.
    pub(super) fn live(&self, id: u64) -> bool {
        self.owner_of.contains_key(&serial_of(id))
    }

    /// Whether the event contexts `a` and `b` ran for one instance that still
    /// runs. An instance takes another serial when its events fill one, so
    /// the two can differ in serial and still share an instance.
    pub(super) fn same_live_instance(&self, a: u64, b: u64) -> bool {
        let owner = |id| self.owner_of.get(&serial_of(id));
        owner(a).is_some_and(|a| owner(b) == Some(a))
    }

    fn live_serial(&self, serial: u64) -> bool {
        self.owner_of.contains_key(&serial)
    }

    /// A context id for a stateless request.
    pub(super) fn next_request_id(&mut self) -> u64 {
        self.start_request(None)
    }

    /// A request, whose one event is an instance of its own, as each request
    /// is an `IoContext` of its own on workerd, owned by `cell`'s instance
    /// when it has one.
    fn start_request(&mut self, cell: Option<String>) -> u64 {
        let serial = NEXT_SERIAL.fetch_add(1, Ordering::Relaxed);
        let instance = Instance {
            serials: vec![serial],
            events: 1,
            cell,
            ..Instance::default()
        };
        self.owner_of.insert(serial, Owner::Request(serial));
        self.by_owner.insert(Owner::Request(serial), instance);
        serial << EVENT_BITS | 1
    }

    /// The request `id` has ended. Takes no isolate, so it only
    /// queues the request: the isolate's next checkpoint ends its instance.
    /// Returns whether someone follows one of its promises, and so waits for
    /// that checkpoint. Does nothing for a cell event's id, or twice.
    pub(super) fn end_request(&mut self, id: u64) -> bool {
        let serial = serial_of(id);
        let Some(instance) = self.by_owner.get(&Owner::Request(serial)) else {
            return false;
        };
        let followed = !instance.followers.is_empty();
        if !self.ending.contains(&serial) {
            self.ending.push(serial);
        }
        followed
    }

    /// Remove `owner`'s running instance and the requests it owns, or
    /// nothing when `serial` names one that has already ended.
    fn remove(&mut self, owner: &Owner, serial: Option<u64>) -> Vec<Instance> {
        let Some(instance) = self.by_owner.get(owner) else {
            return Vec::new();
        };
        if serial.is_some_and(|serial| !instance.serials.contains(&serial)) {
            return Vec::new();
        }
        let mut instance = self.by_owner.remove(owner).expect("found above");
        // A request leaves its cell's instance.
        if let Some(cell) = instance.cell.take() {
            if let Some(owning) = self.by_owner.get_mut(&Owner::Cell(cell)) {
                owning
                    .requests
                    .retain(|serial| !instance.serials.contains(serial));
            }
        }
        let mut removed: Vec<Instance> = std::mem::take(&mut instance.requests)
            .into_iter()
            .filter_map(|serial| self.by_owner.remove(&Owner::Request(serial)))
            .collect();
        removed.push(instance);
        for serial in removed.iter().flat_map(|instance| &instance.serials) {
            self.owner_of.remove(serial);
        }
        removed
    }
}

/// Track promises by instance in `isolate`.
pub(super) fn install(isolate: &mut v8::OwnedIsolate) {
    // SAFETY: the shims only store the pointers; both callbacks are 'static.
    unsafe {
        let raw = isolate.as_raw_isolate_ptr();
        v8__Isolate__SetPromiseCrossContextCallback(raw, Some(follow));
        v8__Isolate__SetPromiseCrossContextResolveCallback(raw, Some(defer));
    }
}

/// Code of the event context `id` runs from here, or of no event: carry its
/// instance's tag, or none when that instance has ended.
pub(super) fn enter(scope: &mut v8::PinScope, id: Option<u64>) {
    let state = actor_runtime_state(scope);
    switch(scope, &state, id.map(serial_of));
}

fn switch(scope: &mut v8::PinScope, state: &ActorRuntimeState, serial: Option<u64>) {
    let mut guard = state.instances.lock().unwrap();
    let instances = &mut *guard;
    let serial = serial.filter(|serial| instances.live_serial(*serial));
    if instances.entered.as_ref().map(|(entered, _)| *entered) == serial {
        return;
    }
    if let Some((_, entered)) = instances.entered.take() {
        // SAFETY: created below and deleted once.
        unsafe { v8__Isolate__PromiseContextScope__DELETE(entered.0) };
    }
    let Some(serial) = serial else {
        return;
    };
    let instance = instances
        .by_owner
        .get_mut(&instances.owner_of[&serial])
        .expect("a live serial has an instance");
    let tag = match &instance.tag {
        Some(tag) => v8::Local::new(scope, tag),
        None => {
            let tag = new_tag(scope, instance.serials[0]);
            instance.tag = Some(v8::Global::new(scope, tag));
            tag
        }
    };
    // SAFETY: `tag` is a live handle; the scope is deleted before another is
    // created, as V8's scopes do not nest.
    let entered =
        unsafe { v8__Isolate__PromiseContextScope__NEW(scope.as_raw_isolate_ptr(), &*tag) };
    instances.entered = Some((serial, Raw(entered)));
}

fn new_tag<'s>(scope: &mut v8::PinScope<'s, '_>, serial: u64) -> v8::Local<'s, v8::Object> {
    let key = v8::String::new(scope, "serial").unwrap().into();
    // Serials stay below 2^40, which a double holds exactly.
    let value = v8::Number::new(scope, serial as f64).into();
    let null = v8::null(scope).into();
    v8::Object::with_prototype_and_properties(scope, null, &[key], &[value])
}

fn tag_serial(scope: &mut v8::PinScope, tag: v8::Local<v8::Object>) -> Option<u64> {
    let key = v8::String::new(scope, "serial")?.into();
    let value = tag.get(scope, key)?;
    Some(value.number_value(scope)? as u64)
}

/// Run the microtasks, then each settlement deferred to another instance
/// under that instance's tag, with the microtasks it queues. Every
/// checkpoint goes through here: a deferred settlement left queued would
/// keep its waiters waiting.
#[allow(clippy::disallowed_methods)]
pub(super) fn perform_microtask_checkpoint(scope: &mut v8::PinScope) {
    let state = actor_runtime_state(scope);
    let ending = std::mem::take(&mut state.instances.lock().unwrap().ending);
    for serial in ending {
        end(scope, Owner::Request(serial), None);
    }
    scope.perform_microtask_checkpoint();
    loop {
        let Some(deferred) = state.instances.lock().unwrap().deferred.pop_front() else {
            return;
        };
        let promise = v8::Local::new(scope, &deferred.promise);
        // Settled meanwhile, as by a second deferred settlement: settling it
        // again would crash V8.
        if promise.state() != v8::PromiseState::Pending {
            continue;
        }
        let (live, previous) = {
            let instances = state.instances.lock().unwrap();
            let previous = instances.entered.as_ref().map(|(serial, _)| *serial);
            (instances.live_serial(deferred.serial), previous)
        };
        if !live {
            warn_cancelled(&super::current_context());
            continue;
        }
        switch(scope, &state, Some(deferred.serial));
        let argument = v8::Local::new(scope, &deferred.argument);
        // SAFETY: `settle` is V8's, called once, then deleted by its drop.
        unsafe {
            v8__PromiseCrossContextSettle__Call(
                deferred.settle.0,
                scope.as_raw_isolate_ptr(),
                &*promise,
                &*argument,
            );
        }
        scope.perform_microtask_checkpoint();
        switch(scope, &state, previous);
    }
}

/// End `owner`'s running instance, with the requests it owns, or nothing
/// when `serial` names one that has already ended: their events in flight
/// fail, their code does no more I/O, and whoever follows one of their
/// pending promises stops waiting, with workerd's error.
pub(super) fn end(scope: &mut v8::PinScope, owner: Owner, serial: Option<u64>) {
    let state = actor_runtime_state(scope);
    let ended = state.instances.lock().unwrap().remove(&owner, serial);
    if ended.is_empty() {
        return;
    }
    let serials: BTreeSet<u64> = ended
        .iter()
        .flat_map(|instance| instance.serials.iter().copied())
        .collect();
    let contexts: Vec<Arc<IoContext>> = state
        .io_contexts
        .lock()
        .unwrap()
        .iter()
        .filter(|(id, _)| serials.contains(&serial_of(**id)))
        .filter_map(|(_, context)| context.upgrade())
        .collect();
    for context in contexts {
        context.end_instance();
    }
    for resolver in ended.into_iter().flat_map(|instance| instance.followers) {
        let resolver = v8::Local::new(scope, resolver);
        reject_ended(scope, resolver);
    }
}

/// Workerd's warning, word for word, on the console of `context`, for a
/// continuation whose context ended and whose operations were dropped.
pub(super) fn warn_cancelled(context: &IoContext) {
    let warning = "Warning: A promise was resolved or rejected from a different \
        request context than the one it was created in. However, the creating \
        request has already been completed or canceled. Continuations for that \
        request are unlikely to run safely and have been canceled.";
    context.record_tail_log("warn", warning);
    tracing::info!(target: "cell_console", "WARN {warning}");
}

fn reject_ended(scope: &mut v8::PinScope, resolver: v8::Local<v8::PromiseResolver>) {
    if resolver.get_promise(scope).state() != v8::PromiseState::Pending {
        return;
    }
    let message = v8::String::new(scope, ENDED).unwrap();
    let error = v8::Exception::error(scope, message);
    resolver.reject(scope, error);
}

/// V8's `PromiseCrossContextCallback`: code follows `promise`, a pending
/// promise of the instance `tag` names. The reactions go on the promise this
/// returns, which belongs to the follower.
unsafe extern "C" fn follow<'s>(
    context: v8::Local<'s, v8::Context>,
    promise: v8::Local<'s, v8::Promise>,
    tag: v8::Local<'s, v8::Object>,
) -> *const v8::Promise {
    v8::callback_scope!(unsafe scope, context);
    let Some(serial) = tag_serial(scope, tag) else {
        return &*promise;
    };
    let Some(resolver) = v8::PromiseResolver::new(scope) else {
        return std::ptr::null();
    };
    let follower = resolver.get_promise(scope);
    let state = actor_runtime_state(scope);
    let owner = state
        .instances
        .lock()
        .unwrap()
        .owner_of
        .get(&serial)
        .cloned();
    let Some(owner) = owner else {
        // V8 attaches the reactions to the returned promise as to a pending
        // one, so it must not settle before this returns.
        let Some(reject) = v8::Function::builder(reject_ended_task)
            .data(resolver.into())
            .build(scope)
        else {
            return std::ptr::null();
        };
        scope.enqueue_microtask(reject);
        return &*follower;
    };
    let fulfilled = v8::Function::builder(forward_fulfilled)
        .data(resolver.into())
        .build(scope);
    let rejected = v8::Function::builder(forward_rejected)
        .data(resolver.into())
        .build(scope);
    let (Some(fulfilled), Some(rejected)) = (fulfilled, rejected) else {
        return std::ptr::null();
    };
    // V8 does not call back for this `then`, which it runs inside the callback.
    if promise.then2(scope, fulfilled, rejected).is_none() {
        return std::ptr::null();
    }
    // Nothing since the lookup above ran JavaScript, so the instance runs.
    let mut instances = state.instances.lock().unwrap();
    let instance = instances
        .by_owner
        .get_mut(&owner)
        .expect("a live serial has an instance");
    instance.followers.push(v8::Global::new(scope, resolver));
    if instance.followers.len() >= instance.prune_at.max(FOLLOWERS_KEPT) {
        instance.followers.retain(|resolver| {
            v8::Local::new(scope, resolver).get_promise(scope).state() == v8::PromiseState::Pending
        });
        instance.prune_at = instance.followers.len() * 2;
    }
    &*follower
}

fn resolver_of<'s>(
    args: &v8::FunctionCallbackArguments<'s>,
) -> Option<v8::Local<'s, v8::PromiseResolver>> {
    let data = args.data();
    // SAFETY: `follow` makes these functions with a resolver as their data.
    (!data.is_undefined()).then(|| unsafe { v8::Local::cast_unchecked(data) })
}

fn forward_fulfilled(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    if let Some(resolver) = resolver_of(&args) {
        resolver.resolve(scope, args.get(0));
    }
}

fn forward_rejected(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    if let Some(resolver) = resolver_of(&args) {
        resolver.reject(scope, args.get(0));
    }
}

fn reject_ended_task(
    scope: &mut v8::PinScope,
    args: v8::FunctionCallbackArguments,
    _rv: v8::ReturnValue<v8::Value>,
) {
    if let Some(resolver) = resolver_of(&args) {
        reject_ended(scope, resolver);
    }
}

/// V8's `PromiseCrossContextResolveCallback`: code settles `promise`, a
/// pending promise of the instance `tag` names. `perform_microtask_checkpoint`
/// settles it under that tag.
unsafe extern "C" fn defer<'s>(
    _isolate: v8::UnsafeRawIsolatePtr,
    tag: v8::Local<'s, v8::Value>,
    promise: v8::Local<'s, v8::Promise>,
    argument: v8::Local<'s, v8::Value>,
    settle: Settle,
) {
    v8::callback_scope!(unsafe scope, promise);
    let serial = v8::Local::<v8::Object>::try_from(tag)
        .ok()
        .and_then(|tag| tag_serial(scope, tag));
    let Some(serial) = serial else {
        // Not a tag of ours: settle it in place, as without the callback.
        // SAFETY: as in `perform_microtask_checkpoint`.
        unsafe {
            v8__PromiseCrossContextSettle__Call(
                settle.0,
                scope.as_raw_isolate_ptr(),
                &*promise,
                &*argument,
            );
        }
        return;
    };
    let deferred = Deferred {
        serial,
        promise: v8::Global::new(scope, promise),
        argument: v8::Global::new(scope, argument),
        settle,
    };
    actor_runtime_state(scope)
        .instances
        .lock()
        .unwrap()
        .deferred
        .push_back(deferred);
}

#[cfg(test)]
mod tests {
    use super::{serial_of, Instances, Owner, EVENT_BITS};

    const CRON: &str = ".cron:script";

    /// A run of the cron cell is a request of its own, which its cell's
    /// instance owns: it ends on its own, and with that instance.
    #[test]
    fn a_cron_run_ends_on_its_own_and_with_its_cell() {
        let mut instances = Instances::default();
        let cell = instances.serial(CRON);
        let (first, request) = instances.next_event_id(CRON);
        assert!(request);
        assert!(instances.live(first));
        // The run ends on its own and leaves its cell's instance running.
        assert_eq!(
            instances
                .remove(&Owner::Request(serial_of(first)), None)
                .len(),
            1
        );
        assert!(!instances.live(first));
        assert!(instances.live(cell << EVENT_BITS | 1));
        // The cell's instance ends with the run still running.
        let (second, _) = instances.next_event_id(CRON);
        let removed = instances.remove(&Owner::Cell(CRON.to_string()), Some(cell));
        assert_eq!(removed.len(), 2, "the cell's instance and its run");
        assert!(!instances.live(second));
        assert!(instances.by_owner.is_empty() && instances.owner_of.is_empty());
    }

    /// Any other cell's events are its instance's own.
    #[test]
    fn an_object_event_belongs_to_its_instance() {
        let mut instances = Instances::default();
        let (id, request) = instances.next_event_id("Counter:a");
        assert!(!request);
        assert!(!instances.end_request(id));
        instances.remove(&Owner::Cell("Counter:a".to_string()), None);
        assert!(!instances.live(id));
    }

    /// A checkpoint outside `perform_microtask_checkpoint` would leave the
    /// settlements V8 deferred during it queued, and their waiters waiting.
    /// Clippy cannot forbid the method here: the V8 adapter allows every
    /// disallowed method.
    #[test]
    fn every_checkpoint_runs_the_deferred_settlements() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        let mut files = vec![root.join("js.rs")];
        let mut dirs = vec![root.join("js")];
        while let Some(dir) = dirs.pop() {
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    dirs.push(path);
                } else if path.extension().is_some_and(|ext| ext == "rs") {
                    files.push(path);
                }
            }
        }
        for file in files {
            let source = std::fs::read_to_string(&file).unwrap();
            // Split, so this line does not count itself.
            let raw = source
                .matches(concat!(".perform_microtask", "_checkpoint()"))
                .count();
            let allowed = if file.ends_with("js/instances.rs") {
                2
            } else {
                0
            };
            assert_eq!(
                raw,
                allowed,
                "{} checkpoints the microtask queue directly",
                file.display()
            );
        }
    }
}
