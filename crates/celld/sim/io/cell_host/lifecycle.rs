//! When a scripted host's runtimes started, stopped and ran `waitUntil`
//! work, and the log each opened on, on the simulation's wall clock.

/// What a host's runtimes did, for the grace and start checks.
#[derive(Clone, Debug, Default)]
pub struct Lifecycle {
    pub work: Vec<Work>,
    pub stops: Vec<Stop>,
    /// Each runtime start that served a read.
    pub starts: Vec<Start>,
}

/// One `waitUntil`.
#[derive(Clone, Debug)]
pub struct Work {
    pub cell: String,
    /// The epoch of the runtime it ran on, if one was published.
    pub epoch: Option<u64>,
    pub began_ms: i64,
    pub settles_ms: i64,
}

/// One runtime stop, as it began.
#[derive(Clone, Debug)]
pub struct Stop {
    pub cell: String,
    pub epoch: u64,
    pub at_ms: i64,
}

/// One runtime start that served a read.
#[derive(Clone, Debug)]
pub struct Start {
    pub cell: String,
    pub epoch: u64,
    pub started_ms: i64,
    /// The log its database held as it opened ([`Opened`]).
    pub log: Vec<String>,
}

/// What a runtime appended since it started, until its first read gives
/// the log it opened on: that read's log less those appends. A read in the
/// step that opens the database would take storage calls of its own and
/// move the run's trace; the first read takes them anyway.
#[derive(Debug)]
pub(super) struct Opened {
    started_ms: i64,
    appended: Vec<String>,
    /// The first read came, or the appends went astray of it.
    done: bool,
}

impl Opened {
    pub(super) fn new(started_ms: i64) -> Self {
        Self {
            started_ms,
            appended: Vec::new(),
            done: false,
        }
    }

    /// The runtime appended `value` to its log: a write, an arm or an
    /// alarm's marker.
    pub(super) fn appended(&mut self, value: String) {
        self.appended.push(value);
    }
}

impl Lifecycle {
    /// The first read of `cell`'s runtime at `epoch`, which `opened`
    /// tracks, answered `log`: note the log the runtime opened on, unless
    /// its appends since are not the read's tail, which a write that
    /// failed after its commit leaves.
    pub(super) fn opened_on(&mut self, cell: &str, epoch: u64, opened: &mut Opened, log: &str) {
        if std::mem::replace(&mut opened.done, true) {
            return;
        }
        let log: Vec<String> = (log.split(',').filter(|value| !value.is_empty()))
            .map(str::to_string)
            .collect();
        let Some(before) = log.len().checked_sub(opened.appended.len()) else {
            return;
        };
        if log[before..] != opened.appended[..] {
            return;
        }
        self.starts.push(Start {
            cell: cell.to_string(),
            epoch,
            started_ms: opened.started_ms,
            log: log[..before].to_vec(),
        });
    }
}
