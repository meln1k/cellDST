//! Ids that JavaScript holds as handles and cannot predict.
//!
//! An op that takes a socket or cursor id from JavaScript acts on whatever
//! that id names. A sequential id lets a script name another cell's handle
//! by counting, so these ids are a counter under a keyed permutation: they
//! never repeat, and the ids a script was handed tell it nothing about the
//! ids anyone else was handed. Holding an id is then proof that the host
//! handed it over.
//!
//! Each kind of handle permutes its counter differently. Under one shared
//! permutation the nth cursor and the nth socket would get the same id, so a
//! script could open cursors to learn the ids of sockets it never held.
use aes::cipher::{generic_array::GenericArray, BlockEncrypt, KeyInit};
use aes::Aes128;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;

/// Half the bits of an id. Ids stay below 2^52, so a JavaScript number holds
/// every one exactly.
const HALF: u32 = 26;
const MASK: u64 = (1 << HALF) - 1;
/// FF1's round count. A Feistel network over a domain this small needs more
/// rounds than the four that suffice for a wide block.
const ROUNDS: u8 = 10;

/// What a sequence of ids names. Its own permutation keeps the ids of one
/// kind from revealing the ids of another.
#[derive(Clone, Copy)]
#[repr(u8)]
pub(crate) enum IdKind {
    WebSocket = 1,
    SqlCursor = 2,
    ListCursor = 3,
    /// A parked tunneled 101, which the caller's script holds as
    /// `WsTarget::tunnel` until it returns or accepts the socket.
    TunnelUpgrade = 4,
}

/// One sequence of opaque ids, each in 1..=2^52 and none repeated.
pub(crate) struct OpaqueIds {
    kind: IdKind,
    next: AtomicU64,
}

impl OpaqueIds {
    pub(crate) const fn new(kind: IdKind) -> Self {
        Self {
            kind,
            next: AtomicU64::new(0),
        }
    }

    pub(crate) fn next(&self) -> u64 {
        let n = self.next.fetch_add(1, Ordering::Relaxed);
        debug_assert!(n <= MASK << HALF | MASK, "opaque id sequence exhausted");
        permute(self.kind, n) + 1
    }
}

/// A Feistel network over 52 bits with AES as its round function: a
/// bijection, so distinct counters give distinct ids.
fn permute(kind: IdKind, n: u64) -> u64 {
    let (mut left, mut right) = (n >> HALF & MASK, n & MASK);
    for round in 0..ROUNDS {
        let mut block = [0u8; 16];
        block[0] = kind as u8;
        block[1] = round;
        block[2..10].copy_from_slice(&right.to_le_bytes());
        let mut block = GenericArray::from(block);
        cipher().encrypt_block(&mut block);
        let mixed = u64::from_le_bytes(block[..8].try_into().unwrap()) & MASK;
        (left, right) = (right, left ^ mixed);
    }
    left << HALF | right
}

/// The process's key. The system DST replays a seed exactly, so its builds
/// use a fixed key; the ids still never repeat.
fn cipher() -> &'static Aes128 {
    static CIPHER: OnceLock<Aes128> = OnceLock::new();
    CIPHER.get_or_init(|| {
        #[allow(unused_mut)]
        let mut key = [0u8; 16];
        // The key must be secret, so it comes from the OS.
        #[cfg(not(celld_internal_tests))]
        #[allow(clippy::disallowed_methods)]
        getrandom::fill(&mut key).expect("OS random source unavailable");
        Aes128::new(&key.into())
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_are_distinct_nonzero_and_exact_in_a_javascript_number() {
        let ids = OpaqueIds::new(IdKind::WebSocket);
        let mut seen = std::collections::BTreeSet::new();
        for _ in 0..100_000 {
            let id = ids.next();
            assert!((1..=1 << 52).contains(&id), "{id}");
            assert_eq!(id as f64 as u64, id);
            assert!(seen.insert(id), "{id} repeated");
        }
    }

    #[test]
    fn one_kinds_ids_do_not_reveal_anothers() {
        let sockets = OpaqueIds::new(IdKind::WebSocket);
        let cursors = OpaqueIds::new(IdKind::SqlCursor);
        let socket_ids: std::collections::BTreeSet<u64> =
            (0..10_000).map(|_| sockets.next()).collect();
        assert!((0..10_000).all(|_| !socket_ids.contains(&cursors.next())));
    }
}
