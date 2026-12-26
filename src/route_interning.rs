//! Connection-scoped ActorAsk route slots.
//!
//! A table belongs to exactly one transport instance. Dropping that instance
//! drops all bindings, so a slot from a previous connection can never become
//! valid after reconnect.

use scc::HashMap as SccHashMap;
use std::collections::HashMap;
use std::sync::RwLock;
use std::sync::atomic::{AtomicU32, Ordering};

/// A peer cannot grow route state beyond this per-connection limit.
pub(crate) const MAX_ROUTES_PER_CONNECTION: usize = 65_536;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct RouteKey {
    pub(crate) actor_id: u64,
    pub(crate) type_hash: u32,
}

/// Hands out the next slot id, or `None` once the id space is exhausted.
///
/// A CAS loop (not `fetch_add`) so exhaustion at `u32::MAX` is terminal:
/// `fetch_add` wraps silently on overflow, which would eventually hand
/// out slot `0`, then `1`, `2`, ... again — colliding with whatever
/// (actor_id, type_hash) is still bound at those low ids and letting the
/// peer misroute a compact frame to the wrong actor. Once exhausted this
/// always returns `None`; callers fall back to the uncompact ask path.
fn allocate_slot(next_slot: &AtomicU32) -> Option<u32> {
    loop {
        let current = next_slot.load(Ordering::Acquire);
        if current == 0 || current == u32::MAX {
            return None;
        }
        if next_slot
            .compare_exchange_weak(current, current + 1, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            return Some(current);
        }
    }
}

/// Single-map outbound route table. Callers insert via [`Self::commit`] only
/// *after* the `RouteBind` frame is successfully enqueued under
/// `route_bind_gate`, making allocation cancel-safe by construction without a
/// secondary map or rollback guard.
#[derive(Debug)]
pub(crate) struct OutboundRouteTable {
    slots: SccHashMap<RouteKey, u32>,
    next_slot: AtomicU32,
    max_routes: usize,
}

impl Default for OutboundRouteTable {
    fn default() -> Self {
        Self::new()
    }
}

impl OutboundRouteTable {
    pub(crate) fn new() -> Self {
        Self::with_limit(MAX_ROUTES_PER_CONNECTION)
    }

    fn with_limit(max_routes: usize) -> Self {
        Self {
            slots: SccHashMap::default(),
            next_slot: AtomicU32::new(1),
            max_routes,
        }
    }

    /// Lock-free lookup of a committed outbound slot.
    pub(crate) fn slot_for(&self, key: RouteKey) -> Option<u32> {
        self.slots.read_sync(&key, |_, slot| *slot)
    }

    /// Reserve a fresh slot id if capacity and id space remain.
    /// Does not publish into `slots`; call [`Self::commit`] only after
    /// `RouteBind` is enqueued.
    pub(crate) fn reserve_slot(&self) -> Option<u32> {
        if self.slots.len() >= self.max_routes {
            return None;
        }
        allocate_slot(&self.next_slot)
    }

    /// Publish a bound route slot after its `RouteBind` frame has been enqueued.
    pub(crate) fn commit(&self, key: RouteKey, slot: u32) {
        let _ = self.slots.upsert_sync(key, slot);
    }
}

/// Inbound-only route table mapping peer-assigned slots back to `(actor_id, type_hash)`.
#[derive(Debug, Default)]
pub(crate) struct RouteTable {
    max_routes: usize,
    maps: RwLock<RouteMaps>,
}

#[derive(Debug, Default)]
struct RouteMaps {
    by_key: HashMap<RouteKey, u32>,
    by_slot: HashMap<u32, RouteKey>,
}

impl RouteTable {
    pub(crate) fn new() -> Self {
        Self::with_limit(MAX_ROUTES_PER_CONNECTION)
    }

    fn with_limit(max_routes: usize) -> Self {
        Self {
            max_routes,
            maps: RwLock::default(),
        }
    }

    /// Receiver-side bind. Conflicting rebinding is rejected fail-closed.
    pub(crate) fn bind(&self, slot: u32, key: RouteKey) -> bool {
        if slot == 0 {
            return false;
        }
        let mut maps = match self.maps.write() {
            Ok(value) => value,
            Err(_) => return false,
        };
        match maps.by_slot.get(&slot) {
            Some(existing) if *existing != key => false,
            Some(_) => true,
            None => {
                if maps.by_key.len() >= self.max_routes {
                    return false;
                }
                if maps
                    .by_key
                    .get(&key)
                    .is_some_and(|existing| *existing != slot)
                {
                    return false;
                }
                maps.by_slot.insert(slot, key);
                maps.by_key.insert(key, slot);
                true
            }
        }
    }

    pub(crate) fn resolve(&self, slot: u32) -> Option<RouteKey> {
        self.maps.read().ok()?.by_slot.get(&slot).copied()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn route_slots_bind_once_and_reject_conflicts() {
        let inbound = RouteTable::new();
        let outbound = OutboundRouteTable::new();
        let first = RouteKey {
            actor_id: 7,
            type_hash: 9,
        };
        let second = RouteKey {
            actor_id: 8,
            type_hash: 9,
        };
        let slot = outbound.reserve_slot().unwrap();
        assert_eq!(outbound.slot_for(first), None);
        outbound.commit(first, slot);
        assert_eq!(outbound.slot_for(first), Some(slot));
        assert!(inbound.bind(slot, first));
        assert!(!inbound.bind(slot, second));
        assert!(!inbound.bind(slot + 1, first));
        assert_eq!(inbound.resolve(slot), Some(first));
    }

    #[test]
    fn reconnect_starts_with_no_stale_slots() {
        let old = OutboundRouteTable::new();
        let key = RouteKey {
            actor_id: 7,
            type_hash: 9,
        };
        let slot = old.reserve_slot().unwrap();
        old.commit(key, slot);
        let new_inbound = RouteTable::new();
        let new_outbound = OutboundRouteTable::new();
        assert_eq!(new_inbound.resolve(slot), None);
        assert_eq!(new_outbound.slot_for(key), None);
    }

    #[test]
    fn uncommitted_reservation_leaves_outbound_table_empty() {
        let table = OutboundRouteTable::new();
        let key = RouteKey {
            actor_id: 7,
            type_hash: 9,
        };
        let first_slot = table.reserve_slot().unwrap();
        assert_eq!(table.slot_for(key), None);
        let retry_slot = table.reserve_slot().unwrap();
        assert_ne!(retry_slot, first_slot);
        table.commit(key, retry_slot);
        assert_eq!(table.slot_for(key), Some(retry_slot));
    }

    #[test]
    fn route_tables_enforce_hard_per_connection_limit() {
        let inbound = RouteTable::with_limit(1);
        let outbound = OutboundRouteTable::with_limit(1);
        let first = RouteKey {
            actor_id: 7,
            type_hash: 9,
        };
        let second = RouteKey {
            actor_id: 8,
            type_hash: 9,
        };
        let slot = outbound.reserve_slot().unwrap();
        outbound.commit(first, slot);
        assert_eq!(outbound.reserve_slot(), None);
        assert!(inbound.bind(1, first));
        assert!(!inbound.bind(2, second));
        assert!(
            inbound.bind(1, first),
            "existing binding remains idempotent"
        );
    }

    #[test]
    fn next_slot_exhaustion_is_permanent_and_never_wraps_to_a_reusable_slot() {
        let table = OutboundRouteTable::new();
        let early = RouteKey {
            actor_id: 1,
            type_hash: 1,
        };
        let early_slot = table.reserve_slot().unwrap();
        table.commit(early, early_slot);
        assert_eq!(early_slot, 1);

        table.next_slot.store(u32::MAX - 1, Ordering::Relaxed);

        let last_valid = RouteKey {
            actor_id: 2,
            type_hash: 2,
        };
        let slot = table.reserve_slot().unwrap();
        table.commit(last_valid, slot);
        assert_eq!(slot, u32::MAX - 1);

        for _ in 0..8 {
            assert_eq!(
                table.reserve_slot(),
                None,
                "exhausted allocator must not wrap back to a low, still-live slot"
            );
        }
    }
}
