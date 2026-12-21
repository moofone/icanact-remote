//! Connection-scoped ActorAsk route slots.
//!
//! A table belongs to exactly one transport instance. Dropping that instance
//! drops all bindings, so a slot from a previous connection can never become
//! valid after reconnect.

use std::collections::HashMap;
use std::sync::RwLock;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

/// A peer cannot grow route state beyond this per-connection limit.
pub(crate) const MAX_ROUTES_PER_CONNECTION: usize = 65_536;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct RouteKey {
    pub(crate) actor_id: u64,
    pub(crate) type_hash: u32,
}

#[derive(Debug, Default)]
pub(crate) struct RouteTable {
    next_slot: AtomicU32,
    max_routes: usize,
    maps: RwLock<RouteMaps>,
}

#[derive(Debug)]
struct RouteEntry {
    slot: u32,
    committed: AtomicBool,
}

#[derive(Debug, Default)]
struct RouteMaps {
    by_key: HashMap<RouteKey, RouteEntry>,
    by_slot: HashMap<u32, RouteKey>,
}

impl RouteTable {
    pub(crate) fn new() -> Self {
        Self::with_limit(MAX_ROUTES_PER_CONNECTION)
    }

    fn with_limit(max_routes: usize) -> Self {
        Self {
            next_slot: AtomicU32::new(1),
            max_routes,
            ..Self::default()
        }
    }

    /// Hands out the next slot id, or `None` once the id space is exhausted.
    ///
    /// A CAS loop (not `fetch_add`) so exhaustion at `u32::MAX` is terminal:
    /// `fetch_add` wraps silently on overflow, which would eventually hand
    /// out slot `0`, then `1`, `2`, ... again — colliding with whatever
    /// (actor_id, type_hash) is still bound at those low ids and letting the
    /// peer misroute a compact frame to the wrong actor. Once exhausted this
    /// always returns `None`; callers fall back to the uncompact ask path.
    fn allocate_slot(&self) -> Option<u32> {
        loop {
            let current = self.next_slot.load(Ordering::Acquire);
            if current == 0 || current == u32::MAX {
                return None;
            }
            if self
                .next_slot
                .compare_exchange_weak(current, current + 1, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return Some(current);
            }
        }
    }

    /// Returns the bound slot for `key` if and only if its `RouteBind` frame
    /// has already been committed (via [`UnboundRouteGuard::disarm`] or
    /// receiver-side [`Self::bind`]), allowing callers to query committed
    /// routes without acquiring `route_bind_gate`.
    #[allow(dead_code)]
    pub(crate) fn committed_slot_for(&self, key: RouteKey) -> Option<u32> {
        let maps = self.maps.read().ok()?;
        let entry = maps.by_key.get(&key)?;
        if entry.committed.load(Ordering::Acquire) {
            Some(entry.slot)
        } else {
            None
        }
    }

    /// Marks an outbound route allocation as committed once its `RouteBind`
    /// frame has been enqueued. Uses only a shared read lock on `maps`.
    fn commit(&self, slot: u32, key: RouteKey) {
        let Ok(maps) = self.maps.read() else {
            return;
        };
        if let Some(entry) = maps.by_key.get(&key)
            && entry.slot == slot
        {
            entry.committed.store(true, Ordering::Release);
        }
    }

    /// Allocates once per route for this connection. Zero is never a route.
    pub(crate) fn slot_for(&self, key: RouteKey) -> Option<(u32, bool)> {
        if let Some(entry) = self.maps.read().ok()?.by_key.get(&key) {
            return Some((entry.slot, false));
        }
        let mut maps = self.maps.write().ok()?;
        if let Some(entry) = maps.by_key.get(&key) {
            return Some((entry.slot, false));
        }
        if maps.by_key.len() >= self.max_routes {
            return None;
        }
        let slot = self.allocate_slot()?;
        maps.by_slot.insert(slot, key);
        maps.by_key.insert(
            key,
            RouteEntry {
                slot,
                committed: AtomicBool::new(false),
            },
        );
        Some((slot, true))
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
            Some(_) => {
                if let Some(entry) = maps.by_key.get(&key) {
                    entry.committed.store(true, Ordering::Release);
                }
                true
            }
            None => {
                if maps.by_key.len() >= self.max_routes {
                    return false;
                }
                if maps
                    .by_key
                    .get(&key)
                    .is_some_and(|existing| existing.slot != slot)
                {
                    return false;
                }
                maps.by_slot.insert(slot, key);
                maps.by_key.insert(
                    key,
                    RouteEntry {
                        slot,
                        committed: AtomicBool::new(true),
                    },
                );
                true
            }
        }
    }

    pub(crate) fn resolve(&self, slot: u32) -> Option<RouteKey> {
        self.maps.read().ok()?.by_slot.get(&slot).copied()
    }

    /// Undo an outbound allocation whose bind frame was not enqueued. The
    /// caller serializes first-use attempts, so removing only this exact pair
    /// cannot discard a route that has since become usable on the wire.
    pub(crate) fn remove_unbound(&self, slot: u32, key: RouteKey) {
        let Ok(mut maps) = self.maps.write() else {
            return;
        };
        if maps.by_slot.get(&slot) == Some(&key)
            && maps
                .by_key
                .get(&key)
                .is_some_and(|entry| entry.slot == slot)
        {
            maps.by_slot.remove(&slot);
            maps.by_key.remove(&key);
        }
    }
}

/// RAII rollback for a freshly-allocated outbound route whose `RouteBind`
/// frame has not yet been enqueued. `Drop` calls [`RouteTable::remove_unbound`]
/// unless the caller [`disarm`](Self::disarm)s the guard after the bind frame is
/// successfully queued — making the allocation cancel-safe at every await
/// point (R-3).
///
/// Without this, dropping the `write_routed_actor_ask` future while its bind
/// enqueue is parked on a full write queue leaves the route marked bound, so
/// the next ask emits a `RoutedActorAsk` for a slot the peer never learned
/// (`unknown route slot` -> connection teardown).
pub(crate) struct UnboundRouteGuard<'a> {
    table: &'a RouteTable,
    slot: u32,
    key: RouteKey,
    armed: bool,
}

impl<'a> UnboundRouteGuard<'a> {
    /// Arm a rollback for `key` freshly allocated at `slot`.
    pub(crate) fn new(table: &'a RouteTable, slot: u32, key: RouteKey) -> Self {
        Self {
            table,
            slot,
            key,
            armed: true,
        }
    }

    /// Cancel the rollback and publish the route as committed. Call only once
    /// the `RouteBind` frame is successfully enqueued — the writer task owns
    /// retry/teardown from there, so the route must stay bound.
    pub(crate) fn disarm(&mut self) {
        if self.armed {
            self.table.commit(self.slot, self.key);
            self.armed = false;
        }
    }
}

impl Drop for UnboundRouteGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.table.remove_unbound(self.slot, self.key);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn route_slots_bind_once_and_reject_conflicts() {
        let table = RouteTable::new();
        let first = RouteKey {
            actor_id: 7,
            type_hash: 9,
        };
        let second = RouteKey {
            actor_id: 8,
            type_hash: 9,
        };
        let (slot, fresh) = table.slot_for(first).unwrap();
        assert!(fresh);
        assert_eq!(table.slot_for(first), Some((slot, false)));
        assert!(table.bind(slot, first));
        assert!(!table.bind(slot, second));
        assert!(!table.bind(slot + 1, first));
        assert_eq!(table.resolve(slot), Some(first));
    }

    #[test]
    fn reconnect_starts_with_no_stale_slots() {
        let old = RouteTable::new();
        let (slot, _) = old
            .slot_for(RouteKey {
                actor_id: 7,
                type_hash: 9,
            })
            .unwrap();
        let new_connection = RouteTable::new();
        assert_eq!(new_connection.resolve(slot), None);
    }

    #[test]
    fn failed_first_bind_can_be_rolled_back_for_a_safe_retry() {
        let table = RouteTable::new();
        let key = RouteKey {
            actor_id: 7,
            type_hash: 9,
        };
        let (slot, fresh) = table.slot_for(key).unwrap();
        assert!(fresh);
        table.remove_unbound(slot, key);
        assert_eq!(table.resolve(slot), None);
        let (retry_slot, retry_is_fresh) = table.slot_for(key).unwrap();
        assert!(retry_is_fresh);
        assert_ne!(retry_slot, slot);
    }

    #[test]
    fn route_table_has_a_hard_per_connection_limit() {
        let table = RouteTable::with_limit(1);
        let first = RouteKey {
            actor_id: 7,
            type_hash: 9,
        };
        let second = RouteKey {
            actor_id: 8,
            type_hash: 9,
        };
        assert!(table.slot_for(first).is_some());
        assert_eq!(table.slot_for(second), None);
        assert!(!table.bind(2, second));
        assert!(table.bind(1, first), "existing binding remains idempotent");
    }

    /// Slot-id exhaustion must be a terminal, safe dead end: once the
    /// allocator hits `u32::MAX` it must return `None` forever, never wrap
    /// back around to a low id that a still-live route already owns. A
    /// `fetch_add`-based allocator wraps silently past `u32::MAX`, which
    /// would eventually reissue slot `1` (still bound to `early` here) to a
    /// brand-new, unrelated key — letting the peer misroute a compact frame.
    #[test]
    fn next_slot_exhaustion_is_permanent_and_never_wraps_to_a_reusable_slot() {
        let table = RouteTable::new();
        let early = RouteKey {
            actor_id: 1,
            type_hash: 1,
        };
        let (early_slot, _) = table.slot_for(early).unwrap();
        assert_eq!(early_slot, 1);

        // Simulate years of cancel/rollback churn driving the allocator to
        // the brink of exhaustion without needing 4B real routes.
        table.next_slot.store(u32::MAX - 1, Ordering::Relaxed);

        let last_valid = RouteKey {
            actor_id: 2,
            type_hash: 2,
        };
        let (slot, fresh) = table.slot_for(last_valid).unwrap();
        assert!(fresh);
        assert_eq!(slot, u32::MAX - 1);

        let probe = RouteKey {
            actor_id: 99,
            type_hash: 99,
        };
        for _ in 0..8 {
            assert_eq!(
                table.slot_for(probe),
                None,
                "exhausted allocator must not wrap back to a low, still-live slot"
            );
        }
    }

    /// R-3: a dropped-while-armed `UnboundRouteGuard` rolls back the fresh
    /// allocation; a disarmed guard leaves the binding intact. This is the
    /// cancel-safety primitive for `write_routed_actor_ask`'s bind enqueue.
    #[test]
    fn qa_r3_unbound_route_guard_rolls_back_only_while_armed() {
        let table = RouteTable::new();
        let key = RouteKey {
            actor_id: 7,
            type_hash: 9,
        };

        // Armed drop -> rolled back.
        let (slot, fresh) = table.slot_for(key).unwrap();
        assert!(fresh);
        {
            let guard = UnboundRouteGuard::new(&table, slot, key);
            assert_eq!(
                table.resolve(slot),
                Some(key),
                "guard construction must not remove the binding"
            );
            drop(guard); // armed
        }
        assert_eq!(
            table.resolve(slot),
            None,
            "armed guard drop must roll back the fresh allocation"
        );
        let (retry_slot, retry_fresh) = table.slot_for(key).unwrap();
        assert!(retry_fresh, "rolled-back route re-binds fresh");
        assert_ne!(retry_slot, slot);

        // Disarmed drop -> binding stays.
        let (slot2, _) = table.slot_for(key).unwrap();
        assert_eq!(slot2, retry_slot);
        {
            let mut guard = UnboundRouteGuard::new(&table, slot2, key);
            guard.disarm();
            drop(guard); // disarmed
        }
        assert_eq!(
            table.resolve(slot2),
            Some(key),
            "disarmed guard must leave the binding intact"
        );
    }

    #[test]
    fn qa_remote4_committed_slot_for_tracks_bind_commit_and_rollback() {
        let table = RouteTable::new();
        let key = RouteKey {
            actor_id: 42,
            type_hash: 99,
        };
        assert_eq!(table.committed_slot_for(key), None);

        // Uncommitted allocation must NOT appear in `committed_slot_for`.
        let (slot1, fresh1) = table.slot_for(key).unwrap();
        assert!(fresh1);
        assert_eq!(table.committed_slot_for(key), None);
        {
            let guard = UnboundRouteGuard::new(&table, slot1, key);
            assert_eq!(table.committed_slot_for(key), None);
            drop(guard); // armed rollback
        }
        assert_eq!(table.committed_slot_for(key), None);

        // Once disarmed (committed), `committed_slot_for` immediately returns the slot.
        let (slot2, fresh2) = table.slot_for(key).unwrap();
        assert!(fresh2);
        assert_eq!(table.committed_slot_for(key), None);
        {
            let mut guard = UnboundRouteGuard::new(&table, slot2, key);
            guard.disarm();
        }
        assert_eq!(table.committed_slot_for(key), Some(slot2));

        // Receiver-side `bind` is immediately committed.
        let rx_table = RouteTable::new();
        assert!(rx_table.bind(7, key));
        assert_eq!(rx_table.committed_slot_for(key), Some(7));
    }
}
