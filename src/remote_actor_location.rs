use crate::{GossipNodeId, RegistrationPriority, current_timestamp, current_timestamp_nanos};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

/// Domain-separation prefix for Ed25519 actor claim signatures (`ActorClaimStamp`).
const ACTOR_CLAIM_DOMAIN_V1: &[u8] = b"icanact-actor-claim-v1\0";

/// `ActorClaimStamp::signed_ip_kind` value when no concrete IP is locked
/// (wildcard/unspecified `0.0.0.0` or `[::]`, multicast, or removal stamps).
/// Allows hop-1 `resolve_remote_actor_addr` IP repair while keeping `signed_port`
/// cryptographically locked across multi-hop relays.
pub const SIGNED_IP_KIND_NONE: u8 = 0;
/// `ActorClaimStamp::signed_ip_kind` value when a concrete IPv4 address is
/// cryptographically locked in `signed_ip[..4]`.
pub const SIGNED_IP_KIND_V4: u8 = 4;
/// `ActorClaimStamp::signed_ip_kind` value when a concrete IPv6 address is
/// cryptographically locked in `signed_ip[..16]`.
pub const SIGNED_IP_KIND_V6: u8 = 6;

const CLAIM_SIGNING_FIXED_LEN: usize =
    ACTOR_CLAIM_DOMAIN_V1.len() + 1 + 4 + 32 + 8 + 16 + 8 + 2 + 1 + 16;
const CLAIM_STACK_BUF_LEN: usize = 512;

/// Fixed-size, `Copy`, zero-heap-allocation owner-authenticated causal stamp
/// replacing per-actor `BTreeMap`-backed `VectorClock`s.
#[derive(Archive, RkyvSerialize, RkyvDeserialize, Debug, Clone, Copy, PartialEq, Eq)]
#[rkyv(derive(Debug))]
pub struct ActorClaimStamp {
    pub owner_node_id: GossipNodeId,
    pub wall_time_ns: u64,
    pub boot_id: [u8; 16],
    pub seq: u64,
    pub is_removed: bool,
    pub signed_port: u16,
    pub signed_ip_kind: u8,
    pub signed_ip: [u8; 16],
    pub signature: [u8; 64],
}

impl ActorClaimStamp {
    /// Encode a socket address into `(signed_port, signed_ip_kind, signed_ip)`.
    /// Unspecified (`0.0.0.0`, `[::]`) and multicast IPs map to
    /// `SIGNED_IP_KIND_NONE` so hop-1 IP repair preserves signature validity
    /// across multi-hop relays while still locking `signed_port`.
    #[inline]
    pub fn encode_signed_addr(addr: SocketAddr) -> (u16, u8, [u8; 16]) {
        let port = addr.port();
        match addr.ip() {
            IpAddr::V4(v4) if v4.is_unspecified() || v4.is_multicast() => {
                (port, SIGNED_IP_KIND_NONE, [0u8; 16])
            }
            IpAddr::V6(v6) if v6.is_unspecified() || v6.is_multicast() => {
                (port, SIGNED_IP_KIND_NONE, [0u8; 16])
            }
            IpAddr::V4(v4) => {
                let mut ip = [0u8; 16];
                ip[..4].copy_from_slice(&v4.octets());
                (port, SIGNED_IP_KIND_V4, ip)
            }
            IpAddr::V6(v6) => (port, SIGNED_IP_KIND_V6, v6.octets()),
        }
    }

    /// Construct an unsigned `ActorAdded` stamp (used by `new_with_peer` before
    /// `GossipRegistry::register_actor_with_priority` signs it with the node's keypair).
    #[inline]
    pub fn unsigned_add(owner_node_id: GossipNodeId, addr: SocketAddr, wall_time_ns: u64) -> Self {
        let (signed_port, signed_ip_kind, signed_ip) = Self::encode_signed_addr(addr);
        Self {
            owner_node_id,
            wall_time_ns,
            boot_id: [0u8; 16],
            seq: 0,
            is_removed: false,
            signed_port,
            signed_ip_kind,
            signed_ip,
            signature: [0u8; 64],
        }
    }

    /// Construct an unsigned observer `PeerDeath` removal stamp referencing the
    /// reaped actor's `(owner_node_id, wall_time_ns, boot_id, seq)`.
    /// Because `signature` is all-zero, this can NEVER be classified as an
    /// owner `ExplicitUnregister`, and any valid owner-signed `ActorAdded` from
    /// a new `boot_id` or newer `(wall_time_ns, seq)` supersedes it across all hops.
    #[inline]
    pub fn unsigned_peer_death(
        owner_node_id: GossipNodeId,
        wall_time_ns: u64,
        boot_id: [u8; 16],
        seq: u64,
    ) -> Self {
        Self {
            owner_node_id,
            wall_time_ns,
            boot_id,
            seq,
            is_removed: true,
            signed_port: 0,
            signed_ip_kind: SIGNED_IP_KIND_NONE,
            signed_ip: [0u8; 16],
            signature: [0u8; 64],
        }
    }

    /// Sign an `ActorAdded` claim with the owner's Ed25519 keypair.
    pub fn sign_add(
        key_pair: &crate::KeyPair,
        name: &str,
        addr: SocketAddr,
        wall_time_ns: u64,
        boot_id: [u8; 16],
        seq: u64,
    ) -> Self {
        let owner_node_id = key_pair.peer_id().to_node_id();
        let (signed_port, signed_ip_kind, signed_ip) = Self::encode_signed_addr(addr);
        let mut stamp = Self {
            owner_node_id,
            wall_time_ns,
            boot_id,
            seq,
            is_removed: false,
            signed_port,
            signed_ip_kind,
            signed_ip,
            signature: [0u8; 64],
        };
        let sig = with_claim_signing_bytes(name, &stamp, |msg| key_pair.sign(msg));
        stamp.signature = sig.to_bytes();
        stamp
    }

    /// Sign an owner `ExplicitUnregister` removal claim (`is_removed = true`).
    pub fn sign_remove(
        key_pair: &crate::KeyPair,
        name: &str,
        wall_time_ns: u64,
        boot_id: [u8; 16],
        seq: u64,
    ) -> Self {
        let owner_node_id = key_pair.peer_id().to_node_id();
        let mut stamp = Self {
            owner_node_id,
            wall_time_ns,
            boot_id,
            seq,
            is_removed: true,
            signed_port: 0,
            signed_ip_kind: SIGNED_IP_KIND_NONE,
            signed_ip: [0u8; 16],
            signature: [0u8; 64],
        };
        let sig = with_claim_signing_bytes(name, &stamp, |msg| key_pair.sign(msg));
        stamp.signature = sig.to_bytes();
        stamp
    }

    /// True when this stamp carries a non-zero Ed25519 signature.
    #[inline]
    pub fn is_signed(&self) -> bool {
        self.signature != [0u8; 64]
    }

    /// Deterministic `O(1)` total-ordering key used BEFORE cryptographic
    /// verification to reject stale/duplicate claims in ~2 ns.
    /// `is_removed: true > false` gives remove-wins on exact ties.
    #[inline]
    pub fn ordering_key(&self) -> (u64, u64, [u8; 16], GossipNodeId, bool) {
        (
            self.wall_time_ns,
            self.seq,
            self.boot_id,
            self.owner_node_id,
            self.is_removed,
        )
    }

    /// Check whether `addr` satisfies the cryptographically signed port/IP
    /// constraints of this stamp.
    #[inline]
    pub fn matches_addr(&self, addr: SocketAddr) -> bool {
        if addr.port() != self.signed_port {
            return false;
        }
        match self.signed_ip_kind {
            SIGNED_IP_KIND_NONE => self.signed_ip == [0u8; 16],
            SIGNED_IP_KIND_V4 => {
                self.signed_ip[4..] == [0u8; 12]
                    && matches!(
                        addr.ip(),
                        IpAddr::V4(v4)
                            if v4 == Ipv4Addr::new(
                                self.signed_ip[0],
                                self.signed_ip[1],
                                self.signed_ip[2],
                                self.signed_ip[3],
                            )
                    )
            }
            SIGNED_IP_KIND_V6 => {
                matches!(addr.ip(), IpAddr::V6(v6) if v6 == Ipv6Addr::from(self.signed_ip))
            }
            _ => false,
        }
    }

    /// Strictly verify the Ed25519 signature over the canonical claim bytes
    /// using `VerifyingKey::verify_strict`. Uses a 512-byte stack buffer for
    /// names up to ~400 bytes (zero heap allocations).
    pub fn verify_signature(&self, name: &str) -> bool {
        if !self.is_signed() {
            return false;
        }
        match self.signed_ip_kind {
            SIGNED_IP_KIND_NONE if self.signed_ip != [0u8; 16] => return false,
            SIGNED_IP_KIND_V4 if self.signed_ip[4..] != [0u8; 12] => return false,
            SIGNED_IP_KIND_NONE | SIGNED_IP_KIND_V4 | SIGNED_IP_KIND_V6 => {}
            _ => return false,
        }
        let Ok(verifying_key) = self.owner_node_id.to_verifying_key() else {
            return false;
        };
        let sig = ed25519_dalek::Signature::from_bytes(&self.signature);
        with_claim_signing_bytes(name, self, |msg| {
            verifying_key.verify_strict(msg, &sig).is_ok()
        })
    }
}

#[inline]
fn write_claim_signing_bytes(out: &mut [u8], name: &str, stamp: &ActorClaimStamp) -> usize {
    let name_bytes = name.as_bytes();
    let mut pos = 0usize;
    let mut push = |src: &[u8]| {
        out[pos..pos + src.len()].copy_from_slice(src);
        pos += src.len();
    };
    push(ACTOR_CLAIM_DOMAIN_V1);
    push(&[u8::from(stamp.is_removed)]);
    push(&(name_bytes.len() as u32).to_le_bytes());
    push(name_bytes);
    push(stamp.owner_node_id.as_bytes());
    push(&stamp.wall_time_ns.to_le_bytes());
    push(&stamp.boot_id);
    push(&stamp.seq.to_le_bytes());
    push(&stamp.signed_port.to_le_bytes());
    push(&[stamp.signed_ip_kind]);
    push(&stamp.signed_ip);
    pos
}

#[inline]
fn with_claim_signing_bytes<R>(
    name: &str,
    stamp: &ActorClaimStamp,
    f: impl FnOnce(&[u8]) -> R,
) -> R {
    let total = CLAIM_SIGNING_FIXED_LEN.saturating_add(name.len());
    if total <= CLAIM_STACK_BUF_LEN {
        let mut buf = [0u8; CLAIM_STACK_BUF_LEN];
        let written = write_claim_signing_bytes(&mut buf, name, stamp);
        f(&buf[..written])
    } else {
        let mut buf = vec![0u8; total];
        let written = write_claim_signing_bytes(&mut buf, name, stamp);
        f(&buf[..written])
    }
}

/// Location of a remote actor - includes both address and hosting peer
/// For remote actors, we need to know their address and which peer is hosting them
#[derive(Archive, RkyvSerialize, RkyvDeserialize, Debug, Clone, PartialEq)]
pub struct RemoteActorLocation {
    pub address: String,                // Use String for rkyv serialization
    pub peer_id: crate::PeerId,         // Which peer is hosting this actor
    pub node_id: GossipNodeId,          // Node ID of the actor owner
    pub claim_stamp: ActorClaimStamp,   // Fixed-size, Copy, owner-signed causal stamp
    pub wall_clock_time: u64,           // Still needed for TTL calculations
    pub priority: RegistrationPriority, // Registration priority for propagation
    pub local_registration_time: u128,  // Precise registration time for timing measurements
    pub metadata: Vec<u8>,              // Optional metadata (e.g., serialized ActorId)
}

impl RemoteActorLocation {
    /// Generate a deterministic fallback GossipNodeId from PeerId using SHA-256
    fn generate_fallback_node_id(peer_id: &crate::PeerId) -> GossipNodeId {
        use sha2::{Digest, Sha256};

        // Create a deterministic hash from the peer_id string representation
        let mut hasher = Sha256::new();
        hasher.update(format!("fallback_node_id:{}", peer_id));
        let hash_result = hasher.finalize();

        // Derive a deterministic, guaranteed-valid Ed25519 curve point from the
        // SHA-256 seed instead of passing raw hash bytes (which fail curve
        // decompression ~50% of the time).
        let mut seed_bytes = [0u8; 32];
        seed_bytes.copy_from_slice(&hash_result[..32]);
        let verifying_key = ed25519_dalek::SigningKey::from_bytes(&seed_bytes).verifying_key();

        GossipNodeId::from_bytes(verifying_key.as_bytes())
            .expect("Ed25519 verifying key bytes should always be valid GossipNodeId bytes")
    }

    /// Derive the `GossipNodeId` for a peer from its verifying key, falling
    /// back to a deterministic hash if the key cannot be converted.
    fn derive_node_id(peer_id: &crate::PeerId) -> GossipNodeId {
        peer_id
            .to_verifying_key()
            .ok()
            .and_then(|key| GossipNodeId::from_bytes(key.as_bytes()).ok())
            .unwrap_or_else(|| {
                tracing::warn!(
                    "Failed to convert PeerId to GossipNodeId for {}, using deterministic fallback",
                    peer_id
                );
                Self::generate_fallback_node_id(peer_id)
            })
    }

    /// Create a new RemoteActorLocation with peer_id
    pub fn new_with_peer(address: SocketAddr, peer_id: crate::PeerId) -> Self {
        let node_id = Self::derive_node_id(&peer_id);

        Self {
            address: address.to_string(),
            peer_id,
            node_id,
            claim_stamp: ActorClaimStamp::unsigned_add(node_id, address, 0),
            wall_clock_time: current_timestamp(),
            priority: RegistrationPriority::Normal,
            local_registration_time: u128::from(current_timestamp_nanos()),
            metadata: Vec::new(),
        }
    }

    /// Create a new RemoteActorLocation with peer_id and metadata
    pub fn new_with_metadata(
        address: SocketAddr,
        peer_id: crate::PeerId,
        metadata: Vec<u8>,
    ) -> Self {
        let node_id = Self::derive_node_id(&peer_id);

        Self {
            address: address.to_string(),
            peer_id,
            node_id,
            claim_stamp: ActorClaimStamp::unsigned_add(node_id, address, 0),
            wall_clock_time: current_timestamp(),
            priority: RegistrationPriority::Normal,
            local_registration_time: u128::from(current_timestamp_nanos()),
            metadata,
        }
    }

    /// Sign this location's `ActorClaimStamp` with the owner's `KeyPair`.
    pub fn sign_claim(
        &mut self,
        key_pair: &crate::KeyPair,
        name: &str,
        wall_time_ns: u64,
        boot_id: [u8; 16],
        seq: u64,
    ) {
        let addr = self
            .address
            .parse::<SocketAddr>()
            .unwrap_or_else(|_| SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0));
        self.claim_stamp =
            ActorClaimStamp::sign_add(key_pair, name, addr, wall_time_ns, boot_id, seq);
    }

    /// Get the socket address as a SocketAddr
    pub fn socket_addr(&self) -> Result<SocketAddr, std::net::AddrParseError> {
        self.address.parse()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_actor_location_new() {
        let addr: SocketAddr = "127.0.0.1:8080".parse().unwrap();
        let peer_id = crate::KeyPair::new_for_testing("test_peer").peer_id();
        let location = RemoteActorLocation::new_with_peer(addr, peer_id);

        assert_eq!(location.address, addr.to_string());
        assert_eq!(location.priority, RegistrationPriority::Normal);
        assert!(location.wall_clock_time > 0);
        assert!(location.local_registration_time > 0);
    }

    #[test]
    fn test_actor_location_clone() {
        let addr: SocketAddr = "127.0.0.1:8080".parse().unwrap();
        let peer_id = crate::KeyPair::new_for_testing("test_peer").peer_id();
        let location = RemoteActorLocation::new_with_peer(addr, peer_id);
        let cloned = location.clone();

        assert_eq!(location.address, cloned.address);
        assert_eq!(location.wall_clock_time, cloned.wall_clock_time);
        assert_eq!(location.priority, cloned.priority);
        assert_eq!(
            location.local_registration_time,
            cloned.local_registration_time
        );
        assert_eq!(location.claim_stamp, cloned.claim_stamp);
    }

    #[test]
    fn test_actor_location_equality() {
        let addr: SocketAddr = "127.0.0.1:8080".parse().unwrap();

        // Create with specific values to test equality
        let peer_id = crate::KeyPair::new_for_testing("test_peer").peer_id();
        let node_id = peer_id
            .to_verifying_key()
            .ok()
            .and_then(|key| GossipNodeId::from_bytes(key.as_bytes()).ok())
            .unwrap_or_else(|| GossipNodeId::from_bytes(&[0u8; 32]).unwrap());
        let location1 = RemoteActorLocation {
            address: addr.to_string(),
            peer_id: peer_id.clone(),
            node_id,
            claim_stamp: ActorClaimStamp::unsigned_add(node_id, addr, 1000),
            wall_clock_time: 1000,
            priority: RegistrationPriority::Normal,
            local_registration_time: 1000,
            metadata: vec![1, 2, 3],
        };
        let location2 = RemoteActorLocation {
            address: addr.to_string(),
            peer_id: peer_id.clone(),
            node_id,
            claim_stamp: ActorClaimStamp::unsigned_add(node_id, addr, 1000),
            wall_clock_time: 1000,
            priority: RegistrationPriority::Normal,
            local_registration_time: 1000,
            metadata: vec![1, 2, 3],
        };
        assert_eq!(location1, location2);

        // Different timestamps should make them unequal
        let location3 = RemoteActorLocation {
            address: addr.to_string(),
            peer_id: peer_id.clone(),
            node_id,
            claim_stamp: ActorClaimStamp::unsigned_add(node_id, addr, 1000),
            wall_clock_time: 1001,
            priority: RegistrationPriority::Normal,
            local_registration_time: 1000,
            metadata: vec![1, 2, 3],
        };
        assert_ne!(location1, location3);

        // Different address should make them unequal
        let addr2: SocketAddr = "127.0.0.1:8081".parse().unwrap();
        let location4 = RemoteActorLocation {
            address: addr2.to_string(),
            peer_id,
            node_id,
            claim_stamp: ActorClaimStamp::unsigned_add(node_id, addr2, 1000),
            wall_clock_time: 1000,
            priority: RegistrationPriority::Normal,
            local_registration_time: 1000,
            metadata: vec![1, 2, 3],
        };
        assert_ne!(location1, location4);
    }

    #[test]
    fn test_actor_location_debug() {
        let addr: SocketAddr = "127.0.0.1:8080".parse().unwrap();
        let peer_id = crate::KeyPair::new_for_testing("test_peer").peer_id();
        let location = RemoteActorLocation::new_with_peer(addr, peer_id);
        let debug_str = format!("{:?}", location);

        assert!(debug_str.contains("RemoteActorLocation"));
        assert!(debug_str.contains("127.0.0.1:8080"));
        assert!(debug_str.contains("priority"));
    }

    #[test]
    fn test_actor_location_serialization() {
        let addr: SocketAddr = "127.0.0.1:8080".parse().unwrap();
        let kp = crate::KeyPair::new_for_testing("test_peer");
        let mut location = RemoteActorLocation::new_with_peer(addr, kp.peer_id());
        location.sign_claim(&kp, "svc.orders", 123_456_789, [7u8; 16], 1);

        let serialized = rkyv::to_bytes::<rkyv::rancor::Error>(&location).unwrap();
        let deserialized: RemoteActorLocation =
            rkyv::from_bytes::<RemoteActorLocation, rkyv::rancor::Error>(&serialized).unwrap(); // ALLOW_RKYV_FROM_BYTES

        assert_eq!(location, deserialized);
        assert!(deserialized.claim_stamp.verify_signature("svc.orders"));
        assert!(deserialized.claim_stamp.matches_addr(addr));
        assert!(!deserialized.claim_stamp.verify_signature("svc.other"));
    }

    #[test]
    fn test_actor_location_with_metadata() {
        let addr: SocketAddr = "127.0.0.1:8080".parse().unwrap();
        let metadata = vec![0x12, 0x34, 0x56, 0x78];
        let peer_id = crate::KeyPair::new_for_testing("test_peer").peer_id();
        let location = RemoteActorLocation::new_with_metadata(addr, peer_id, metadata.clone());

        assert_eq!(location.address, addr.to_string());
        assert_eq!(location.metadata, metadata);
        assert_eq!(location.priority, RegistrationPriority::Normal);
        assert!(location.wall_clock_time > 0);

        // Test serialization with metadata
        let serialized = rkyv::to_bytes::<rkyv::rancor::Error>(&location).unwrap();
        let deserialized: RemoteActorLocation =
            rkyv::from_bytes::<RemoteActorLocation, rkyv::rancor::Error>(&serialized).unwrap(); // ALLOW_RKYV_FROM_BYTES

        assert_eq!(location.metadata, deserialized.metadata);
    }

    #[test]
    fn test_claim_stamp_wildcard_vs_concrete_ip_binding() {
        let kp = crate::KeyPair::new_for_testing("wildcard-test");
        let wildcard: SocketAddr = "0.0.0.0:9000".parse().unwrap();
        let repaired: SocketAddr = "10.0.0.5:9000".parse().unwrap();
        let wrong_port: SocketAddr = "10.0.0.5:9001".parse().unwrap();

        let stamp = ActorClaimStamp::sign_add(&kp, "svc.nat", wildcard, 42, [1u8; 16], 1);
        assert_eq!(stamp.signed_ip_kind, SIGNED_IP_KIND_NONE);
        assert!(stamp.verify_signature("svc.nat"));
        assert!(stamp.matches_addr(wildcard));
        assert!(stamp.matches_addr(repaired));
        assert!(!stamp.matches_addr(wrong_port));

        let concrete_stamp =
            ActorClaimStamp::sign_add(&kp, "svc.fixed", repaired, 43, [1u8; 16], 2);
        assert_eq!(concrete_stamp.signed_ip_kind, SIGNED_IP_KIND_V4);
        assert!(concrete_stamp.verify_signature("svc.fixed"));
        assert!(concrete_stamp.matches_addr(repaired));
        assert!(!concrete_stamp.matches_addr("10.0.0.6:9000".parse().unwrap()));
        assert!(!concrete_stamp.matches_addr(wrong_port));
    }
}
