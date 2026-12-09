# Integration Guide

This guide covers the crate surface that exists in this repository today: built-in TLS bootstrap, peer-aware lookup, and DNS-aware reconnect behavior.

## 1. Bootstrap a node

Use `GossipRegistryHandle::new_with_transport_stack(...)` with the built-in `BuilderTlsBootstrap`.

```toml
[dependencies]
icanact-remote = "*"
bytes = "1"
tokio = { version = "1", features = ["full"] }
```

```rust
use icanact_remote::{
    BuilderTlsBootstrap, GossipConfig, GossipRegistryHandle, SecretKey,
};

async fn make_node() -> icanact_remote::Result<GossipRegistryHandle> {
    GossipRegistryHandle::new_with_transport_stack(
        "127.0.0.1:0".parse().unwrap(),
        SecretKey::generate(),
        Some(GossipConfig::default()),
        BuilderTlsBootstrap,
    )
    .await
}
```

If you need deterministic identities in tests, use `KeyPair::new_for_testing(...)` and pass `keypair.to_secret_key()`.

Stored 32-byte identity seeds and 64-byte wire signatures retain their encoding. Callers passing
concrete Dalek key or signature types should compile against `ed25519-dalek` 3.

## 2. Connect peers and discover an actor

The name resolves the hosting peer. The application supplies the actor ID and type hash
that its receiver dispatches. The example registers an echo handler and checks its reply.

On the receiving registry, install the handler before registering the service name. Once the
name is visible on the sending registry, send the same actor ID and type hash the handler accepts.

```rust
let actor_ref = a.lookup("echo_service").await
    .ok_or_else(|| icanact_remote::GossipError::ActorNotFound("echo_service".into()))?;
actor_ref.tell_actor_frame(ECHO_ACTOR, ECHO_TYPE, Bytes::from_static(b"hello")).await?;
let response = actor_ref.ask_actor_frame(
    ECHO_ACTOR, ECHO_TYPE, Bytes::from_static(b"request"), Duration::from_secs(2),
).await?;
assert_eq!(response.as_ref(), b"request");
```

The [runnable example](../tests/named_actor_delivery.rs) starts both TLS peers, waits for service
discovery, and verifies delivery at the receiver. Run it with `cargo test --test named_actor_delivery`.

## 3. Implementing a custom bootstrap

If you need a different transport bootstrap, implement `RegistryTransportBootstrap`.

Required methods:

- `stack_name()`
- `prepare_config(secret_key, config)`
- `configure_registry(registry, secret_key)`

The built-in TLS bootstrap is implemented by `BuilderTlsBootstrap` in `src/handle_builder.rs` and is the best reference for matching the current code.

## 4. DNS refresh for moving peers

The registry supports swapping in a custom `DnsResolver`, and reconnect paths can refresh DNS after dial failures.

Relevant APIs:

- `registry.set_dns_resolver(...)`
- `handle.set_peer_dns_name(peer_addr, dns_name)`
- `registry.connect_to_peer(&peer_id)`

The test file `tests/dns_refresh_on_dial_failure.rs` shows the current end-to-end behavior.

## 5. Rules for generated code

- Prefer `lookup_peer(&PeerId)` when identity matters.
- Use `lookup(...)` when actor-name discovery is the right abstraction.
- Treat `RemoteActorRef` as the send surface: `tell`, `tell_bytes`, `ask`, `ask_deferred`, typed variants, and streaming helpers.
- Keep `GossipConfig.key_pair` aligned with the `SecretKey` used to bootstrap the node.
- Use `shutdown()` for clean teardown in examples and tests.
