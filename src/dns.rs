use std::{
    future::Future,
    io,
    net::SocketAddr,
    sync::{Arc, LazyLock},
    time::Duration,
};

use futures::future::BoxFuture;
use tokio::sync::Semaphore;

const DNS_LOOKUP_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_CONCURRENT_DNS_LOOKUPS: usize = 16;

/// Process-wide concurrency limiter for `tokio::net::lookup_host`.
///
/// `lookup_host` delegates to Tokio's blocking pool, which cannot be cancelled
/// when a caller times out. Holding an owned permit inside the spawned resolver
/// task until `lookup_host` actually completes bounds the number of in-flight
/// (including timed-out) blocking DNS tasks so slow or unreachable DNS servers
/// cannot exhaust Tokio's blocking pool.
static DNS_LOOKUP_LIMITER: LazyLock<Arc<Semaphore>> =
    LazyLock::new(|| Arc::new(Semaphore::new(MAX_CONCURRENT_DNS_LOOKUPS)));

/// Injectable DNS resolver for deterministic tests.
///
/// This is only used on control-plane paths (reconnect / dial failure handling),
/// never on the per-message send hot path.
pub trait DnsResolver: Send + Sync + 'static {
    fn lookup<'a>(&'a self, dns: &'a str) -> BoxFuture<'a, io::Result<Vec<SocketAddr>>>;
}

#[derive(Debug, Default)]
pub struct TokioDnsResolver;

async fn lookup_with_limit<F, Fut, I>(
    limiter: &Arc<Semaphore>,
    timeout_dur: Duration,
    start_lookup: F,
) -> io::Result<Vec<SocketAddr>>
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: Future<Output = io::Result<I>> + Send + 'static,
    I: IntoIterator<Item = SocketAddr> + Send + 'static,
{
    let deadline = tokio::time::Instant::now() + timeout_dur;

    let permit = match tokio::time::timeout_at(deadline, Arc::clone(limiter).acquire_owned()).await
    {
        Ok(Ok(permit)) => permit,
        Ok(Err(_)) => {
            return Err(io::Error::other("DNS lookup limiter closed"));
        }
        Err(_) => {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "DNS lookup timed out waiting for resolver capacity",
            ));
        }
    };

    // Keep the owned permit alive inside the detached task until `start_lookup`
    // completes, even if the caller times out or drops this future.
    let task = tokio::spawn(async move {
        let _permit = permit;
        start_lookup()
            .await
            .map(|addrs| addrs.into_iter().collect::<Vec<SocketAddr>>())
    });

    match tokio::time::timeout_at(deadline, task).await {
        Ok(Ok(result)) => result,
        Ok(Err(join_err)) => Err(io::Error::other(format!(
            "DNS lookup task failed: {join_err}"
        ))),
        Err(_) => Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "DNS lookup timed out",
        )),
    }
}

impl DnsResolver for TokioDnsResolver {
    fn lookup<'a>(&'a self, dns: &'a str) -> BoxFuture<'a, io::Result<Vec<SocketAddr>>> {
        let dns = dns.to_owned();
        Box::pin(async move {
            lookup_with_limit(&DNS_LOOKUP_LIMITER, DNS_LOOKUP_TIMEOUT, move || {
                tokio::net::lookup_host(dns)
            })
            .await
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Notify;

    #[tokio::test(start_paused = true)]
    async fn lookup_with_timeout_errors_when_dns_hangs() {
        let limiter = Arc::new(Semaphore::new(2));
        let started = tokio::time::Instant::now();
        let err = lookup_with_limit(&limiter, DNS_LOOKUP_TIMEOUT, || {
            std::future::pending::<io::Result<Vec<SocketAddr>>>()
        })
        .await
        .expect_err("hung DNS query must time out");
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
        assert!(started.elapsed() >= DNS_LOOKUP_TIMEOUT);
    }

    #[tokio::test]
    async fn tokio_dns_resolver_resolves_literal_socket_addr() {
        let resolver = TokioDnsResolver;
        let addrs = resolver
            .lookup("127.0.0.1:443")
            .await
            .expect("literal IPv4 socket address must resolve");
        assert_eq!(addrs, vec!["127.0.0.1:443".parse::<SocketAddr>().unwrap()]);
    }

    #[tokio::test(start_paused = true)]
    async fn timed_out_hung_lookups_stay_bounded_and_do_not_spawn_unbounded_tasks() {
        let cap = 2usize;
        let limiter = Arc::new(Semaphore::new(cap));
        let started = Arc::new(AtomicUsize::new(0));
        let active = Arc::new(AtomicUsize::new(0));
        let release = Arc::new(Notify::new());

        for _ in 0..6 {
            let started_c = Arc::clone(&started);
            let active_c = Arc::clone(&active);
            let release_c = Arc::clone(&release);
            let err = lookup_with_limit(&limiter, Duration::from_millis(50), move || async move {
                started_c.fetch_add(1, Ordering::AcqRel);
                active_c.fetch_add(1, Ordering::AcqRel);
                release_c.notified().await;
                active_c.fetch_sub(1, Ordering::AcqRel);
                Ok::<Vec<SocketAddr>, io::Error>(vec![])
            })
            .await
            .expect_err("hung lookup must time out");
            assert_eq!(err.kind(), io::ErrorKind::TimedOut);
        }

        assert_eq!(
            started.load(Ordering::Acquire),
            cap,
            "must never spawn more than cap={cap} underlying hung resolver tasks"
        );
        assert_eq!(
            active.load(Ordering::Acquire),
            cap,
            "permits must remain held while underlying hung lookups are still running"
        );
        assert_eq!(limiter.available_permits(), 0);

        // Once the hung tasks eventually complete, permits are returned and new
        // lookups succeed again.
        release.notify_waiters();
        for _ in 0..10 {
            if limiter.available_permits() == cap {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(active.load(Ordering::Acquire), 0);
        assert_eq!(limiter.available_permits(), cap);

        let expected: SocketAddr = "127.0.0.1:443".parse().unwrap();
        let resolved = lookup_with_limit(&limiter, Duration::from_millis(50), move || async move {
            Ok::<Vec<SocketAddr>, io::Error>(vec![expected])
        })
        .await
        .expect("lookup must succeed once hung resolver tasks finish");
        assert_eq!(resolved, vec![expected]);
    }
}
