use std::{future::Future, io, net::SocketAddr, time::Duration};

use futures::future::BoxFuture;

const DNS_LOOKUP_TIMEOUT: Duration = Duration::from_secs(5);

/// Injectable DNS resolver for deterministic tests.
///
/// This is only used on control-plane paths (reconnect / dial failure handling),
/// never on the per-message send hot path.
pub trait DnsResolver: Send + Sync + 'static {
    fn lookup<'a>(&'a self, dns: &'a str) -> BoxFuture<'a, io::Result<Vec<SocketAddr>>>;
}

#[derive(Debug, Default)]
pub struct TokioDnsResolver;

async fn lookup_with_timeout<F, I>(timeout_dur: Duration, fut: F) -> io::Result<Vec<SocketAddr>>
where
    F: Future<Output = io::Result<I>>,
    I: IntoIterator<Item = SocketAddr>,
{
    match tokio::time::timeout(timeout_dur, fut).await {
        Ok(Ok(addrs)) => Ok(addrs.into_iter().collect()),
        Ok(Err(err)) => Err(err),
        Err(_) => Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "DNS lookup timed out",
        )),
    }
}

impl DnsResolver for TokioDnsResolver {
    fn lookup<'a>(&'a self, dns: &'a str) -> BoxFuture<'a, io::Result<Vec<SocketAddr>>> {
        Box::pin(async move {
            lookup_with_timeout(DNS_LOOKUP_TIMEOUT, tokio::net::lookup_host(dns)).await
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn lookup_with_timeout_errors_when_dns_hangs() {
        let started = tokio::time::Instant::now();
        let err =
            lookup_with_timeout::<_, Vec<SocketAddr>>(DNS_LOOKUP_TIMEOUT, std::future::pending())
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
}
