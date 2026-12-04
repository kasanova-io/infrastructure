//! Proof-only bounded SDK connection; shared node clients are never reconfigured.
use anyhow::{Context, Result, ensure};
use futures_util::FutureExt;
use kaspa_wrpc_client::client::{
    ConnectOptions, ConnectStrategy, ResolverResult, RpcResolver, WebSocketConfig, WebSocketError,
};
use kaspa_wrpc_client::prelude::NetworkId;
use kaspa_wrpc_client::{KaspaRpcClient, WrpcEncoding};
use std::{
    future::Future,
    panic::AssertUnwindSafe,
    str::FromStr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Notify, Semaphore};

pub(super) const MAX_RPC_BYTES: usize = 8 * 1024 * 1024;
const WORK_LIMIT: Duration = Duration::from_secs(9);
const CLOSE_LIMIT: Duration = Duration::from_secs(1);

/// Deterministic admission, not endpoint discovery: the exact configured URL
/// is returned once. The pinned socket library otherwise reconnects even with
/// ConnectStrategy::Fallback after an established session closes.
struct OneUseUrl {
    url: String,
    used: AtomicBool,
    closed: AtomicBool,
    active_refusals: AtomicUsize,
    close: Notify,
    settled: Notify,
}

impl OneUseUrl {
    fn new(url: String) -> Self {
        Self {
            url,
            used: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            active_refusals: AtomicUsize::new(0),
            close: Notify::new(),
            settled: Notify::new(),
        }
    }
    async fn settle(&self) {
        // Called only after lower-level shutdown has disabled reconnection.
        // Waiting resolvers then fail into the library's stop branch, avoiding
        // its otherwise five-second resolver-error retry sleep/busy loop.
        self.closed.store(true, Ordering::SeqCst);
        self.close.notify_one();
        while self.active_refusals.load(Ordering::SeqCst) != 0 {
            self.settled.notified().await;
        }
    }
}

#[async_trait::async_trait]
impl RpcResolver for OneUseUrl {
    async fn resolve_url(&self) -> ResolverResult {
        if !self.used.swap(true, Ordering::SeqCst) && !self.closed.load(Ordering::SeqCst) {
            return Ok(self.url.clone());
        }
        self.active_refusals.fetch_add(1, Ordering::SeqCst);
        let _active = Refusal {
            count: &self.active_refusals,
            done: &self.settled,
        };
        while !self.closed.load(Ordering::SeqCst) {
            self.close.notified().await;
        }
        Err(WebSocketError::Custom(
            "source proof connection already used".into(),
        ))
    }
}

struct Refusal<'a> {
    count: &'a AtomicUsize,
    done: &'a Notify,
}
impl Drop for Refusal<'_> {
    fn drop(&mut self) {
        self.count.fetch_sub(1, Ordering::SeqCst);
        self.done.notify_one();
    }
}

/// One connection at a time, no waiter queue. An uncertain close retains its
/// permit/client and prevents another proof connection until process shutdown.
#[derive(Clone)]
pub(super) struct ProofRpc {
    gate: Arc<Semaphore>,
    quarantined: Arc<Mutex<Option<KaspaRpcClient>>>,
}

impl Default for ProofRpc {
    fn default() -> Self {
        Self {
            gate: Arc::new(Semaphore::new(1)),
            quarantined: Arc::new(Mutex::new(None)),
        }
    }
}

impl ProofRpc {
    pub(super) async fn run<T, F, Fut>(
        &self,
        configured: &KaspaRpcClient,
        network: &str,
        work: F,
    ) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(KaspaRpcClient) -> Fut + Send + 'static,
        Fut: Future<Output = Result<T>> + Send + 'static,
    {
        self.run_at(
            configured
                .url()
                .context("source proof configured RPC unavailable")?,
            configured.encoding(),
            network,
            WORK_LIMIT,
            work,
        )
        .await
    }

    async fn run_at<T, F, Fut>(
        &self,
        url: String,
        encoding: WrpcEncoding,
        network: &str,
        work_limit: Duration,
        work: F,
    ) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(KaspaRpcClient) -> Fut + Send + 'static,
        Fut: Future<Output = Result<T>> + Send + 'static,
    {
        let permit = self
            .gate
            .clone()
            .try_acquire_owned()
            .context("source proof RPC busy or closure pending")?;
        let network = NetworkId::from_str(network)?;
        // No explicit/default URL may bypass the guard on a later attempt.
        let rpc = KaspaRpcClient::new(encoding, None, None, Some(network), None)?;
        let admission = Arc::new(OneUseUrl::new(url));
        // The high-level SDK connect() would overwrite these bounds with1GiB.
        // Configure/connect the exposed lower-level client instead. No SDK
        // notifier, resolver, subscriptions or scanner is started.
        rpc.rpc_client().configure(WebSocketConfig {
            max_message_size: Some(MAX_RPC_BYTES),
            max_frame_size: Some(MAX_RPC_BYTES),
            accept_unmasked_frames: false,
            resolver: Some(admission.clone()),
            ..Default::default()
        });
        let options = ConnectOptions {
            url: None,
            strategy: ConnectStrategy::Fallback,
            block_async_connect: true,
            connect_timeout: Some(Duration::from_secs(2)),
            ..Default::default()
        };
        let quarantined = self.quarantined.clone();
        // A disconnected HTTP caller drops only the JoinHandle. This operation
        // still owns its deadline, socket and unconditional shutdown to closure.
        tokio::spawn(async move {
            let result = tokio::time::timeout(
                work_limit,
                AssertUnwindSafe(async {
                    rpc.rpc_client()
                        .connect(options)
                        .await
                        .context("source proof RPC connect pending")?;
                    work(rpc.clone()).await
                })
                .catch_unwind(),
            )
            .await;
            let result = match result {
                Ok(Ok(result)) => result,
                Ok(Err(_)) => Err(anyhow::anyhow!("source proof RPC work panicked")),
                Err(_) => Err(anyhow::anyhow!("source proof RPC deadline")),
            };
            close_owned(rpc, permit, quarantined, admission, result).await
        })
        .await
        .context("source proof RPC task failed")?
    }
}

async fn close_owned<T: Send + 'static>(
    rpc: KaspaRpcClient,
    permit: tokio::sync::OwnedSemaphorePermit,
    quarantined: Arc<Mutex<Option<KaspaRpcClient>>>,
    admission: Arc<OneUseUrl>,
    result: Result<T>,
) -> Result<T> {
    // Cleanup has its own owner. A slow close keeps the semaphore, even after
    // the caller receives pending; no optimistic "closed" receipt is invented.
    let closing = tokio::spawn(async move {
        let shutdown = rpc.rpc_client().shutdown().await;
        admission.settle().await;
        match shutdown {
            Ok(()) => {
                drop(permit);
                Ok(())
            }
            Err(_) => {
                *quarantined
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(rpc);
                permit.forget();
                anyhow::bail!("source proof RPC closure unknown")
            }
        }
    });
    await_cleanup(closing).await?;
    result
}

async fn await_cleanup(mut closing: tokio::task::JoinHandle<Result<()>>) -> Result<()> {
    tokio::time::timeout(CLOSE_LIMIT, &mut closing)
        .await
        .context("source proof RPC closure pending")?
        .context("source proof RPC cleanup task failed")??;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::{SinkExt, StreamExt};
    use tokio::net::TcpListener;
    use tokio_tungstenite::{accept_async, tungstenite::Message};

    async fn server(
        oversize: bool,
    ) -> Result<(
        String,
        tokio::task::JoinHandle<Result<()>>,
        tokio::sync::oneshot::Receiver<()>,
    )> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("ws://{}", listener.local_addr()?);
        let (ready, observed) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            let (socket, _) = listener.accept().await?;
            let mut websocket = accept_async(socket).await?;
            let _ = ready.send(());
            if oversize {
                let _ = websocket
                    .send(Message::Binary(vec![0; MAX_RPC_BYTES + 1]))
                    .await;
            }
            loop {
                match tokio::time::timeout(Duration::from_secs(4), websocket.next()).await? {
                    Some(Ok(Message::Close(_))) => {
                        let _ = websocket.close(None).await;
                        break;
                    }
                    Some(Err(_)) | None => break,
                    _ => {}
                }
            }
            ensure!(
                tokio::time::timeout(Duration::from_millis(200), listener.accept())
                    .await
                    .is_err(),
                "proof RPC reconnected"
            );
            Ok(())
        });
        Ok((url, task, observed))
    }

    #[tokio::test]
    async fn normal_and_failed_work_close_connection_and_release_capacity() -> Result<()> {
        for case in 0..3 {
            let pool = ProofRpc::default();
            let (url, server, _) = server(false).await?;
            let result = pool
                .run_at(
                    url,
                    WrpcEncoding::Borsh,
                    "testnet-10",
                    Duration::from_secs(1),
                    move |_| async move {
                        if case == 2 {
                            panic!("explicit cleanup panic fixture")
                        }
                        if case == 1 {
                            anyhow::bail!("explicit test work failure")
                        } else {
                            Ok(42u8)
                        }
                    },
                )
                .await;
            assert_eq!(result.is_err(), case != 0);
            assert_eq!(pool.gate.available_permits(), 1);
            server.await??;
        }
        Ok(())
    }

    #[tokio::test]
    async fn canceled_caller_keeps_deadline_cleanup_and_rejects_second_connection() -> Result<()> {
        let pool = ProofRpc::default();
        let (url, server, ready) = server(false).await?;
        let running = pool.clone();
        let first = tokio::spawn(async move {
            running
                .run_at(
                    url,
                    WrpcEncoding::Borsh,
                    "mainnet",
                    Duration::from_millis(200),
                    |_| async { std::future::pending::<Result<()>>().await },
                )
                .await
        });
        ready.await?;
        first.abort();
        let busy = pool
            .run_at(
                "ws://127.0.0.1:1".into(),
                WrpcEncoding::Borsh,
                "mainnet",
                Duration::from_secs(1),
                |_| async { Ok(()) },
            )
            .await;
        assert!(busy.is_err());
        server.await??;
        assert_eq!(pool.gate.available_permits(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn oversized_frame_fails_before_sdk_decode_and_connection_closes() -> Result<()> {
        use kaspa_rpc_core::api::rpc::RpcApi;
        let pool = ProofRpc::default();
        let (url, server, _) = server(true).await?;
        let result = pool
            .run_at(
                url,
                WrpcEncoding::Borsh,
                "testnet-10",
                Duration::from_secs(1),
                |rpc| async move {
                    rpc.get_server_info().await?;
                    Ok(())
                },
            )
            .await;
        assert!(result.is_err());
        server.await??;
        assert_eq!(pool.gate.available_permits(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn initial_failure_releases_capacity_without_reconnecting() -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("ws://{}", listener.local_addr()?);
        drop(listener);
        let pool = ProofRpc::default();
        assert!(
            pool.run_at(
                url,
                WrpcEncoding::Borsh,
                "mainnet",
                Duration::from_secs(3),
                |_| async { Ok(()) }
            )
            .await
            .is_err()
        );
        assert_eq!(pool.gate.available_permits(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn canceled_caller_during_connect_closes_the_single_pending_tcp_connection() -> Result<()>
    {
        use tokio::io::AsyncReadExt;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("ws://{}", listener.local_addr()?);
        let (ready, observed) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await?;
            let _ = ready.send(());
            let mut bytes = [0u8; 2048];
            tokio::time::timeout(Duration::from_secs(4), async {
                while socket.read(&mut bytes).await? != 0 {}
                Ok::<_, std::io::Error>(())
            })
            .await??;
            ensure!(
                tokio::time::timeout(Duration::from_millis(200), listener.accept())
                    .await
                    .is_err(),
                "proof connect retried"
            );
            Ok::<_, anyhow::Error>(())
        });
        let pool = ProofRpc::default();
        let running = pool.clone();
        let caller = tokio::spawn(async move {
            running
                .run_at(
                    url,
                    WrpcEncoding::Borsh,
                    "testnet-10",
                    Duration::from_secs(3),
                    |_| async { Ok(()) },
                )
                .await
        });
        observed.await?;
        caller.abort();
        server.await??;
        tokio::time::timeout(Duration::from_millis(500), async {
            while pool.gate.available_permits() != 1 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await?;
        Ok(())
    }

    #[tokio::test]
    async fn unknown_cleanup_keeps_owner_and_capacity_until_positive_completion() -> Result<()> {
        let gate = Arc::new(Semaphore::new(1));
        let permit = gate.clone().try_acquire_owned()?;
        let (release, wait) = tokio::sync::oneshot::channel();
        let cleanup = tokio::spawn(async move {
            wait.await?;
            drop(permit);
            Ok(())
        });
        assert!(await_cleanup(cleanup).await.is_err());
        assert_eq!(gate.available_permits(), 0);
        release.send(()).unwrap();
        tokio::time::timeout(Duration::from_millis(500), async {
            while gate.available_permits() != 1 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await?;
        Ok(())
    }
}
