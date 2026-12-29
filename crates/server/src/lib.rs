//! The key-value store server.

pub mod service;
pub mod store;

use std::future::Future;

use proto::v1::kv_server::KvServer;
use storage::Engine;
use tokio::net::TcpListener;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::TcpListenerStream;

/// Serves the API on `listener`, backed by `engine`, until `shutdown` finishes.
pub async fn serve<E: Engine + Send + 'static>(
    listener: TcpListener,
    engine: E,
    shutdown: impl Future<Output = ()>,
) -> Result<(), tonic::transport::Error> {
    let store = store::spawn(engine);

    // Send small RPC frames right away instead of waiting to batch them (turns off Nagle).
    let incoming = TcpListenerStream::new(listener).map(|conn| {
        let conn = conn?;
        conn.set_nodelay(true)?;
        Ok::<_, std::io::Error>(conn)
    });

    tonic::transport::Server::builder()
        .add_service(KvServer::new(service::KvService::new(store)))
        .serve_with_incoming_shutdown(incoming, shutdown)
        .await
}
