//! The key-value store server.

pub mod service;
pub mod store;

use std::future::Future;

use proto::v1::kv_server::KvServer;
use storage::MemoryEngine;
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;

/// Serves the API on `listener` until `shutdown` finishes.
pub async fn serve(
    listener: TcpListener,
    shutdown: impl Future<Output = ()>,
) -> Result<(), tonic::transport::Error> {
    let store = store::spawn(MemoryEngine::new());
    tonic::transport::Server::builder()
        .add_service(KvServer::new(service::KvService::new(store)))
        .serve_with_incoming_shutdown(TcpListenerStream::new(listener), shutdown)
        .await
}
