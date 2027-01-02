use client::Client;
use storage::MemoryEngine;
use tokio::net::TcpListener;

/// Starts a server on a free port and connects a client to it.
async fn start() -> Client {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(server::serve(
        listener,
        MemoryEngine::new(),
        std::future::pending(),
    ));
    Client::connect(format!("http://{addr}")).await.unwrap()
}

#[tokio::test]
async fn set_get_delete() {
    let mut c = start().await;
    assert_eq!(c.get(b"a").await.unwrap(), None);
    c.set(b"a", b"1").await.unwrap();
    assert_eq!(c.get(b"a").await.unwrap(), Some(b"1".to_vec()));
    c.delete(b"a").await.unwrap();
    assert_eq!(c.get(b"a").await.unwrap(), None);
}

#[tokio::test]
async fn scan_is_ordered_and_bounded() {
    let mut c = start().await;
    for k in ["b", "a", "c"] {
        c.set(k.as_bytes(), b"v").await.unwrap();
    }
    let keys: Vec<Vec<u8>> = c
        .scan(b"a", Some(b"c".as_slice()), 0)
        .await
        .unwrap()
        .into_iter()
        .map(|(k, _)| k)
        .collect();
    assert_eq!(keys, vec![b"a".to_vec(), b"b".to_vec()]);
}

#[tokio::test]
async fn rejects_bad_input() {
    let mut c = start().await;
    let err = c.set(b"", b"v").await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    let big = vec![0u8; 2 * 1024 * 1024];
    let err = c.set(b"k", &big).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
}

/// 64 clients write at once through a real log with fsync on; group commit batches
/// them, and every acknowledged write must be readable afterwards.
#[tokio::test]
async fn concurrent_durable_writes() {
    let dir = tempfile::tempdir().unwrap();
    let (engine, _) =
        storage::DurableEngine::open(&dir.path().join("wal.log"), storage::SyncPolicy::Always)
            .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(server::serve(listener, engine, std::future::pending()));
    let client = Client::connect(format!("http://{addr}")).await.unwrap();

    let mut tasks = tokio::task::JoinSet::new();
    for i in 0..64 {
        let mut c = client.clone();
        tasks.spawn(async move {
            for j in 0..20 {
                let key = format!("k{i}-{j}");
                c.set(key.as_bytes(), key.as_bytes()).await.unwrap();
            }
        });
    }
    tasks.join_all().await;

    let mut c = client;
    for i in 0..64 {
        for j in 0..20 {
            let key = format!("k{i}-{j}");
            assert_eq!(c.get(key.as_bytes()).await.unwrap(), Some(key.into_bytes()));
        }
    }
}

#[tokio::test]
async fn a_backwards_scan_is_rejected_and_harmless() {
    let mut c = start().await;
    c.set(b"k", b"v").await.unwrap();
    let err = c.scan(b"z", Some(b"a".as_slice()), 0).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert_eq!(c.get(b"k").await.unwrap(), Some(b"v".to_vec())); // still serving
}
