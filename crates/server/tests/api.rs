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
