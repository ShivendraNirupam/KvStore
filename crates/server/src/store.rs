use std::ops::Bound;
use std::thread;

use ::storage::Engine;
use tokio::sync::{mpsc, oneshot};

type Reply<T> = oneshot::Sender<storage::Result<T>>;

enum Command {
    Get {
        key: Vec<u8>,
        reply: Reply<Option<Vec<u8>>>,
    },
    Set {
        key: Vec<u8>,
        value: Vec<u8>,
        reply: Reply<()>,
    },
    Delete {
        key: Vec<u8>,
        reply: Reply<()>,
    },
    Scan {
        start: Vec<u8>,
        end: Option<Vec<u8>>,
        limit: usize,
        reply: Reply<Vec<(Vec<u8>, Vec<u8>)>>,
    },
}

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("the store task has stopped")]
    Stopped,
    #[error(transparent)]
    Storage(#[from] storage::Error),
}

#[derive(Clone)]
pub struct Store {
    tx: mpsc::Sender<Command>,
}

/// Starts the store on its own OS thread, which owns `engine` from now on.
///
/// Engine calls can block on disk (fsync takes milliseconds), so they must not run on
/// tokio's worker threads, which would stall every other task scheduled there.
pub fn spawn<E: Engine + Send + 'static>(engine: E) -> Store {
    let (tx, rx) = mpsc::channel(1024); // bounded: a full queue makes callers wait
    thread::Builder::new()
        .name("store".into())
        .spawn(move || run(engine, rx))
        .expect("failed to start the store thread");
    Store { tx }
}

/// The thread's loop: takes commands one at a time, so no locks are needed.
/// It ends when every `Store` handle has been dropped.
fn run<E: Engine>(mut engine: E, mut rx: mpsc::Receiver<Command>) {
    while let Some(cmd) = rx.blocking_recv() {
        match cmd {
            Command::Get { key, reply } => {
                let _ = reply.send(engine.get(&key));
            }
            Command::Set { key, value, reply } => {
                let _ = reply.send(engine.set(&key, value));
            }
            Command::Delete { key, reply } => {
                let _ = reply.send(engine.delete(&key));
            }
            Command::Scan {
                start,
                end,
                limit,
                reply,
            } => {
                let range = (
                    Bound::Included(start),
                    end.map_or(Bound::Unbounded, Bound::Excluded),
                );
                let result = engine.scan(range).map(|mut pairs| {
                    pairs.truncate(limit);
                    pairs
                });
                let _ = reply.send(result);
            }
        }
    }
}

impl Store {
    async fn request<T>(&self, make: impl FnOnce(Reply<T>) -> Command) -> Result<T, StoreError> {
        let (reply, answer) = oneshot::channel();
        self.tx
            .send(make(reply))
            .await
            .map_err(|_| StoreError::Stopped)?;
        Ok(answer.await.map_err(|_| StoreError::Stopped)??)
    }

    pub async fn get(&self, key: Vec<u8>) -> Result<Option<Vec<u8>>, StoreError> {
        self.request(|reply| Command::Get { key, reply }).await
    }

    pub async fn set(&self, key: Vec<u8>, value: Vec<u8>) -> Result<(), StoreError> {
        self.request(|reply| Command::Set { key, value, reply })
            .await
    }

    pub async fn delete(&self, key: Vec<u8>) -> Result<(), StoreError> {
        self.request(|reply| Command::Delete { key, reply }).await
    }

    pub async fn scan(
        &self,
        start: Vec<u8>,
        end: Option<Vec<u8>>,
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, StoreError> {
        self.request(|reply| Command::Scan {
            start,
            end,
            limit,
            reply,
        })
        .await
    }
}
