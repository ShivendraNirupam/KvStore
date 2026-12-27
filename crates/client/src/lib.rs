//! Client library for the key-value store.

pub mod bench;

use proto::v1::kv_client::KvClient;
use proto::v1::{DeleteRequest, GetRequest, ScanRequest, SetRequest};
use tonic::Status;
use tonic::transport::Channel;

/// A connection to one server. Clones share the same HTTP/2 connection.
#[derive(Clone)]
pub struct Client {
    inner: KvClient<Channel>,
}

impl Client {
    /// Connects to `addr`, for example `http://127.0.0.1:7000`.
    pub async fn connect(addr: String) -> Result<Self, tonic::transport::Error> {
        Ok(Self {
            inner: KvClient::connect(addr).await?,
        })
    }

    pub async fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, Status> {
        let response = self.inner.get(GetRequest { key: key.to_vec() }).await?;
        Ok(response.into_inner().value)
    }

    pub async fn set(&mut self, key: &[u8], value: &[u8]) -> Result<(), Status> {
        self.inner
            .set(SetRequest {
                key: key.to_vec(),
                value: value.to_vec(),
            })
            .await?;
        Ok(())
    }

    pub async fn delete(&mut self, key: &[u8]) -> Result<(), Status> {
        self.inner
            .delete(DeleteRequest { key: key.to_vec() })
            .await?;
        Ok(())
    }

    /// Keys in `[start, end)`; `None` means no upper bound. `limit` 0 = server default.
    pub async fn scan(
        &mut self,
        start: &[u8],
        end: Option<&[u8]>,
        limit: u32,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, Status> {
        let request = ScanRequest {
            start: start.to_vec(),
            end: end.map(<[u8]>::to_vec).unwrap_or_default(),
            limit,
        };
        let pairs = self.inner.scan(request).await?.into_inner().pairs;
        Ok(pairs.into_iter().map(|kv| (kv.key, kv.value)).collect())
    }
}
