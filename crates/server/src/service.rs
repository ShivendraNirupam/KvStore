//! gRPC handlers for the client API.

use proto::v1::kv_server::Kv;
use proto::v1::{
    DeleteRequest, DeleteResponse, GetRequest, GetResponse, KeyValue, ScanRequest, ScanResponse,
    SetRequest, SetResponse,
};
use tonic::{Request, Response, Status};

use crate::store::{Store, StoreError};

const MAX_KEY_BYTES: usize = 4 * 1024;
const MAX_VALUE_BYTES: usize = 1024 * 1024;
const DEFAULT_SCAN_LIMIT: u32 = 1_000;
const MAX_SCAN_LIMIT: u32 = 10_000;

pub struct KvService {
    store: Store,
}

impl KvService {
    pub fn new(store: Store) -> Self {
        Self { store }
    }
}

fn check_key(key: &[u8]) -> Result<(), Status> {
    if key.is_empty() {
        return Err(Status::invalid_argument("key must not be empty"));
    }
    if key.len() > MAX_KEY_BYTES {
        return Err(Status::invalid_argument(format!(
            "key is longer than {MAX_KEY_BYTES} bytes"
        )));
    }
    Ok(())
}

impl From<StoreError> for Status {
    fn from(e: StoreError) -> Self {
        match &e {
            StoreError::Stopped => Status::unavailable(e.to_string()),
            StoreError::Storage(_) => Status::internal(e.to_string()),
        }
    }
}

#[tonic::async_trait]
impl Kv for KvService {
    async fn get(&self, request: Request<GetRequest>) -> Result<Response<GetResponse>, Status> {
        let key = request.into_inner().key;
        check_key(&key)?;
        let value = self.store.get(key).await?;
        Ok(Response::new(GetResponse { value }))
    }

    async fn set(&self, request: Request<SetRequest>) -> Result<Response<SetResponse>, Status> {
        let SetRequest { key, value } = request.into_inner();
        check_key(&key)?;
        if value.len() > MAX_VALUE_BYTES {
            return Err(Status::invalid_argument(format!(
                "value is longer than {MAX_VALUE_BYTES} bytes"
            )));
        }
        self.store.set(key, value).await?;
        Ok(Response::new(SetResponse {}))
    }

    async fn delete(
        &self,
        request: Request<DeleteRequest>,
    ) -> Result<Response<DeleteResponse>, Status> {
        let key = request.into_inner().key;
        check_key(&key)?;
        self.store.delete(key).await?;
        Ok(Response::new(DeleteResponse {}))
    }

    async fn scan(&self, request: Request<ScanRequest>) -> Result<Response<ScanResponse>, Status> {
        let ScanRequest { start, end, limit } = request.into_inner();
        let limit = match limit {
            0 => DEFAULT_SCAN_LIMIT,
            n => n.min(MAX_SCAN_LIMIT),
        } as usize;
        if !end.is_empty() && end < start {
            return Err(Status::invalid_argument("start must not be after end"));
        }
        let end = (!end.is_empty()).then_some(end);
        let pairs = self
            .store
            .scan(start, end, limit)
            .await?
            .into_iter()
            .map(|(key, value)| KeyValue { key, value })
            .collect();
        Ok(Response::new(ScanResponse { pairs }))
    }
}
