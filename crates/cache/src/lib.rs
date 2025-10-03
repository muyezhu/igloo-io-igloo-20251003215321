use std::collections::HashMap;

use arrow::record_batch::RecordBatch;
use tokio::sync::RwLock;

/// Thread-safe in-memory cache for [`RecordBatch`] collections.
#[derive(Default)]
pub struct Cache {
    store: RwLock<HashMap<String, Vec<RecordBatch>>>,
}

impl Cache {
    /// Creates a new [`Cache`].
    pub fn new() -> Self {
        Self {
            store: RwLock::new(HashMap::new()),
        }
    }

    /// Retrieves the [`RecordBatch`]es stored for the provided key, if any.
    pub async fn get(&self, key: &str) -> Option<Vec<RecordBatch>> {
        let guard = self.store.read().await;
        guard.get(key).cloned()
    }

    /// Stores the [`RecordBatch`]es under the provided key, replacing any existing value.
    pub async fn put(&self, key: String, value: Vec<RecordBatch>) {
        let mut guard = self.store.write().await;
        guard.insert(key, value);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{Int32Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};

    use super::*;

    fn sample_record_batch() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, false),
        ]));

        let ids = Arc::new(Int32Array::from(vec![1, 2, 3]));
        let names = Arc::new(StringArray::from(vec!["a", "b", "c"]));

        RecordBatch::try_new(schema, vec![ids, names]).expect("failed to create record batch")
    }

    #[tokio::test]
    async fn test_put_and_get() {
        let cache = Cache::new();
        let batch = sample_record_batch();

        cache.put("users".to_string(), vec![batch.clone()]).await;

        let retrieved = cache.get("users").await.expect("cache miss");
        assert_eq!(retrieved.len(), 1);
        assert_eq!(retrieved[0], batch);

        assert!(cache.get("missing").await.is_none());
    }

    #[tokio::test]
    async fn test_thread_safety() {
        let cache = Arc::new(Cache::new());
        let mut handles = Vec::new();

        for i in 0..10 {
            let cache = Arc::clone(&cache);
            let batch = sample_record_batch();
            handles.push(tokio::spawn(async move {
                let key = format!("key-{}", i % 5);
                cache.put(key.clone(), vec![batch.clone()]).await;
                let _ = cache.get(&key).await;
            }));
        }

        for handle in handles {
            handle.await.expect("task panicked");
        }
    }
}
