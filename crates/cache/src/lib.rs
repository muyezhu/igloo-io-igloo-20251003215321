//! In-memory cache for RecordBatches.

use arrow::record_batch::RecordBatch;
use std::collections::HashMap;
use tokio::sync::RwLock;

/// A thread-safe, in-memory cache for storing and retrieving `RecordBatch`es.
///
/// The cache uses a `tokio::sync::RwLock` to protect a `std::collections::HashMap`,
/// allowing for concurrent read and write access.
#[derive(Debug)]
pub struct Cache {
    store: RwLock<HashMap<String, Vec<RecordBatch>>>,
}

impl Cache {
    /// Creates a new, empty `Cache`.
    ///
    /// # Returns
    ///
    /// A new `Cache` instance.
    pub fn new() -> Self {
        Self { store: RwLock::new(HashMap::new()) }
    }

    /// Retrieves a clone of the `RecordBatch` vector for a given key.
    ///
    /// # Arguments
    ///
    /// * `key` - The key to look up in the cache.
    ///
    /// # Returns
    ///
    /// An `Option` containing a vector of `RecordBatch`es if the key exists,
    /// otherwise `None`.
    pub async fn get(&self, key: &str) -> Option<Vec<RecordBatch>> {
        let store = self.store.read().await;
        store.get(key).cloned()
    }

    /// Inserts a key-value pair into the cache.
    ///
    /// If the cache did not have this key present, `None` is returned.
    /// If the cache did have this key present, the value is updated, and the old
    /// value is returned.
    ///
    /// # Arguments
    ///
    /// * `key` - The key for the `RecordBatch` vector.
    /// * `value` - The `RecordBatch` vector to store.
    pub async fn put(&self, key: String, value: Vec<RecordBatch>) -> Option<Vec<RecordBatch>> {
        let mut store = self.store.write().await;
        store.insert(key, value)
    }
}

impl Default for Cache {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int32Array;
    use arrow::datatypes::{DataType, Field, Schema};
    use std::sync::Arc;

    fn create_record_batch() -> Vec<RecordBatch> {
        let schema = Schema::new(vec![Field::new("a", DataType::Int32, false)]);
        let array = Int32Array::from(vec![1, 2, 3]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(array)]).unwrap();
        vec![batch]
    }

    #[tokio::test]
    async fn test_put_and_get() {
        let cache = Cache::new();
        let record_batches = create_record_batch();
        let key = "test_key".to_string();

        cache.put(key.clone(), record_batches.clone()).await;

        let retrieved = cache.get(&key).await.unwrap();
        assert_eq!(retrieved, record_batches);

        let non_existent = cache.get("non_existent_key").await;
        assert!(non_existent.is_none());
    }

    #[tokio::test]
    async fn test_thread_safety() {
        let cache = Arc::new(Cache::new());
        let mut handles = vec![];

        for i in 0..10 {
            let cache = Arc::clone(&cache);
            let handle = tokio::spawn(async move {
                let key = format!("key-{i}");
                let record_batches = create_record_batch();
                cache.put(key.clone(), record_batches.clone()).await;
                let retrieved = cache.get(&key).await;
                assert_eq!(retrieved, Some(record_batches));
            });
            handles.push(handle);
        }

        for handle in handles {
            handle.await.unwrap();
        }
    }
}
