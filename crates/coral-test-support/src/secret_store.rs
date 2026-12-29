//! An in-memory Secret Store for other crates' tests.

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use coral_secret_store::{
    Error, KeyField, ReferenceForm, Secret, SecretReference, SecretStore, SecretStoreKind,
    SecretStoreName, SecretStores,
};

/// A registry that defines each of these stores under its name.
///
/// # Panics
/// On an invalid or repeated name, which is a mistake in the test.
#[must_use]
pub fn secret_stores<const N: usize>(
    stores: [(&str, std::sync::Arc<dyn SecretStore>); N],
) -> SecretStores {
    SecretStores::new(stores.map(|(name, store)| {
        (
            SecretStoreName::parse(name).expect("store name"),
            SecretStoreKind::new("test", "Test store").expect("kind name"),
            store,
        )
    }))
    .expect("store names")
}

/// Holds entries of named keys, like a KV store, and fails on request.
#[derive(Default)]
pub struct InMemorySecretStore {
    entries: Mutex<BTreeMap<String, BTreeMap<String, String>>>,
    failure: Mutex<Option<Error>>,
    reads: AtomicUsize,
}

impl InMemorySecretStore {
    /// A store with no entries.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets, or rotates, one key's value.
    ///
    /// # Panics
    /// When an earlier test thread panicked while it held the store.
    pub fn set(&self, path: &str, key: &str, value: &str) {
        self.entries
            .lock()
            .expect("store lock")
            .entry(path.to_owned())
            .or_default()
            .insert(key.to_owned(), value.to_owned());
    }

    /// Deletes one entry.
    ///
    /// # Panics
    /// When an earlier test thread panicked while it held the store.
    pub fn remove(&self, path: &str) {
        self.entries.lock().expect("store lock").remove(path);
    }

    /// Makes every read fail this way, or work again with `None`.
    ///
    /// # Panics
    /// When an earlier test thread panicked while it held the store.
    pub fn fail_with(&self, failure: Option<Error>) {
        *self.failure.lock().expect("store lock") = failure;
    }

    /// How many reads and checks reached the store.
    #[must_use]
    pub fn reads(&self) -> usize {
        self.reads.load(Ordering::SeqCst)
    }
}

#[async_trait::async_trait]
impl SecretStore for InMemorySecretStore {
    async fn read(&self, reference: &SecretReference) -> Result<Secret, Error> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        if let Some(failure) = *self.failure.lock().expect("store lock") {
            return Err(failure);
        }
        let key = reference.key().ok_or(Error::KeyNotFound)?;
        let entries = self.entries.lock().expect("store lock");
        let entry = entries.get(reference.path()).ok_or(Error::EntryNotFound)?;
        let value = entry.get(key).ok_or(Error::KeyNotFound)?;
        Secret::new(value.clone()).map_err(|_error| Error::MalformedResponse)
    }
    /// Entries hold named keys, so a reference holds a path and a key.
    fn reference_form(&self) -> ReferenceForm {
        ReferenceForm {
            path_label: "Path".into(),
            path_prefix: None,
            key: Some(KeyField {
                label: "Key".into(),
                required: true,
            }),
        }
    }
}
