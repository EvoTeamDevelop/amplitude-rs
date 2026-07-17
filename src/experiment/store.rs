use std::collections::HashMap;

use super::variant::Variant;

/// Persistence for the single-user variant cache (client profile), so
/// lookups can serve last-known values offline and across restarts.
pub trait VariantStore: Send + Sync {
    fn load(&self) -> HashMap<String, Variant>;
    fn save(&self, variants: &HashMap<String, Variant>);
}

#[cfg(feature = "client")]
pub use file::FileVariantStore;

#[cfg(feature = "client")]
mod file {
    use std::collections::HashMap;
    use std::fs;
    use std::path::PathBuf;

    use super::VariantStore;
    use crate::experiment::variant::Variant;

    /// JSON-file store; all IO is best-effort (failures are logged and the
    /// in-memory cache keeps working).
    pub struct FileVariantStore {
        path: PathBuf,
    }

    impl FileVariantStore {
        pub fn new(path: impl Into<PathBuf>) -> Self {
            Self { path: path.into() }
        }
    }

    impl VariantStore for FileVariantStore {
        fn load(&self) -> HashMap<String, Variant> {
            match fs::read_to_string(&self.path) {
                Ok(contents) => serde_json::from_str(&contents).unwrap_or_else(|error| {
                    tracing::warn!("ignoring corrupt variant store: {error}");
                    HashMap::new()
                }),
                Err(_) => HashMap::new(),
            }
        }

        fn save(&self, variants: &HashMap<String, Variant>) {
            let result = (|| -> std::io::Result<()> {
                if let Some(parent) = self.path.parent() {
                    fs::create_dir_all(parent)?;
                }
                let temp_path = self.path.with_extension("json.tmp");
                let contents = serde_json::to_string(variants).map_err(std::io::Error::other)?;
                fs::write(&temp_path, contents)?;
                fs::rename(&temp_path, &self.path)
            })();
            if let Err(error) = result {
                tracing::warn!("failed to persist variants: {error}");
            }
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn round_trips_variants() {
            let path = std::env::temp_dir()
                .join(format!("amplitude-variants-{}.json", uuid::Uuid::new_v4()));
            let store = FileVariantStore::new(&path);

            let mut variants = HashMap::new();
            variants.insert(
                "test-flag".to_string(),
                Variant {
                    key: "treatment".to_string(),
                    ..Variant::default()
                },
            );
            store.save(&variants);

            let loaded = FileVariantStore::new(&path).load();
            assert_eq!(loaded, variants);
            fs::remove_file(&path).ok();
        }

        #[test]
        fn missing_or_corrupt_file_loads_empty() {
            let path = std::env::temp_dir()
                .join(format!("amplitude-variants-{}.json", uuid::Uuid::new_v4()));
            assert!(FileVariantStore::new(&path).load().is_empty());

            fs::write(&path, "not json").unwrap();
            assert!(FileVariantStore::new(&path).load().is_empty());
            fs::remove_file(&path).ok();
        }
    }
}
