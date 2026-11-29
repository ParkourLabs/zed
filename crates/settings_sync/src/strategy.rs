use std::collections::BTreeSet;
use std::sync::Arc;

use anyhow::{Context as _, Result};
use serde_json::Value;
use settings_json::parse_json_with_comments;

use crate::classifier::DocumentClassifier;
use crate::merge::{
    ExclusionSet, PathMap, SETTINGS_SYNC_EXCLUDE_KEY, SETTINGS_SYNC_KEY, ThreeWayMerge,
    apply_target_to_text, flatten_doc, is_valid_exclusion_segment, merge_three_way_with_classifier,
    partial_exclusion, unflatten,
};
use crate::settings_schema_epoch;
use crate::sync_path::SyncPath;

const MAX_UNCOVERED_PATHS_SHOWN: usize = 5;

pub trait SyncStrategy: Send + Sync {
    fn flatten(&self, doc: &Value) -> PathMap;
    fn unflatten(&self, paths: &PathMap) -> Value;
    fn merge(
        &self,
        base: &PathMap,
        local: &PathMap,
        local_full: &PathMap,
        remote: &PathMap,
    ) -> ThreeWayMerge;
    fn apply(&self, text: &str, current: &PathMap, target: &PathMap) -> Result<String>;
    fn migrate(&self, text: &str) -> Result<Option<String>>;
    fn built_in_exclusions(&self) -> ExclusionSet;
    fn schema_epoch(&self) -> u64;
    fn partial_exclusion(&self, doc: &Value) -> Option<String>;
    fn strip_doc_for_migration(&self, doc: &Value, exclusions: &ExclusionSet) -> Value;

    fn migrate_doc(&self, doc: &Value) -> Result<Value> {
        let text = serde_json::to_string_pretty(doc).context("serializing a synced document")?;
        match self.migrate(&text)? {
            Some(migrated) => parse_json_with_comments::<Value>(&migrated)
                .context("parsing a migrated synced document"),
            None => Ok(doc.clone()),
        }
    }
}

pub struct SettingsJsonStrategy {
    classifier: DocumentClassifier,
}

impl SettingsJsonStrategy {
    pub fn user_settings() -> Arc<dyn SyncStrategy> {
        Arc::new(Self {
            classifier: DocumentClassifier::for_user_settings(),
        })
    }
}

impl SyncStrategy for SettingsJsonStrategy {
    fn flatten(&self, doc: &Value) -> PathMap {
        flatten_doc(&self.classifier, doc)
    }

    fn unflatten(&self, paths: &PathMap) -> Value {
        unflatten(paths)
    }

    fn merge(
        &self,
        base: &PathMap,
        local: &PathMap,
        local_full: &PathMap,
        remote: &PathMap,
    ) -> ThreeWayMerge {
        merge_three_way_with_classifier(&self.classifier, base, local, local_full, remote)
    }

    fn apply(&self, text: &str, current: &PathMap, target: &PathMap) -> Result<String> {
        apply_target_to_text(&self.classifier, text, current, target)
    }

    fn migrate(&self, text: &str) -> Result<Option<String>> {
        migrator::migrate_settings(text)
    }

    fn built_in_exclusions(&self) -> ExclusionSet {
        ExclusionSet::built_in()
    }

    fn schema_epoch(&self) -> u64 {
        settings_schema_epoch()
    }

    fn partial_exclusion(&self, doc: &Value) -> Option<String> {
        partial_exclusion(&self.classifier, doc)
    }

    fn strip_doc_for_migration(&self, doc: &Value, exclusions: &ExclusionSet) -> Value {
        exclusions.strip_doc_for_migration(&self.classifier, doc)
    }
}

pub fn ensure_migration_keeps_exclusions(original_text: &str, migrated_text: &str) -> Result<()> {
    let Ok(original) = parse_json_with_comments::<Value>(original_text) else {
        return Ok(());
    };
    let mut exclusions = ExclusionSet::default();
    exclusions.extend_from_doc(&original);
    if exclusions.is_empty() {
        return Ok(());
    }

    let classifier = DocumentClassifier::for_user_settings();
    let mut uploaded = flatten_doc(&classifier, &original);
    exclusions.strip(&mut uploaded);
    let mut without_excluded = original.clone();
    retain_shared(&mut without_excluded, &unflatten(&uploaded));
    if without_excluded == original {
        return Ok(());
    }
    parse_json_with_comments::<Value>(migrated_text).context("parsing the migrated settings")?;
    let original_canonical_text =
        serde_json::to_string_pretty(&original).context("serializing the settings")?;
    let migrated_original = match migrator::migrate_settings(&original_canonical_text)? {
        Some(text) => {
            parse_json_with_comments::<Value>(&text).context("parsing the migrated settings")?
        }
        None => original.clone(),
    };
    let without_excluded_text = serde_json::to_string_pretty(&without_excluded)
        .context("serializing the settings without their excluded values")?;
    let migrated_without_excluded = match migrator::migrate_settings(&without_excluded_text)? {
        Some(text) => parse_json_with_comments::<Value>(&text)
            .context("parsing the migrated settings without their excluded values")?,
        None => without_excluded,
    };

    let mut uploaded_exclusions = ExclusionSet::built_in();
    uploaded_exclusions.extend_from_doc(&original);
    let differences = uploaded_exclusions.upload_differences(
        &classifier,
        &migrated_original,
        &migrated_without_excluded,
    );
    let uncovered = differences
        .iter()
        .filter_map(|path| {
            let pointer = SyncPath::from_segments(
                path.segments()
                    .iter()
                    .take_while(|segment| is_valid_exclusion_segment(segment)),
            );
            let pointer = classifier.setting_split_by(&pointer).unwrap_or(pointer);
            (!pointer.segments().is_empty()).then(|| Value::String(pointer.to_string()).to_string())
        })
        .collect::<BTreeSet<_>>();
    if uncovered.is_empty() {
        return Ok(());
    }
    let more = match uncovered.len().saturating_sub(MAX_UNCOVERED_PATHS_SHOWN) {
        0 => String::new(),
        hidden => format!(" and {hidden} more"),
    };
    let shown = uncovered
        .into_iter()
        .take(MAX_UNCOVERED_PATHS_SHOWN)
        .collect::<Vec<_>>()
        .join(", ");
    anyhow::bail!(
        "the result of this update at {shown}{more} depends on settings excluded from the sync, and {SETTINGS_SYNC_KEY}.{SETTINGS_SYNC_EXCLUDE_KEY} does not cover these paths; add them to the list (a parent path covers them too) or remove the deprecated settings that the list excludes, save the file and update again"
    );
}

fn retain_shared(value: &mut Value, kept: &Value) {
    let (Value::Object(object), Value::Object(kept)) = (value, kept) else {
        return;
    };
    object.retain(|key, child| match kept.get(key) {
        Some(kept_child) => {
            retain_shared(child, kept_child);
            true
        }
        None => false,
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_ensure_migration_keeps_exclusions_handles_escaped_keys_and_rejects_leaks() {
        let escaped_without_excluded = r#"{
  "settings_sync": { "exclude": ["/proxy"] },
  "\u0061ssistant": { "enabled": false },
  "relative_line_numbers": true
}"#;
        let migrated_absent = migrator::migrate_settings(escaped_without_excluded)
            .unwrap()
            .unwrap();
        assert_eq!(
            ensure_migration_keeps_exclusions(escaped_without_excluded, &migrated_absent)
                .map_err(|error| error.to_string()),
            Ok(())
        );

        let escaped_with_excluded = r#"{
  "settings_sync": { "exclude": ["/proxy"] },
  "proxy": "http://127.0.0.1:8080",
  "\u0061ssistant": { "enabled": false },
  "relative_line_numbers": true
}"#;
        let migrated_present = migrator::migrate_settings(escaped_with_excluded)
            .unwrap()
            .unwrap();
        assert_eq!(
            ensure_migration_keeps_exclusions(escaped_with_excluded, &migrated_present)
                .map_err(|error| error.to_string()),
            Ok(())
        );

        let leaked = r#"{
  "settings_sync": { "exclude": ["/assistant/enabled"] },
  "assistant": { "enabled": false }
}"#;
        let migrated_leaked = migrator::migrate_settings(leaked).unwrap().unwrap();
        let error = ensure_migration_keeps_exclusions(leaked, &migrated_leaked)
            .unwrap_err()
            .to_string();
        assert_eq!(
            error,
            r#"the result of this update at "/agent/enabled" depends on settings excluded from the sync, and settings_sync.exclude does not cover these paths; add them to the list (a parent path covers them too) or remove the deprecated settings that the list excludes, save the file and update again"#
        );
    }
}
