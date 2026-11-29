//! The producer conformance kit (`producer-kit/`) against the real envelope parser, so that the
//! documentation samples and the code cannot drift apart.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use event_stream_application::{RejectReason, parse_event};
use event_stream_domain::Offset;
use serde::Deserialize;

#[cfg(test)]
mod kit {
    use super::*;

    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Manifest {
        max_data_bytes: usize,
        samples: Vec<Sample>,
    }

    #[derive(Deserialize)]
    struct Sample {
        file: String,
        accepted: bool,
        reason: Option<String>,
        #[serde(rename = "registeredType")]
        registered_type: Option<bool>,
    }

    fn kit() -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../../producer-kit")
    }

    fn manifest() -> Manifest {
        let text = fs::read_to_string(kit().join("manifest.json")).unwrap();
        serde_json::from_str(&text).unwrap()
    }

    fn files_below(directory: &str) -> BTreeSet<String> {
        let mut files = BTreeSet::new();
        for entry in fs::read_dir(kit().join(directory)).unwrap() {
            files.insert(format!(
                "{directory}/{}",
                entry.unwrap().file_name().to_string_lossy()
            ));
        }
        files
    }

    #[test]
    fn every_sample_gets_the_verdict_the_manifest_states() {
        let manifest = manifest();
        for sample in &manifest.samples {
            let value = fs::read(kit().join(&sample.file)).unwrap();
            let verdict = parse_event(
                Offset::new(0),
                Some(value.trim_ascii_end()),
                manifest.max_data_bytes,
            );
            let reason = verdict.as_ref().err().map(ToString::to_string);
            assert_eq!(verdict.is_ok(), sample.accepted, "{}", sample.file);
            assert_eq!(reason, sample.reason, "{}", sample.file);
        }
    }

    #[test]
    fn the_manifest_lists_every_sample_file_under_the_right_directory() {
        let manifest = manifest();
        let listed: BTreeSet<String> = manifest.samples.iter().map(|s| s.file.clone()).collect();
        let on_disk: BTreeSet<String> = files_below("valid")
            .union(&files_below("invalid"))
            .cloned()
            .collect();
        assert_eq!(listed, on_disk);
        for sample in &manifest.samples {
            assert_eq!(
                sample.file.starts_with("valid/"),
                sample.accepted,
                "{}",
                sample.file
            );
        }
    }

    /// The names listed in `event-types.yaml` (the lines `  - name: <type>`).
    fn registered_types() -> BTreeSet<String> {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../../event-types.yaml");
        fs::read_to_string(path)
            .unwrap()
            .lines()
            .filter_map(|line| line.strip_prefix("  - name: "))
            .map(|name| name.trim().to_owned())
            .collect()
    }

    #[test]
    fn a_valid_sample_says_whether_its_type_is_registered_and_the_registry_agrees() {
        let registered = registered_types();
        assert!(!registered.is_empty());
        let manifest = manifest();
        for sample in manifest.samples.iter().filter(|sample| sample.accepted) {
            let claimed = sample
                .registered_type
                .unwrap_or_else(|| panic!("{} lacks registeredType", sample.file));
            let value: serde_json::Value =
                serde_json::from_slice(&fs::read(kit().join(&sample.file)).unwrap()).unwrap();
            let name = value["type"].as_str().unwrap();
            assert_eq!(registered.contains(name), claimed, "{}", sample.file);
            // A registered type is written with an object as `data`, as its registry schema says.
            if claimed {
                assert!(value["data"].is_object(), "{}", sample.file);
            }
        }
        assert!(
            manifest
                .samples
                .iter()
                .filter(|sample| !sample.accepted)
                .all(|sample| sample.registered_type.is_none()),
            "registeredType belongs to the valid samples"
        );
    }

    #[test]
    fn a_value_over_the_limit_is_too_large_and_one_at_the_limit_is_not() {
        let limit = manifest().max_data_bytes;
        let head = r#"{"id":"8f14e45f-ceea-467f-a8f4-3d1b5c4e1a2b","type":"crm.broadcast","occurredAt":"2026-11-14T10:00:00Z","data":""#;
        let tail = r#""}"#;
        let fill = |bytes: usize| {
            format!(
                "{head}{}{tail}",
                "a".repeat(bytes - head.len() - tail.len())
            )
        };
        assert!(parse_event(Offset::new(0), Some(fill(limit).as_bytes()), limit).is_ok());
        assert_eq!(
            parse_event(Offset::new(0), Some(fill(limit + 1).as_bytes()), limit).unwrap_err(),
            RejectReason::TooLarge
        );
    }
}
