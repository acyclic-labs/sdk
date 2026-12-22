//! Regression tests for batch-order capture intent precedence in `capture_watch_batch`.
//!
//! When `WatchChange::MetadataChanged` precedes `WatchChange::Modified` or
//! `WatchChange::Removed` for the same existing file in one `WatchBatch`, the
//! content or removal hint must override `CaptureIntent::MetadataOnly` so an
//! updated file body is staged and restored and a removed file is deleted from
//! the checkpoint.
#![cfg(all(
    feature = "native-watch",
    feature = "memory",
    not(target_arch = "wasm32")
))]

use acyclic_fs::kernel::{LogicalName, NameEncoding, NamespacePath};
use acyclic_fs::model::{
    AccessMode, CheckoutMode, ConsistencyMode, GenerationSelector, Lifecycle, MutationMode,
    VolumeConfig,
};
use acyclic_fs::{
    ByteRange, CancellationToken, CaptureOptions, Fs, WatchBatch, WatchChange, WatchEpoch,
    WatchSequence, WorkBudget, capture_baseline, capture_root_identity, capture_watch_batch,
};

fn portable_path(
    name: &str,
    config: &VolumeConfig,
) -> Result<NamespacePath, Box<dyn std::error::Error>> {
    Ok(NamespacePath::new(
        vec![LogicalName::new(
            NameEncoding::Utf8,
            name.as_bytes().to_vec(),
            config.limits.maximum_component_bytes,
        )?],
        config.limits,
    )?)
}

#[tokio::test]
async fn content_hints_override_metadata_hints_in_either_order()
-> Result<(), Box<dyn std::error::Error>> {
    let source = tempfile::tempdir()?;
    let file = source.path().join("file");
    for metadata_first in [true, false] {
        std::fs::write(&file, b"old")?;
        let fs = Fs::memory();
        let config = VolumeConfig::portable(Lifecycle::Ephemeral);
        let cancel = CancellationToken::new();
        let volume = fs
            .create_volume(config, WorkBudget::UNBOUNDED, &cancel)
            .await?
            .value;
        let mut checkout = volume
            .checkout(
                GenerationSelector::Head,
                CheckoutMode {
                    access: AccessMode::ReadWrite,
                    consistency: ConsistencyMode::Pinned,
                    mutations: MutationMode::PrivateOverlay,
                },
                WorkBudget::UNBOUNDED,
                &cancel,
            )
            .await?
            .value;
        let options = CaptureOptions {
            source_root: source.path().to_path_buf(),
            expected_root_identity: capture_root_identity(source.path())?,
            maximum_paths: 4,
            maximum_extent_spans: 8,
        };
        capture_baseline(&mut checkout, &options, WorkBudget::UNBOUNDED, &cancel).await?;
        checkout.checkpoint(WorkBudget::UNBOUNDED, &cancel).await?;

        std::fs::write(&file, b"new")?;
        let target = portable_path("file", &config)?;
        let mut changes = vec![
            WatchChange::MetadataChanged(target.clone()),
            WatchChange::Modified(target.clone()),
        ];
        if !metadata_first {
            changes.reverse();
        }
        let receipt = capture_watch_batch(
            &mut checkout,
            WatchBatch::Changes {
                epoch: WatchEpoch::from_u64(1),
                first_sequence: WatchSequence::from_u64(1),
                next_sequence: WatchSequence::from_u64(3),
                changes,
            },
            &options,
            WorkBudget::UNBOUNDED,
            &cancel,
        )
        .await?;
        assert_eq!(
            receipt.value.capture.staged_file_bytes, 3,
            "expected body to be staged when metadata_first={metadata_first}"
        );
        let generation = checkout
            .checkpoint(WorkBudget::UNBOUNDED, &cancel)
            .await?
            .value;
        let mut ro = volume
            .checkout(
                GenerationSelector::Exact(generation),
                CheckoutMode {
                    access: AccessMode::ReadOnly,
                    consistency: ConsistencyMode::Pinned,
                    mutations: MutationMode::None,
                },
                WorkBudget::UNBOUNDED,
                &cancel,
            )
            .await?
            .value;
        let content = ro
            .read_file_range(
                &target,
                ByteRange {
                    offset: 0,
                    length: 3,
                },
                WorkBudget::UNBOUNDED,
                &cancel,
            )
            .await?;
        assert_eq!(
            content.value.bytes.as_ref(),
            b"new",
            "expected updated body when metadata_first={metadata_first}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn removed_hint_overrides_metadata_hint_in_either_order()
-> Result<(), Box<dyn std::error::Error>> {
    let source = tempfile::tempdir()?;
    let file = source.path().join("file");
    for metadata_first in [true, false] {
        std::fs::write(&file, b"old")?;
        let fs = Fs::memory();
        let config = VolumeConfig::portable(Lifecycle::Ephemeral);
        let cancel = CancellationToken::new();
        let volume = fs
            .create_volume(config, WorkBudget::UNBOUNDED, &cancel)
            .await?
            .value;
        let mut checkout = volume
            .checkout(
                GenerationSelector::Head,
                CheckoutMode {
                    access: AccessMode::ReadWrite,
                    consistency: ConsistencyMode::Pinned,
                    mutations: MutationMode::PrivateOverlay,
                },
                WorkBudget::UNBOUNDED,
                &cancel,
            )
            .await?
            .value;
        let options = CaptureOptions {
            source_root: source.path().to_path_buf(),
            expected_root_identity: capture_root_identity(source.path())?,
            maximum_paths: 4,
            maximum_extent_spans: 8,
        };
        capture_baseline(&mut checkout, &options, WorkBudget::UNBOUNDED, &cancel).await?;
        checkout.checkpoint(WorkBudget::UNBOUNDED, &cancel).await?;

        std::fs::remove_file(&file)?;
        let target = portable_path("file", &config)?;
        let mut changes = vec![
            WatchChange::MetadataChanged(target.clone()),
            WatchChange::Removed(target.clone()),
        ];
        if !metadata_first {
            changes.reverse();
        }
        let receipt = capture_watch_batch(
            &mut checkout,
            WatchBatch::Changes {
                epoch: WatchEpoch::from_u64(1),
                first_sequence: WatchSequence::from_u64(1),
                next_sequence: WatchSequence::from_u64(3),
                changes,
            },
            &options,
            WorkBudget::UNBOUNDED,
            &cancel,
        )
        .await?;
        assert_eq!(
            receipt.value.capture.staged_file_bytes, 0,
            "removed file should not stage body bytes when metadata_first={metadata_first}"
        );
        assert_eq!(
            receipt.value.capture.changed_paths, 1,
            "expected removal to change one path when metadata_first={metadata_first}"
        );
        let generation = checkout
            .checkpoint(WorkBudget::UNBOUNDED, &cancel)
            .await?
            .value;
        let mut ro = volume
            .checkout(
                GenerationSelector::Exact(generation),
                CheckoutMode {
                    access: AccessMode::ReadOnly,
                    consistency: ConsistencyMode::Pinned,
                    mutations: MutationMode::None,
                },
                WorkBudget::UNBOUNDED,
                &cancel,
            )
            .await?
            .value;
        let lookup = ro
            .lookup_no_follow(&target, WorkBudget::UNBOUNDED, &cancel)
            .await?;
        assert!(
            lookup.value.record.is_none(),
            "expected removed file to be absent from checkpoint when metadata_first={metadata_first}"
        );
    }
    Ok(())
}
