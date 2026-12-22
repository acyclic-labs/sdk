//! The public native watch subscription over actual OS file events.
#![cfg(all(not(target_arch = "wasm32"), any(target_os = "linux", windows)))]

use acyclic_fs::kernel::NamespacePath;
use acyclic_fs::model::{FilesystemProfile, VolumeLimits};
use acyclic_fs::path::PortablePath;
use acyclic_fs::watch::{
    NativeWatch, NativeWatchError, NativeWatchOptions, WatchBatch, WatchChange,
};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use {
    acyclic_fs::{CancellationToken, NativeMaterializationWork},
    acyclic_fs_work::performance::WorkBudget,
};

fn native_watch_work() -> Result<NativeMaterializationWork, Box<dyn std::error::Error>> {
    acyclic_fs::watch::initialize_native_watch_services()?;
    NativeMaterializationWork::new(WorkBudget::UNBOUNDED, &CancellationToken::new())
        .map_err(|(error, _)| error.into())
}

#[tokio::test]
async fn native_change_wait_uses_retained_events_and_settles_on_cancel_or_drop()
-> Result<(), Box<dyn std::error::Error>> {
    use std::future::Future as _;
    use std::task::{Context, Poll, Wake, Waker};

    struct Wakes(AtomicUsize);
    impl Wake for Wakes {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::AcqRel);
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.fetch_add(1, Ordering::AcqRel);
        }
    }
    for recursive in [false, true] {
        let root = tempfile::tempdir()?;
        let mut options = NativeWatchOptions::new(VolumeLimits::default());
        options.recursive = recursive;
        let mut watch =
            NativeWatch::open_with_profile(root.path(), FilesystemProfile::Portable, options)?;
        let scan = watch.begin_rescan()?;
        watch.finish_rescan(scan)?;
        let work = native_watch_work()?;
        let wakes = Arc::new(Wakes(AtomicUsize::new(0)));
        let waker = Waker::from(Arc::clone(&wakes));
        let mut changed = std::pin::pin!(watch.changed_with_native_work(&work));
        assert!(matches!(
            changed.as_mut().poll(&mut Context::from_waker(&waker)),
            Poll::Pending
        ));
        let idle = work.receipt().unwrap();
        assert_eq!(
            wakes.0.load(Ordering::Acquire),
            0,
            "quiet observers do not self-wake"
        );
        assert_eq!(
            idle.backend_read_operations, 0,
            "registration never inspects the root"
        );
        assert_eq!(idle.backend_write_operations, 0);
        std::fs::write(root.path().join("delivered"), b"complete")?;
        changed.as_mut().await?;
        let expected = NamespacePath::from_portable(
            &PortablePath::parse("/delivered", VolumeLimits::default())?,
            VolumeLimits::default(),
        )?;
        loop {
            watch.changed_with_native_work(&work).await?;
            let receipt = watch
                .poll(64, WorkBudget::UNBOUNDED, &CancellationToken::new())
                .map_err(|failure| failure.error)?;
            match receipt.value {
                WatchBatch::Changes { changes, .. }
                    if changes.iter().any(|change| {
                        matches!(change, WatchChange::Created(path) | WatchChange::Modified(path)
                            if path == &expected)
                    }) =>
                {
                    break;
                }
                WatchBatch::RescanRequired { reason, .. } => {
                    panic!("lost native event: {reason:?}")
                }
                WatchBatch::Changes { .. } => {}
            }
        }

        // Drain the delivered batch before arming cancellation. The future
        // retains only its subscription, so the watcher can be dropped too.
        watch.poll(u32::MAX, WorkBudget::UNBOUNDED, &CancellationToken::new())?;
        let cancellation = CancellationToken::new();
        let cancelled_work = NativeMaterializationWork::new(WorkBudget::UNBOUNDED, &cancellation)
            .map_err(|(error, _)| error)?;
        let mut cancelled = std::pin::pin!(watch.changed_with_native_work(&cancelled_work));
        let first = cancelled
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()));
        // A concurrent native hint may already be ready; cancellation still
        // takes priority for a new observer after the signal is cancelled.
        cancellation.cancel();
        if first.is_pending() {
            assert!(matches!(
                cancelled.await,
                Err(NativeWatchError::Cancelled(_))
            ));
        }
        assert!(matches!(
            watch.changed_with_native_work(&cancelled_work).await,
            Err(NativeWatchError::Cancelled(_))
        ));
        let retired = watch.changed_with_native_work(&work);
        drop(watch);
        assert!(matches!(
            retired.await,
            Err(NativeWatchError::SourceUnavailable)
        ));
    }
    Ok(())
}

#[cfg(target_os = "linux")]
async fn read_checkout_file<
    A: acyclic_fs::AsyncAuthorityStore + 'static,
    O: acyclic_fs::AsyncObjectStore + 'static,
>(
    checkout: &mut acyclic_fs::Checkout<A, O>,
    ns_path: &NamespacePath,
) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
    use acyclic_fs::ByteRange;
    use acyclic_fs::kernel::FilePayload;

    let cancel = CancellationToken::new();
    let record = checkout
        .lookup_no_follow(ns_path, WorkBudget::UNBOUNDED, &cancel)
        .await?
        .value
        .record
        .ok_or("expected file record in checkout")?;
    let len = match record.payload {
        FilePayload::InlineRegular(ref inline) => inline.as_bytes().len() as u64,
        FilePayload::Regular { logical_bytes, .. } => logical_bytes,
        other => return Err(format!("unexpected file payload: {other:?}").into()),
    };
    if len == 0 {
        return Ok(Vec::new());
    }
    Ok(checkout
        .read_file_range(
            ns_path,
            ByteRange {
                offset: 0,
                length: len,
            },
            WorkBudget::UNBOUNDED,
            &cancel,
        )
        .await?
        .value
        .bytes
        .to_vec())
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn metadata_only_chmod_skips_body_reread_in_capture() -> Result<(), Box<dyn std::error::Error>>
{
    use acyclic_fs::model::{
        AccessMode, CheckoutMode, ConsistencyMode, GenerationSelector, Lifecycle, MutationMode,
        VolumeConfig,
    };
    use acyclic_fs::{
        CaptureOptions, CapturePolicy, Fs, capture_baseline, capture_root_identity,
        capture_watch_batch, host_path_to_namespace,
    };
    use std::os::unix::fs::PermissionsExt as _;
    use std::path::Path;

    let body = vec![b'x'; 16 * 1024];
    for recursive in [false, true] {
        let root = tempfile::tempdir()?;
        std::fs::create_dir(root.path().join(".acyclic"))?;
        let file = root.path().join("target.txt");
        std::fs::write(&file, &body)?;
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o644))?;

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

        let excluded = vec![host_path_to_namespace(
            Path::new(".acyclic"),
            FilesystemProfile::Portable,
            config.limits,
        )?];
        let policy = CapturePolicy::excluding(excluded.clone())?;
        let options = CaptureOptions {
            materialized_view: None,
            source_root: root.path().to_owned(),
            expected_root_identity: capture_root_identity(root.path())?,
            source_namespace: None,
            maximum_paths: Some(128),
            maximum_extent_spans: Some(128),
        };
        let mut watch_options = NativeWatchOptions::new(config.limits);
        watch_options.recursive = recursive;
        let mut watch = NativeWatch::open_with_profile(
            root.path(),
            FilesystemProfile::Portable,
            watch_options,
        )?;
        watch.exclude_subtrees(&excluded)?;
        let scan = watch.begin_rescan()?;
        let baseline = capture_baseline(
            &mut checkout,
            &options,
            &policy,
            WorkBudget::UNBOUNDED,
            &cancel,
        )
        .await?
        .value;
        assert_eq!(
            baseline.staged_file_bytes,
            body.len() as u64,
            "recursive={recursive}: baseline capture should stage the 16 KiB non-inline regular file"
        );
        let _ = watch.finish_rescan(scan)?;
        watch.fence()?;
        let _ = watch.poll(64, WorkBudget::UNBOUNDED, &cancel)?;

        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600))?;
        watch.fence()?;
        let batch = watch.poll(64, WorkBudget::UNBOUNDED, &cancel)?.value;
        let ns_path = host_path_to_namespace(
            Path::new("target.txt"),
            FilesystemProfile::Portable,
            config.limits,
        )?;
        assert!(
            matches!(
                &batch,
                WatchBatch::Changes { changes, .. }
                    if changes.as_slice() == [WatchChange::MetadataChanged(ns_path.clone())]
            ),
            "recursive={recursive}: pure chmod should emit only MetadataChanged, got {batch:?}"
        );
        let receipt = capture_watch_batch(
            &mut checkout,
            batch,
            &options,
            &policy,
            WorkBudget::UNBOUNDED,
            &cancel,
        )
        .await?
        .value;
        assert_eq!(
            receipt.capture.staged_file_bytes, 0,
            "recursive={recursive}: pure metadata-only event must skip rereading/restaging the file body"
        );
        assert_eq!(
            receipt.capture.changed_paths, 1,
            "recursive={recursive}: pure metadata-only chmod must still update file metadata"
        );
        let got = read_checkout_file(&mut checkout, &ns_path).await?;
        assert_eq!(got, body);
    }
    Ok(())
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn single_event_modify_and_attrib_captures_truncated_body_end_to_end()
-> Result<(), Box<dyn std::error::Error>> {
    use acyclic_fs::model::{
        AccessMode, CheckoutMode, ConsistencyMode, GenerationSelector, Lifecycle, MutationMode,
        VolumeConfig,
    };
    use acyclic_fs::{
        CaptureOptions, CapturePolicy, Fs, capture_baseline, capture_root_identity,
        capture_watch_batch, host_path_to_namespace,
    };
    use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};
    use std::os::unix::process::CommandExt as _;
    use std::path::Path;
    use std::process::{Command, Stdio};

    // Non-root truncate(2) or empty O_TRUNC on a setuid/setgid file clears the
    // special bit and changes size in one kernel notify_change(ATTR_SIZE | ATTR_MODE),
    // emitting a single inotify event with mask = IN_MODIFY | IN_ATTRIB (0x6).
    let probe = tempfile::tempdir()?;
    let is_root = std::fs::metadata(probe.path())?.uid() == 0;
    drop(probe);
    let cases: &[(&str, u32, Option<u64>, &[u8])] = if is_root {
        &[
            ("setuid_truncate_4", 0o4777, Some(4), b"hell"),
            ("setgid_truncate_4", 0o2777, Some(4), b"hell"),
            ("setuid_truncate_0", 0o4777, None, b""),
        ]
    } else {
        &[
            ("own_setuid_truncate_4", 0o4755, Some(4), b"hell"),
            ("own_setgid_truncate_4", 0o2755, Some(4), b"hell"),
            ("own_setuid_otrunc_empty", 0o4755, None, b""),
        ]
    };

    for recursive in [false, true] {
        for &(label, mode, truncate_len, expected) in cases {
            let root = tempfile::tempdir()?;
            std::fs::create_dir(root.path().join(".acyclic"))?;
            let file = root.path().join("priv.txt");
            std::fs::write(&file, b"hello world\n")?;
            std::fs::set_permissions(&file, std::fs::Permissions::from_mode(mode))?;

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

            let excluded = vec![host_path_to_namespace(
                Path::new(".acyclic"),
                FilesystemProfile::Portable,
                config.limits,
            )?];
            let policy = CapturePolicy::excluding(excluded.clone())?;
            let options = CaptureOptions {
                materialized_view: None,
                source_root: root.path().to_owned(),
                expected_root_identity: capture_root_identity(root.path())?,
                source_namespace: None,
                maximum_paths: Some(128),
                maximum_extent_spans: Some(128),
            };
            let mut watch_options = NativeWatchOptions::new(config.limits);
            watch_options.recursive = recursive;
            let mut watch = NativeWatch::open_with_profile(
                root.path(),
                FilesystemProfile::Portable,
                watch_options,
            )?;
            watch.exclude_subtrees(&excluded)?;
            let scan = watch.begin_rescan()?;
            capture_baseline(
                &mut checkout,
                &options,
                &policy,
                WorkBudget::UNBOUNDED,
                &cancel,
            )
            .await?;
            let _ = watch.finish_rescan(scan)?;
            watch.fence()?;
            let _ = watch.poll(64, WorkBudget::UNBOUNDED, &cancel)?;

            if is_root {
                // Pass an already-open read-only descriptor via stdin and drop
                // privileges directly on the child so `/proc/self/fd/0` reaches
                // the fixture without traversing 0700 ancestor directories or
                // invoking `su`/PAM or a shell.
                let opened = std::fs::File::open(&file)?;
                let target_len = truncate_len.unwrap_or(0).to_string();
                let status = Command::new("truncate")
                    .args(["-s", &target_len, "/proc/self/fd/0"])
                    .current_dir("/")
                    .stdin(Stdio::from(opened))
                    .uid(65534)
                    .gid(65534)
                    .status()?;
                assert!(
                    status.success(),
                    "recursive={recursive} {label}: privilege-dropped truncate failed: {status}"
                );
            } else {
                match truncate_len {
                    Some(n) => {
                        let opened = std::fs::OpenOptions::new().write(true).open(&file)?;
                        opened.set_len(n)?;
                    }
                    None => {
                        let _ = std::fs::OpenOptions::new()
                            .write(true)
                            .truncate(true)
                            .open(&file)?;
                    }
                }
            }
            assert_eq!(std::fs::read(&file)?, expected);
            let after_mode = std::fs::metadata(&file)?.permissions().mode() & 0o6000;
            assert_eq!(
                after_mode, 0,
                "recursive={recursive} {label}: expected kernel to clear setuid/setgid bit on truncation"
            );

            watch.fence()?;
            let batch = watch.poll(64, WorkBudget::UNBOUNDED, &cancel)?.value;
            let ns_path = host_path_to_namespace(
                Path::new("priv.txt"),
                FilesystemProfile::Portable,
                config.limits,
            )?;
            let batch_debug = format!("{batch:?}");
            if !recursive {
                assert!(
                    matches!(
                        &batch,
                        WatchBatch::Changes { changes, .. }
                            if changes.as_slice() == [WatchChange::Modified(ns_path.clone())]
                    ),
                    "recursive=false {label}: single IN_MODIFY|IN_ATTRIB event must emit one Modified hint, got {batch_debug}"
                );
            }
            let receipt = capture_watch_batch(
                &mut checkout,
                batch,
                &options,
                &policy,
                WorkBudget::UNBOUNDED,
                &cancel,
            )
            .await?
            .value;
            let got = read_checkout_file(&mut checkout, &ns_path).await?;
            assert_eq!(
                got,
                expected,
                "recursive={recursive} {label}: expected captured bytes {:?}, got stale {:?} (staged={}, batch={batch_debug})",
                String::from_utf8_lossy(expected),
                String::from_utf8_lossy(&got),
                receipt.capture.staged_file_bytes,
            );
        }
    }
    Ok(())
}
