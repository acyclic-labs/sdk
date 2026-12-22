//! Linux inotify mask precedence: combined `IN_MODIFY | IN_ATTRIB` events must
//! map to `WatchChange::Modified` while pure `IN_ATTRIB` stays `MetadataChanged`.

use super::*;
use crate::{capture_root_identity, host_path_to_namespace};

fn deliver_mask(mask: u32) -> Result<Option<WatchChange>, Box<dyn std::error::Error>> {
    let root_dir = tempfile::tempdir()?;
    let root = root_dir.path().to_path_buf();
    let root_identity = capture_root_identity(&root)?;
    let (sender, receiver) = crate::watch_queue::channel(None);
    let shared = Arc::new(WatchState::new(SharedState::new(None)));
    let queued = Arc::new(AtomicUsize::new(0));
    let fenced = Arc::new(Condvar::new());
    let delivery = NativeEventDelivery {
        context: NativeEventContext {
            root,
            root_identity,
            profile: FilesystemProfile::Portable,
            limits: VolumeLimits::default(),
            _root_allocation: None,
        },
        sender,
        shared,
        queued,
        fenced,
    };
    let cancellation = CancellationToken::new();
    let mut work = crate::demand::DemandWork::new(WorkBudget::UNBOUNDED, &cancellation);
    delivery.event_with_work(Path::new("target.txt"), mask, 0, &mut work)?;
    Ok(receiver.try_recv().ok().map(|item| item.change))
}

#[test]
fn inotify_mask_combinations_give_content_precedence_over_attrib()
-> Result<(), Box<dyn std::error::Error>> {
    let expected_path = host_path_to_namespace(
        Path::new("target.txt"),
        FilesystemProfile::Portable,
        VolumeLimits::default(),
    )?;

    assert_eq!(
        deliver_mask(libc::IN_MODIFY | libc::IN_ATTRIB)?,
        Some(WatchChange::Modified(expected_path.clone())),
        "IN_MODIFY | IN_ATTRIB must map to Modified, not MetadataChanged"
    );
    assert_eq!(
        deliver_mask(libc::IN_MODIFY | libc::IN_ATTRIB | libc::IN_CLOSE_WRITE)?,
        Some(WatchChange::Modified(expected_path.clone())),
    );
    assert_eq!(
        deliver_mask(libc::IN_MODIFY)?,
        Some(WatchChange::Modified(expected_path.clone())),
    );
    assert_eq!(
        deliver_mask(libc::IN_ATTRIB)?,
        Some(WatchChange::MetadataChanged(expected_path.clone())),
        "pure IN_ATTRIB must remain MetadataChanged"
    );
    assert_eq!(
        deliver_mask(libc::IN_ATTRIB | libc::IN_ISDIR)?,
        Some(WatchChange::MetadataChanged(expected_path.clone())),
    );
    assert_eq!(
        deliver_mask(libc::IN_CREATE | libc::IN_ATTRIB)?,
        Some(WatchChange::Created(expected_path.clone())),
    );
    assert_eq!(
        deliver_mask(libc::IN_CREATE | libc::IN_MODIFY)?,
        Some(WatchChange::Created(expected_path.clone())),
    );
    assert_eq!(
        deliver_mask(libc::IN_DELETE | libc::IN_ATTRIB)?,
        Some(WatchChange::Removed(expected_path.clone())),
    );
    assert_eq!(
        deliver_mask(libc::IN_MOVED_TO | libc::IN_ATTRIB)?,
        Some(WatchChange::Arrived(expected_path.clone())),
    );
    assert_eq!(
        deliver_mask(libc::IN_MOVED_FROM | libc::IN_ATTRIB)?,
        Some(WatchChange::Removed(expected_path)),
    );
    assert_eq!(deliver_mask(libc::IN_CLOSE_WRITE)?, None);
    Ok(())
}
