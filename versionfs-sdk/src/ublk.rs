//! Linux ublk adapter for the fixed-capacity volatile block data path.

use crate::volume::{BlockDevice, BlockError, BlockRequest, BlockResponse};
use libublk::ctrl::{UblkCtrl, UblkCtrlBuilder};
use libublk::io::{BufDesc, BufDescList, UblkDev, UblkQueue};
use libublk::{UblkError, UblkFlags};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;
use versionfs_core::format::LOGICAL_SECTOR_BYTES;

const KERNEL_SECTOR_BYTES: u64 = 512;
const UBLK_IO_F_FUA: u32 = 1 << 13;
type QueueInitializer = fn(u16, &Arc<UblkDev>) -> Result<UblkQueue, UblkError>;

/// Serves one fixed-size, single-queue ublk device.
///
/// Device cache and FUA capabilities follow the supplied [`BlockDevice`]. A
/// volatile [`DirtyVolume`](crate::volume::DirtyVolume) rejects FLUSH/FUA, while
/// a durable device may advertise FUA after its remote barrier path is qualified.
/// The shutdown receiver is consumed by the device-control thread; sending a
/// value asks ublk to stop the queue and remove the device.
pub fn run_device<D: BlockDevice + Send + 'static>(
    name: &str,
    volume: Arc<Mutex<D>>,
    shutdown: mpsc::Receiver<()>,
) -> Result<i32, UblkError> {
    run_device_with_ready(name, volume, shutdown, |_| {})
}

/// Serves a ublk device and reports its kernel ID once the device starts.
pub fn run_device_with_ready<D: BlockDevice + Send + 'static>(
    name: &str,
    volume: Arc<Mutex<D>>,
    shutdown: mpsc::Receiver<()>,
    ready: impl FnOnce(u32) + Send + Sync + 'static,
) -> Result<i32, UblkError> {
    run_device_with_queue_initializer(name, volume, shutdown, UblkQueue::new, ready)
}

fn run_device_with_queue_initializer<D: BlockDevice + Send + 'static>(
    name: &str,
    volume: Arc<Mutex<D>>,
    shutdown: mpsc::Receiver<()>,
    initialize_queue: QueueInitializer,
    ready: impl FnOnce(u32) + Send + Sync + 'static,
) -> Result<i32, UblkError> {
    let (capacity_bytes, supports_fua) = match volume.lock() {
        Ok(volume) => (volume.geometry().capacity_bytes, volume.supports_fua()),
        Err(_) => return Err(UblkError::InvalidVal),
    };
    let ctrl = UblkCtrlBuilder::default()
        .name(name)
        .nr_queues(1)
        .depth(32)
        .dev_flags(UblkFlags::UBLK_DEV_F_ADD_DEV)
        .build()?;
    let device = Arc::new(UblkDev::new(
        ctrl.get_name(),
        |device| {
            device.set_default_params(capacity_bytes);
            device.tgt.params.basic.logical_bs_shift = 12;
            device.tgt.params.basic.physical_bs_shift = 12;
            device.tgt.params.basic.io_min_shift = 12;
            device.tgt.params.basic.io_opt_shift = 12;
            if supports_fua {
                device.tgt.params.basic.attrs |= libublk::sys::UBLK_ATTR_FUA;
            }
            Ok(())
        },
        &ctrl,
    )?);

    // run_target waits for registration even if its queue callback exits early.
    // In 0.5 that handshake is private. Only enter start_dev after our single
    // queue has successfully registered its buffers and queued every fetch.
    let result = coordinate_single_queue(
        &shutdown,
        |registered, errors| {
            let tid = UblkCtrl::init_queue_thread();
            ctrl.set_thread_affinity(0, tid);
            ctrl.configure_queue(&device, 0, tid)?;
            let mut buffers = device.alloc_queue_io_bufs();
            let queue = initialize_queue(0, &device)?
                .submit_fetch_commands_unified(BufDescList::Slices(Some(&buffers)))?;
            registered.send(()).map_err(|_| UblkError::InvalidVal)?;
            drop(registered);
            queue.wait_and_handle_io(|queue, tag, _context| {
                let Some(io_buffer) = buffers.get_mut(tag as usize) else {
                    eprintln!("ublk returned out-of-range request tag {tag}");
                    let _ = errors.send(());
                    return;
                };
                let buffer = io_buffer.as_mut_slice();
                let request = queue.get_iod(tag);
                let operation = request.op_flags & 0xff;
                let has_fua = request.op_flags & UBLK_IO_F_FUA != 0;
                let result = dispatch_request(
                    &volume,
                    operation,
                    has_fua,
                    request.start_sector,
                    request.nr_sectors,
                    buffer,
                );
                complete(queue, tag, buffer, result, &errors);
            });
            drop(errors);
            Ok(())
        },
        || ctrl.start_dev(&device).map(|()| ctrl.dev_info().dev_id),
        ready,
        || ctrl.kill_dev(),
    );
    drop(device);
    result.and(ctrl.del_dev())?;
    Ok(0)
}

fn coordinate_single_queue(
    shutdown: &mpsc::Receiver<()>,
    run_queue: impl FnOnce(mpsc::Sender<()>, mpsc::Sender<()>) -> Result<(), UblkError> + Send,
    start_dev: impl FnOnce() -> Result<u32, UblkError>,
    ready: impl FnOnce(u32),
    kill_dev: impl FnOnce() -> Result<(), UblkError>,
) -> Result<(), UblkError> {
    let (registered, startup) = mpsc::channel();
    let (errors, failures) = mpsc::channel();
    std::thread::scope(|scope| {
        let queue = scope.spawn(|| run_queue(registered, errors));

        let control = if startup.recv().is_ok() {
            let started = start_dev().and_then(|dev_id| {
                ready(dev_id);
                wait_for_shutdown(shutdown, &failures)
            });
            // Stop before joining so pending fetches wake even on start failure.
            let stopped = kill_dev();
            started.and(stopped)
        } else {
            // The queue thread exited before registration. Join for its error.
            Err(UblkError::InvalidVal)
        };
        queue
            .join()
            .map_err(|_| UblkError::InvalidVal)?
            .and(control)
    })
}

fn wait_for_shutdown(
    shutdown: &mpsc::Receiver<()>,
    failures: &mpsc::Receiver<()>,
) -> Result<(), UblkError> {
    wait_for_shutdown_with_poll(shutdown, failures, Duration::from_millis(100))
}

fn wait_for_shutdown_with_poll(
    shutdown: &mpsc::Receiver<()>,
    failures: &mpsc::Receiver<()>,
    poll_interval: Duration,
) -> Result<(), UblkError> {
    loop {
        // A disconnected sender means wait_and_handle_io exited unexpectedly.
        if !matches!(failures.try_recv(), Err(mpsc::TryRecvError::Empty)) {
            return Err(UblkError::InvalidVal);
        }
        match shutdown.recv_timeout(poll_interval) {
            Ok(()) => return Ok(()),
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => return Err(UblkError::InvalidVal),
        }
    }
}

fn dispatch_request<D: BlockDevice>(
    volume: &Mutex<D>,
    operation: u32,
    has_fua: bool,
    start_sector: u64,
    nr_sectors: u32,
    buffer: &mut [u8],
) -> i32 {
    if operation == libublk::sys::UBLK_IO_OP_FLUSH {
        let Ok(mut volume) = volume.lock() else {
            return -libc::EIO;
        };
        return match volume.dispatch(BlockRequest::Flush) {
            Ok(BlockResponse::Written(_)) => 0,
            Ok(BlockResponse::Read(_)) => -libc::EIO,
            Err(error) => error_to_errno(error),
        };
    }
    if !matches!(
        operation,
        libublk::sys::UBLK_IO_OP_READ | libublk::sys::UBLK_IO_OP_WRITE
    ) {
        return -libc::EOPNOTSUPP;
    }

    let Some(offset) = start_sector.checked_mul(KERNEL_SECTOR_BYTES) else {
        return -libc::EINVAL;
    };
    let Some(length) = usize::try_from(nr_sectors)
        .ok()
        .and_then(|sectors| sectors.checked_mul(KERNEL_SECTOR_BYTES as usize))
    else {
        return -libc::EINVAL;
    };
    if length == 0
        || length > buffer.len()
        || !offset.is_multiple_of(u64::from(LOGICAL_SECTOR_BYTES))
        || !length.is_multiple_of(LOGICAL_SECTOR_BYTES as usize)
    {
        return -libc::EINVAL;
    }
    let Ok(mut volume) = volume.lock() else {
        return -libc::EIO;
    };

    let request = match operation {
        libublk::sys::UBLK_IO_OP_READ => BlockRequest::Read {
            offset,
            length: length as u64,
        },
        libublk::sys::UBLK_IO_OP_WRITE => BlockRequest::Write {
            offset,
            data: &buffer[..length],
            fua: has_fua,
        },
        _ => unreachable!("operation was checked above"),
    };

    match volume.dispatch(request) {
        Ok(BlockResponse::Read(bytes)) => {
            buffer[..length].copy_from_slice(&bytes);
            i32::try_from(length).unwrap_or(-libc::EOVERFLOW)
        }
        Ok(BlockResponse::Written(bytes)) => i32::try_from(bytes).unwrap_or(-libc::EOVERFLOW),
        Err(error) => error_to_errno(error),
    }
}

fn error_to_errno(error: BlockError) -> i32 {
    match error {
        BlockError::DirtyCapacityExceeded => -libc::ENOSPC,
        BlockError::DurableBarrierUnavailable | BlockError::UnsupportedOperation(_) => {
            -libc::EOPNOTSUPP
        }
        BlockError::Format(_) => -libc::EINVAL,
        BlockError::Barrier(error) => {
            eprintln!("ublk durable barrier failed: {error}");
            -libc::EIO
        }
        BlockError::View(_)
        | BlockError::InvalidDirtyCapacity
        | BlockError::BarrierUnresolved
        | BlockError::MutationAdmissionClosed => -libc::EIO,
    }
}

fn complete(
    queue: &UblkQueue,
    tag: u16,
    buffer: &mut [u8],
    result: i32,
    queue_errors: &mpsc::Sender<()>,
) {
    if let Err(error) = queue.complete_io_cmd_unified(tag, BufDesc::Slice(buffer), result) {
        eprintln!("failed to complete ublk request: {error}");
        let _ = queue_errors.send(());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::volume::DirtyVolume;
    use std::collections::HashMap;
    use versionfs_core::format::VolumeGeometry;
    use versionfs_core::identity::{ObjectId, ObjectStoreScopeId};
    use versionfs_core::persistent_map::MapObjectStore;
    use versionfs_core::views::VolumeExtentMap;

    #[derive(Default)]
    struct Store(HashMap<ObjectId, Vec<u8>>);

    impl MapObjectStore for Store {
        fn proof_scope(&self) -> ObjectStoreScopeId {
            ObjectStoreScopeId::from_bytes([7; 16])
        }

        fn get(&self, id: ObjectId) -> Result<Option<Vec<u8>>, String> {
            Ok(self.0.get(&id).cloned())
        }

        fn put(&mut self, id: ObjectId, bytes: Vec<u8>) -> Result<(), String> {
            self.0.insert(id, bytes);
            Ok(())
        }
    }

    #[test]
    fn single_queue_lifecycle_starts_notifies_ready_and_kills_on_shutdown() {
        use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

        let (stop, shutdown) = mpsc::channel();
        let (killed_tx, killed_rx) = mpsc::channel();
        let ready_id = AtomicU32::new(u32::MAX);
        let killed = AtomicBool::new(false);

        let result = coordinate_single_queue(
            &shutdown,
            move |registered, errors| {
                registered.send(()).unwrap();
                drop(registered);
                killed_rx.recv().unwrap();
                drop(errors);
                Ok(())
            },
            || Ok(7),
            |dev_id| {
                ready_id.store(dev_id, Ordering::Release);
                stop.send(()).unwrap();
            },
            || {
                killed.store(true, Ordering::Release);
                killed_tx.send(()).unwrap();
                Ok(())
            },
        );

        assert!(result.is_ok());
        assert_eq!(ready_id.load(Ordering::Acquire), 7);
        assert!(killed.load(Ordering::Acquire));
    }

    #[test]
    fn single_queue_lifecycle_propagates_queue_setup_error_without_starting() {
        use std::sync::atomic::{AtomicBool, Ordering};

        let (_stop, shutdown) = mpsc::channel();
        let started = AtomicBool::new(false);
        let readied = AtomicBool::new(false);
        let killed = AtomicBool::new(false);

        let result = coordinate_single_queue(
            &shutdown,
            |registered, errors| {
                drop(registered);
                drop(errors);
                Err(UblkError::OtherError(-libc::ENOMEM))
            },
            || {
                started.store(true, Ordering::Release);
                Ok(7)
            },
            |_| readied.store(true, Ordering::Release),
            || {
                killed.store(true, Ordering::Release);
                Ok(())
            },
        );

        assert!(matches!(
            result,
            Err(UblkError::OtherError(error)) if error == -libc::ENOMEM
        ));
        assert!(!started.load(Ordering::Acquire));
        assert!(!readied.load(Ordering::Acquire));
        assert!(!killed.load(Ordering::Acquire));
    }

    #[test]
    fn single_queue_lifecycle_kills_device_when_start_fails() {
        use std::sync::atomic::{AtomicBool, Ordering};

        let (_stop, shutdown) = mpsc::channel();
        let (killed_tx, killed_rx) = mpsc::channel();
        let readied = AtomicBool::new(false);
        let killed = AtomicBool::new(false);

        let result = coordinate_single_queue(
            &shutdown,
            move |registered, errors| {
                registered.send(()).unwrap();
                drop(registered);
                killed_rx.recv().unwrap();
                drop(errors);
                Ok(())
            },
            || Err(UblkError::OtherError(-libc::EIO)),
            |_| readied.store(true, Ordering::Release),
            || {
                killed.store(true, Ordering::Release);
                killed_tx.send(()).unwrap();
                Ok(())
            },
        );

        assert!(matches!(
            result,
            Err(UblkError::OtherError(error)) if error == -libc::EIO
        ));
        assert!(!readied.load(Ordering::Acquire));
        assert!(killed.load(Ordering::Acquire));
    }

    #[test]
    fn single_queue_lifecycle_stops_when_queue_exits_unexpectedly() {
        use std::sync::atomic::{AtomicBool, Ordering};

        let (_stop, shutdown) = mpsc::channel();
        let killed = AtomicBool::new(false);

        let result = coordinate_single_queue(
            &shutdown,
            |registered, errors| {
                registered.send(()).unwrap();
                drop(registered);
                drop(errors);
                Ok(())
            },
            || Ok(11),
            |dev_id| assert_eq!(dev_id, 11),
            || {
                killed.store(true, Ordering::Release);
                Ok(())
            },
        );

        assert!(matches!(result, Err(UblkError::InvalidVal)));
        assert!(killed.load(Ordering::Acquire));
    }

    #[test]
    fn wait_for_shutdown_retries_after_timeout_until_shutdown_arrives() {
        let (stop, shutdown) = mpsc::channel();
        let (_errors, failures) = mpsc::channel();

        std::thread::scope(|scope| {
            scope.spawn(|| {
                std::thread::sleep(Duration::from_millis(20));
                stop.send(()).unwrap();
            });
            assert!(
                wait_for_shutdown_with_poll(&shutdown, &failures, Duration::from_millis(5)).is_ok()
            );
        });
    }

    #[test]
    fn queue_failure_or_exit_is_not_a_clean_shutdown() {
        let (stop, shutdown) = mpsc::channel();
        let (errors, failures) = mpsc::channel();
        stop.send(()).unwrap();
        errors.send(()).unwrap();
        assert!(wait_for_shutdown(&shutdown, &failures).is_err());
        drop(errors);
        assert!(wait_for_shutdown(&shutdown, &failures).is_err());
    }

    #[test]
    fn explicit_shutdown_requires_a_live_queue() {
        let (stop, shutdown) = mpsc::channel();
        let (_errors, failures) = mpsc::channel();
        stop.send(()).unwrap();
        assert!(wait_for_shutdown(&shutdown, &failures).is_ok());
        drop(stop);
        assert!(wait_for_shutdown(&shutdown, &failures).is_err());
    }

    #[test]
    #[ignore = "requires privileged Linux with /dev/ublk-control"]
    fn ublk_queue_setup_failure_returns_without_waiting_for_registration() {
        fn fail_queue_setup(
            _queue_id: u16,
            _device: &Arc<UblkDev>,
        ) -> Result<UblkQueue, UblkError> {
            Err(UblkError::OtherError(-libc::ENOMEM))
        }

        let mut store = Store::default();
        let root =
            VolumeExtentMap::empty(VolumeGeometry::new(65_536).unwrap(), &mut store).unwrap();
        let volume = Arc::new(Mutex::new(DirtyVolume::new(store, root, 65_536).unwrap()));
        let (_shutdown_sender, shutdown) = mpsc::channel();

        assert!(matches!(
            run_device_with_queue_initializer(
                "versionfs-queue-failure-test",
                volume,
                shutdown,
                fail_queue_setup,
                |_| {},
            ),
            Err(UblkError::OtherError(error)) if error == -libc::ENOMEM
        ));
    }

    #[test]
    fn ublk_request_validation_rejects_barriers_and_unaligned_ranges() {
        let mut store = Store::default();
        let root =
            VolumeExtentMap::empty(VolumeGeometry::new(65_536).unwrap(), &mut store).unwrap();
        let volume = DirtyVolume::new(store, root, 65_536).unwrap();
        let mutex = Mutex::new(volume);
        let mut buffer = vec![0; 4096];

        assert_eq!(
            dispatch_request(
                &mutex,
                libublk::sys::UBLK_IO_OP_READ,
                false,
                1,
                8,
                &mut buffer,
            ),
            -libc::EINVAL
        );
        assert_eq!(
            dispatch_request(
                &mutex,
                libublk::sys::UBLK_IO_OP_FLUSH,
                false,
                0,
                0,
                &mut buffer,
            ),
            -libc::EOPNOTSUPP
        );
        assert_eq!(
            dispatch_request(
                &mutex,
                libublk::sys::UBLK_IO_OP_WRITE,
                true,
                0,
                8,
                &mut buffer,
            ),
            -libc::EOPNOTSUPP
        );
    }

    #[test]
    fn durable_barrier_error_keeps_the_kernel_io_error_mapping() {
        assert_eq!(
            error_to_errno(BlockError::Barrier("injected S3 timeout".to_owned())),
            -libc::EIO
        );
    }
}
