//! Narrow Linux V4L2 scalar-control ABI boundary.
//!
//! linux-video-core 0.1.1 models v4l2_ext_control with align(4), which does not
//! pack its 64-bit union: offset16/size24 instead of kernel offset12/size20.
//! Do not use that dependency's Value getter/setter on 64-bit Linux.
#![allow(unsafe_code)]
use std::{io, os::fd::RawFd};

#[derive(Clone, Copy)]
pub(super) enum ScalarKind {
    I64,
    U32,
}
#[repr(C)]
struct ScalarControl {
    id: u32,
    size: u32,
    reserved: u32,
    // Bytes have alignment1, so this is a20-byte kernel struct without unaligned
    // Rust references or unions. Copy bytes to/from native scalar values.
    value: [u8; 8],
}
#[repr(C)]
struct Controls {
    which: u32,
    count: u32,
    error_idx: u32,
    request_fd: i32,
    reserved: u32,
    controls: *mut ScalarControl,
}
nix::ioctl_readwrite!(get_controls, b'V', 71, Controls);
nix::ioctl_readwrite!(set_controls, b'V', 72, Controls);

pub(super) fn set_and_get(fd: RawFd, id: u32, kind: ScalarKind, value: i64) -> io::Result<i64> {
    let mut scalar = ScalarControl {
        id,
        size: 0,
        reserved: 0,
        value: [0; 8],
    };
    match kind {
        ScalarKind::I64 => scalar.value = value.to_ne_bytes(),
        ScalarKind::U32 => scalar.value[..4].copy_from_slice(
            &u32::try_from(value)
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid menu index"))?
                .to_ne_bytes(),
        ),
    }
    let mut controls = Controls {
        which: 0,
        count: 1,
        error_idx: 0,
        request_fd: 0,
        reserved: 0,
        controls: &mut scalar,
    };
    // SAFETY: request layout matches linux/videodev2.h and is asserted below.
    // Both stack objects remain alive through synchronous ioctls; count is1,
    // pointer targets a writable20-byte control, no payload pointer is supplied.
    unsafe { set_controls(fd, &mut controls) }?;
    scalar.value = [0; 8];
    // SAFETY: same initialized request and live writable object as above.
    unsafe { get_controls(fd, &mut controls) }?;
    Ok(match kind {
        ScalarKind::I64 => i64::from_ne_bytes(scalar.value),
        ScalarKind::U32 => i64::from(u32::from_ne_bytes(
            scalar.value[..4].try_into().expect("four-byte slice"),
        )),
    })
}
const _: () = assert!(std::mem::size_of::<ScalarControl>() == 20);
const _: () = assert!(std::mem::offset_of!(ScalarControl, value) == 12);
#[cfg(target_pointer_width = "64")]
const _: () = assert!(std::mem::size_of::<Controls>() == 32);
#[cfg(target_pointer_width = "64")]
const _: () = assert!(std::mem::offset_of!(Controls, controls) == 24);
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn invalid_descriptor_returns_error_without_touching_a_device() {
        assert_eq!(
            set_and_get(-1, 0x009a2008, ScalarKind::I64, 2)
                .unwrap_err()
                .raw_os_error(),
            Some(nix::libc::EBADF)
        );
    }
}
