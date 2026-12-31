use std::net::SocketAddr;
use std::os::fd::AsRawFd;
use std::time::{Duration, Instant};

use quinn_udp::{Transmit, UdpSockRef, UdpSocketState};
#[cfg(test)]
use tokio::net::UdpSocket;

use super::pacing_timer::PacingTimer;
use super::shard_batch::{ShardBatch, TransportCompletion, TransportOutcome};
use crate::session::stream::ReadableUdpSocket;

/// Maximum payload of one UDP datagram (65535 minus IPv4/UDP headers).
pub(super) const MAX_UDP_PAYLOAD: usize = 65507;
/// Use the common 64-segment GSO cadence for pacing even when GSO is off.
const MAX_PACING_SEGMENTS: usize = 64;
/// Datagrams per GSO send. A GSO send is one skb in the qdisc, and an AQM
/// qdisc (fq_codel, the common default) drops whole skbs: at the 47 datagrams
/// a 64 KiB send holds at 1392-byte shards, one drop removed a quarter of a
/// 190-shard FEC block, more than the 25% maximum parity can repair. Sixteen
/// keeps a single drop within ~8.5% of such a block at about three times the
/// sendmsg rate (≈11k/s at 2 Gb/s), which pacing already spreads.
const MAX_GSO_SEGMENTS_PER_SEND: usize = 16;

/// Maximum GSO super-packets submitted in one `sendmmsg` call when kernel EDT
/// pacing (`SO_TXTIME` + `fq`) is active. 32 × 16 = 512 shards (~710 KiB),
/// covering a full 4K60 PyroWave frame in one syscall.
#[cfg(target_os = "linux")]
const TXTIME_BATCH_LEN: usize = 32;
/// `SO_SNDBUF` target (doubled by the kernel) applied ONLY to connected EDT
/// peer sockets backed by an `fq` qdisc so one paced frame fits without
/// `WouldBlock`, while staying well below `fq`'s 100-packet `flow_plimit`.
#[cfg(target_os = "linux")]
const TXTIME_SNDBUF_BYTES: usize = 1024 * 1024;
/// Bound how far ahead of `CLOCK_MONOTONIC` we enqueue EDT timestamps into
/// `fq` when frames arrive back-to-back, preventing `flow_plimit` overflow.
#[cfg(target_os = "linux")]
const TXTIME_MAX_LOOKAHEAD_NS: u64 = 6_000_000;
/// Target lead left when sleeping off excess EDT lookahead.
#[cfg(target_os = "linux")]
const TXTIME_LOOKAHEAD_RESUME_NS: u64 = 2_000_000;

/// Keep the uncontended raw-send path without keeping `EPOLLOUT` registered on
/// Tokio's reactor. On the rare `WouldBlock`, dedicated `video-tx` threads wait
/// directly in `poll(POLLOUT)` (checking `should_stop` every millisecond), while
/// async callers register a temporary `WRITABLE` interest for the stall only.
/// Time spent waiting for room in the send buffer is added to `waited`; the
/// uncontended path reads no clock. Returns `None` if `should_stop` interrupts
/// a direct wait.
async fn send_with_readiness(
	socket: &ReadableUdpSocket,
	direct_pacing: bool,
	should_stop: &mut impl FnMut() -> bool,
	would_block_events: &mut u32,
	waited: &mut Duration,
	mut send: impl FnMut() -> std::io::Result<()>,
) -> Option<std::io::Result<()>> {
	let mut send = || {
		let result = send();
		if matches!(&result, Err(e) if e.kind() == std::io::ErrorKind::WouldBlock) {
			*would_block_events = would_block_events.saturating_add(1);
		}
		result
	};
	match send() {
		Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
			let started = Instant::now();
			if direct_pacing {
				let fd = socket.as_raw_fd();
				let result = loop {
					if should_stop() {
						*waited += started.elapsed();
						return None;
					}
					let mut pfd = libc::pollfd {
						fd,
						events: libc::POLLOUT,
						revents: 0,
					};
					// SAFETY: `pfd` points to a valid single-element pollfd for
					// our open socket descriptor.
					let ready = unsafe { libc::poll(&mut pfd, 1, 1) };
					if should_stop() {
						*waited += started.elapsed();
						return None;
					}
					if ready > 0 {
						match send() {
							Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
								// Kernel reported POLLOUT but a multi-segment GSO chunk
								// may still exceed available wmem; pause briefly to avoid
								// spinning on POLLOUT.
								let pause = libc::timespec {
									tv_sec: 0,
									tv_nsec: 100_000,
								};
								// SAFETY: valid relative timespec with null remainder.
								unsafe {
									libc::clock_nanosleep(libc::CLOCK_MONOTONIC, 0, &pause, std::ptr::null_mut());
								}
							},
							other => break other,
						}
					} else if ready < 0 {
						let err = std::io::Error::last_os_error();
						if err.kind() != std::io::ErrorKind::Interrupted {
							break Err(err);
						}
					}
				};
				*waited += started.elapsed();
				Some(result)
			} else {
				let result = socket.async_write_io(send).await;
				*waited += started.elapsed();
				Some(result)
			}
		},
		result => Some(result),
	}
}

fn gso_segments_per_send(max_gso_segments: usize, shard_size: usize) -> usize {
	max_gso_segments
		.min(MAX_UDP_PAYLOAD.checked_div(shard_size).unwrap_or(0))
		.max(1)
}

fn pacing_segments_per_send(shard_size: usize) -> usize {
	gso_segments_per_send(MAX_PACING_SEGMENTS, shard_size)
}

fn network_header_size(addr: SocketAddr) -> usize {
	// UDP plus the IP header. Ethernet framing varies with VLANs and offload.
	if addr.is_ipv4() { 28 } else { 48 }
}

fn wire_bytes(payload_bytes: usize, shard_count: usize, addr: SocketAddr) -> u64 {
	let payload = u64::try_from(payload_bytes).unwrap_or(u64::MAX);
	let headers = u64::try_from(shard_count)
		.unwrap_or(u64::MAX)
		.saturating_mul(network_header_size(addr) as u64);
	payload.saturating_add(headers)
}

/// Transmit pacing for video frames.
///
/// PyroWave frames are paced across their bitrate window or negotiated wired
/// link burst share, anchored to capture time. Conventional inter-frame codecs
/// (H.264, HEVC, AV1) use bounded burst pacing starting at send time
/// (`frame_interval == Duration::ZERO`, `burst_bps > 0`) so single-chunk frames
/// go out immediately while large P-frames and unprotected IDRs do not overflow
/// `SO_SNDBUF` or burst at NIC line rate into slower downstream hops.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct FramePacing {
	/// Negotiated encoder bitrate. A frame is spread across the time its
	/// encoded size represents at this rate.
	pub bitrate_bps: u64,
	/// Capture slot length. The next frame is captured and encoded while this
	/// one is sent, and waits for it: a send that runs past the next slot
	/// delays that frame.
	pub frame_interval: Duration,
	/// Usable share of the host's physical link to the client in bits per
	/// second ([`super::link_budget::usable_link_bps`]); 0 when unknown. No
	/// chunk is scheduled faster than this, also when a late frame catches
	/// up: the excess would only queue in front of the NIC, where the qdisc
	/// drops whole GSO super-packets.
	pub link_bps: u64,
	/// Rate a frame is sent at when it is faster than the bitrate window
	/// ([`super::link_budget::burst_bps`]); 0 spreads every frame across its
	/// bitrate window. The frame still never goes slower than the bitrate.
	pub burst_bps: u64,
}

/// A late frame finishes within this many tenths of its capture slot, so the
/// frame captured at the next tick does not wait behind it.
pub(super) const LATE_FRAME_SLOT_TENTHS: u32 = 9;
/// A late frame is never sent faster than this multiple of the bitrate, also
/// when it was late only for part of its window (it waited for the previous
/// frame's send or a slow encode): no catch-up burst approaches line rate.
const LATE_FRAME_MAX_SPEEDUP: u32 = 4;

/// Duration represented by `encoded_bytes` at the negotiated encoder bitrate.
/// Chunk deadlines are scaled by actual wire bytes, so FEC and headers are
/// spread across this duration without changing the codec bitrate.
fn frame_pacing_duration(encoded_bytes: usize, bitrate_bps: u64) -> Duration {
	if encoded_bytes == 0 || bitrate_bps == 0 {
		return Duration::ZERO;
	}
	let nanos = (encoded_bytes as u128)
		.saturating_mul(8)
		.saturating_mul(1_000_000_000)
		.checked_div(u128::from(bitrate_bps))
		.unwrap_or_default()
		.min(u128::from(u64::MAX));
	Duration::from_nanos(nanos as u64)
}

fn scaled_duration(total: Duration, numerator: u64, denominator: u64) -> Duration {
	if numerator == 0 || denominator == 0 || total.is_zero() {
		return Duration::ZERO;
	}
	let nanos = total
		.as_nanos()
		.saturating_mul(u128::from(numerator))
		.checked_div(u128::from(denominator))
		.unwrap_or_default()
		.min(u128::from(u64::MAX));
	Duration::from_nanos(nanos as u64)
}

pub(crate) fn duration_micros_u64(duration: Duration) -> u64 {
	duration.as_micros().min(u128::from(u64::MAX)) as u64
}

fn pacing_schedule(
	requested: Instant,
	pacing_duration: Duration,
	frame_interval: Duration,
	link_floor: Duration,
	started: Instant,
) -> (Instant, Duration, bool, Duration) {
	let lateness = started.saturating_duration_since(requested);
	// Cap the target transmit window within the capture slot (at least 1 /
	// LATE_FRAME_MAX_SPEEDUP of bitrate duration) so oversized intra frames
	// do not overrun the next capture tick and stall the following frame on
	// network credit.
	let target_duration = if frame_interval.is_zero() {
		pacing_duration
	} else {
		let slot_cap = frame_interval * LATE_FRAME_SLOT_TENTHS / 10;
		pacing_duration
			.min(slot_cap)
			.max(pacing_duration / LATE_FRAME_MAX_SPEEDUP)
	};
	// Every window below also honors the link: a frame larger than the link
	// carries in one slot is late however it is scheduled, and sending it
	// faster than the link only moves the wait into the qdisc, which drops.
	let target_duration = if target_duration.is_zero() {
		target_duration
	} else {
		target_duration.max(link_floor)
	};
	if target_duration.is_zero() || requested >= started {
		return (requested, target_duration, false, lateness);
	}

	match requested.checked_add(target_duration) {
		Some(deadline) if deadline > started => {
			// Encoding, or the previous frame's send, used part of this frame's
			// transmit window. Start now and distribute every chunk across the
			// time that remains; do not dump the already-due prefix as a
			// catch-up burst, nor send faster than LATE_FRAME_MAX_SPEEDUP times
			// the bitrate when little of the window remains.
			let window = deadline
				.duration_since(started)
				.max(pacing_duration / LATE_FRAME_MAX_SPEEDUP)
				.max(link_floor);
			(started, window, false, lateness)
		},
		_ => {
			// The complete window elapsed while encoding or queued behind the
			// previous frame. A fresh full window would add the whole window to
			// the delay and push the send past the next capture slot, so every
			// following frame would queue behind it (slow GPU clocks, a
			// contended queue). Finish before that slot instead, never slower
			// than the bitrate and never faster than LATE_FRAME_MAX_SPEEDUP
			// times it; when even that cannot meet the slot, the frame is late
			// regardless.
			let slot_end = requested.checked_add(frame_interval * LATE_FRAME_SLOT_TENTHS / 10);
			let window = slot_end
				.map_or(pacing_duration, |end| end.saturating_duration_since(started))
				.clamp(pacing_duration / LATE_FRAME_MAX_SPEEDUP, pacing_duration)
				.max(link_floor);
			(started, window, true, lateness)
		},
	}
}

/// Rebase after observed readiness waits or a chunk overrun that consumed the
/// next slot. Ordinary healthy send cost does not extend every pacing interval.
#[cfg_attr(not(test), allow(dead_code))]
fn rebase_after_chunk(
	origin: Instant,
	duration: Duration,
	preceding: u64,
	chunk_wire: u64,
	total: u64,
	completed: Instant,
	waited: bool,
) -> Option<Instant> {
	if duration.is_zero() {
		return None;
	}
	let offset = scaled_duration(duration, preceding, total);
	let next = origin + scaled_duration(duration, preceding.saturating_add(chunk_wire), total);
	if waited || completed >= next {
		Some(completed.checked_sub(offset).unwrap_or(completed))
	} else {
		None
	}
}

/// Chunk-level transmit schedule within one frame's pacing window.
///
/// Minor timer wakeup jitter while the frame deadline still has headroom is
/// absorbed across the remaining chunks (up to [`LATE_FRAME_MAX_SPEEDUP`]) so
/// one slipped wakeup cannot stretch every remaining chunk past the next
/// capture slot. Actual kernel `WouldBlock` backpressure or stalls past the
/// frame deadline rebase at 1x so overdue chunks never dump in a microburst.
struct ChunkPacer {
	base_duration: Duration,
	/// Shortest time the link can carry the whole frame in; re-plans never
	/// compress the remainder below its share of it.
	link_floor: Duration,
	planned_wire_bytes: u64,
	segment_origin: Instant,
	segment_duration: Duration,
	segment_start_wire: u64,
	frame_deadline: Instant,
}

impl ChunkPacer {
	fn new(
		origin: Instant,
		scheduled_duration: Duration,
		base_duration: Duration,
		link_floor: Duration,
		planned_wire_bytes: u64,
	) -> Self {
		Self {
			base_duration,
			link_floor,
			planned_wire_bytes,
			segment_origin: origin,
			segment_duration: scheduled_duration,
			segment_start_wire: 0,
			frame_deadline: origin + scheduled_duration,
		}
	}

	fn deadline_for(&self, preceding_wire_bytes: u64) -> Instant {
		let segment_total = self.planned_wire_bytes.saturating_sub(self.segment_start_wire);
		let segment_done = preceding_wire_bytes.saturating_sub(self.segment_start_wire);
		self.segment_origin + scaled_duration(self.segment_duration, segment_done, segment_total)
	}

	/// Update the schedule after sending `chunk_wire` starting at `preceding`.
	/// Returns `true` when socket backpressure or a full-window overrun forced
	/// a rebase past the current frame deadline.
	fn on_chunk_sent(&mut self, preceding: u64, chunk_wire: u64, completed: Instant, waited: bool) -> bool {
		if self.segment_duration.is_zero() || self.planned_wire_bytes == 0 {
			return false;
		}
		let next_preceding = preceding.saturating_add(chunk_wire);
		let remaining_wire = self.planned_wire_bytes.saturating_sub(next_preceding);
		if remaining_wire == 0 {
			return false;
		}
		let next_deadline = self.deadline_for(next_preceding);
		if !waited && completed < next_deadline {
			return false;
		}

		// Absorb wake jitter inside the frame window and minor deadline slips
		// without counting them as socket backpressure or resetting to 1x spacing.
		// Actual WouldBlock stalls or multi-window stalls (>= base_duration past
		// frame_deadline) rebase at 1x to prevent a catch-up microburst.
		if !waited && completed < self.frame_deadline + self.base_duration {
			let natural_remaining = scaled_duration(self.base_duration, remaining_wire, self.planned_wire_bytes);
			let window_remaining = self.frame_deadline.saturating_duration_since(completed);
			let link_remaining = scaled_duration(self.link_floor, remaining_wire, self.planned_wire_bytes);
			self.segment_origin = completed;
			self.segment_duration = window_remaining
				.max(natural_remaining / LATE_FRAME_MAX_SPEEDUP)
				.max(link_remaining);
			self.segment_start_wire = next_preceding;
			// Keep frame_deadline anchored unless LATE_FRAME_MAX_SPEEDUP caps compression.
			self.frame_deadline = self.segment_origin + self.segment_duration;
			return false;
		}

		// Preserve 1x inter-chunk spacing on kernel backpressure or multi-slot stalls.
		let segment_total = self.planned_wire_bytes.saturating_sub(self.segment_start_wire);
		let offset = scaled_duration(
			self.segment_duration,
			preceding.saturating_sub(self.segment_start_wire),
			segment_total,
		);
		self.segment_origin = completed.checked_sub(offset).unwrap_or(completed);
		self.frame_deadline = self.segment_origin + self.segment_duration;
		true
	}
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct SendStats {
	pub gso_sends: u32,
	pub per_shard_sends: u32,
	pub would_block_events: u32,
	/// Time spent waiting for room in the socket's send buffer.
	pub writable_wait: Duration,
	pub fallback_chunks: u32,
	pub gso_segments_per_send: usize,
	pub final_chunk_segments: usize,
	pub final_chunk_bytes: usize,
	/// Successfully submitted IP/UDP bytes, not confirmed receiver delivery.
	pub wire_bytes: u64,
	pub planned_wire_bytes: u64,
	pub outcome: TransportOutcome,
	pub discarded_datagrams: usize,
	pub discarded_payload_bytes: usize,
	pub elapsed: Duration,
	pub pacing_duration: Duration,
	pub scheduled_pacing_duration: Duration,
	pub initial_pacing_lateness: Duration,
	pub max_pacing_lateness: Duration,
	pub pacing_rebased: bool,
	pub backpressure_rebases: u32,
}

impl SendStats {
	pub fn released(completion: TransportCompletion) -> Self {
		Self {
			outcome: completion.outcome,
			discarded_datagrams: completion.discarded_datagrams,
			discarded_payload_bytes: completion.discarded_payload_bytes,
			elapsed: completion
				.send_started_at
				.map(|start| completion.finished_at.saturating_duration_since(start))
				.unwrap_or_default(),
			..Self::default()
		}
	}
}

#[cfg(test)]
#[derive(Default)]
pub(super) struct SendFaults {
	pub reject_gso: bool,
	pub fail_after: Option<usize>,
	pub stall_after: Option<usize>,
	pub stall_duration: Option<Duration>,
}

/// Direct `clock_nanosleep` for the dedicated `video-tx` OS thread: avoids
/// `timerfd_settime`, `epoll_wait`, and Tokio worker wakeups (~2,000/s at 4K60)
/// while bounding each sleep slice so mid-frame pause/reauth checks remain
/// sub-millisecond. Returns `None` if `should_stop` fires before `deadline`.
///
/// The caller checks `should_stop()` immediately before entering and supplies
/// the `now` already read for the deadline comparison, avoiding an extra
/// `clock_gettime` and `should_stop()` call on the common single-slice sleep.
fn sleep_until_direct(
	mut current: Instant,
	deadline: Instant,
	mut should_stop: impl FnMut() -> bool,
) -> Option<Instant> {
	const MAX_SLICE: Duration = Duration::from_millis(1);
	while current < deadline {
		let remaining = deadline.saturating_duration_since(current).min(MAX_SLICE);
		let req = libc::timespec {
			tv_sec: remaining.as_secs() as libc::time_t,
			tv_nsec: remaining.subsec_nanos() as libc::c_long,
		};
		// SAFETY: `req` is a valid relative duration for `CLOCK_MONOTONIC` and
		// passing a null remainder pointer is explicitly allowed by POSIX/Linux.
		unsafe {
			libc::clock_nanosleep(libc::CLOCK_MONOTONIC, 0, &req, std::ptr::null_mut());
		}
		if should_stop() {
			return None;
		}
		current = Instant::now();
	}
	Some(current)
}

/// UDP socket for video with GSO and frame-aware super-packet pacing.
///
/// A complete intra frame arrives here at once. Submitting all GSO packets
/// back-to-back creates a several-hundred-datagram microburst. GSO is retained,
/// but its chunk boundaries are paced from encoded bytes, negotiated bitrate,
/// and actual per-frame wire bytes.
#[cfg(target_os = "linux")]
fn send_gso_connected(socket: &std::net::UdpSocket, chunk: &[u8], segment_size: usize) -> std::io::Result<()> {
	use std::os::fd::AsRawFd;

	let mut iov = libc::iovec {
		iov_base: chunk.as_ptr().cast_mut().cast(),
		iov_len: chunk.len(),
	};
	#[repr(C, align(8))]
	struct CmsgBuf([u8; 32]);
	let mut cmsg_buf = CmsgBuf([0u8; 32]);
	// SAFETY: `msghdr` is an all-zero-valid C struct populated below before use.
	let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
	msg.msg_iov = &raw mut iov;
	msg.msg_iovlen = 1;
	if chunk.len() > segment_size {
		let seg = u16::try_from(segment_size).map_err(|_| std::io::ErrorKind::InvalidInput)?;
		// SAFETY: `CMSG_SPACE(2)` is 24 bytes on 64-bit Linux, strictly within our 8-byte-aligned 32-byte buffer.
		let cmsg_space = unsafe { libc::CMSG_SPACE(std::mem::size_of::<u16>() as u32) as usize };
		debug_assert!(cmsg_space <= cmsg_buf.0.len());
		msg.msg_control = cmsg_buf.0.as_mut_ptr().cast();
		msg.msg_controllen = cmsg_space as _;
		// SAFETY: `msg_control` is valid, 8-byte aligned, and large enough for one `u16` cmsg.
		unsafe {
			let cmsg = libc::CMSG_FIRSTHDR(&raw const msg);
			(*cmsg).cmsg_level = libc::SOL_UDP;
			(*cmsg).cmsg_type = libc::UDP_SEGMENT;
			(*cmsg).cmsg_len = libc::CMSG_LEN(std::mem::size_of::<u16>() as u32) as _;
			std::ptr::copy_nonoverlapping(
				seg.to_ne_bytes().as_ptr(),
				libc::CMSG_DATA(cmsg),
				std::mem::size_of::<u16>(),
			);
		}
	}
	// SAFETY: `socket` is a valid connected non-blocking UDP socket; `iov`,
	// `chunk`, and optional `cmsg_buf` remain valid for the duration of the syscall.
	let rc = unsafe { libc::sendmsg(socket.as_raw_fd(), &raw const msg, libc::MSG_DONTWAIT) };
	if rc >= 0 {
		Ok(())
	} else {
		Err(std::io::Error::last_os_error())
	}
}

#[cfg(target_os = "linux")]
fn monotonic_now_ns() -> u64 {
	let mut ts = libc::timespec { tv_sec: 0, tv_nsec: 0 };
	// SAFETY: `ts` is a valid stack timespec for `CLOCK_MONOTONIC`.
	unsafe {
		libc::clock_gettime(libc::CLOCK_MONOTONIC, &raw mut ts);
	}
	(ts.tv_sec as u64)
		.saturating_mul(1_000_000_000)
		.saturating_add(ts.tv_nsec as u64)
}

#[cfg(target_os = "linux")]
fn enable_socket_txtime(socket: &std::net::UdpSocket) -> std::io::Result<()> {
	use std::os::fd::AsRawFd;

	#[repr(C)]
	struct SockTxtime {
		clockid: libc::clockid_t,
		flags: u32,
	}
	const SO_TXTIME: libc::c_int = 61;

	let cfg = SockTxtime {
		clockid: libc::CLOCK_MONOTONIC,
		flags: 0,
	};
	// SAFETY: `socket` is an open UDP descriptor and `cfg` matches Linux's
	// `struct sock_txtime` layout for `SO_TXTIME`.
	let rc = unsafe {
		libc::setsockopt(
			socket.as_raw_fd(),
			libc::SOL_SOCKET,
			SO_TXTIME,
			(&raw const cfg).cast(),
			std::mem::size_of::<SockTxtime>() as libc::socklen_t,
		)
	};
	if rc < 0 {
		return Err(std::io::Error::last_os_error());
	}
	let _ = socket2::SockRef::from(socket).set_send_buffer_size(TXTIME_SNDBUF_BYTES);
	Ok(())
}

#[cfg(target_os = "linux")]
fn peer_qdisc_supports_txtime(peer: SocketAddr) -> Option<String> {
	let unspecified = if peer.is_ipv4() {
		std::net::IpAddr::from([0, 0, 0, 0])
	} else {
		std::net::IpAddr::from([0u16; 8])
	};
	let (interface, ifindex) = crate::webserver::routed_interface(unspecified, peer.ip())?;
	match super::qdisc_stats::supports_monotonic_txtime(ifindex) {
		Ok(true) => Some(interface),
		Ok(false) => {
			tracing::debug!(
				interface,
				%peer,
				"Egress qdisc does not honor CLOCK_MONOTONIC SO_TXTIME; keeping userspace pacing"
			);
			None
		},
		Err(error) => {
			tracing::debug!(%error, interface, %peer, "Cannot inspect egress qdisc for SO_TXTIME");
			None
		},
	}
}

/// Submit up to [`TXTIME_BATCH_LEN`] GSO super-packets in one `sendmmsg` call,
/// tagging each with `SCM_TXTIME` (and `UDP_SEGMENT` when multi-segment) so
/// `sch_fq` paces departure in kernel space without per-chunk sleeps.
#[cfg(target_os = "linux")]
fn send_gso_txtime_batch(
	socket: &std::net::UdpSocket,
	chunks: &[&[u8]],
	deadlines_ns: &[u64],
	segment_size: usize,
) -> std::io::Result<usize> {
	use std::os::fd::AsRawFd;

	const SCM_TXTIME: libc::c_int = 61;

	debug_assert!(!chunks.is_empty());
	debug_assert_eq!(chunks.len(), deadlines_ns.len());
	let count = chunks.len().min(TXTIME_BATCH_LEN);
	let seg = u16::try_from(segment_size).map_err(|_| std::io::ErrorKind::InvalidInput)?;

	// SAFETY: `CMSG_SPACE(2) + CMSG_SPACE(8)` is 48 bytes on 64-bit Linux,
	// strictly within our 8-byte-aligned 64-byte per-message control buffer.
	let seg_space = unsafe { libc::CMSG_SPACE(std::mem::size_of::<u16>() as u32) as usize };
	let txtime_space = unsafe { libc::CMSG_SPACE(std::mem::size_of::<u64>() as u32) as usize };
	debug_assert!(seg_space + txtime_space <= 64);

	#[repr(C, align(8))]
	#[derive(Clone, Copy)]
	struct CmsgBuf([u8; 64]);

	let mut iovs = [libc::iovec {
		iov_base: std::ptr::null_mut(),
		iov_len: 0,
	}; TXTIME_BATCH_LEN];
	let mut cmsgs = [CmsgBuf([0u8; 64]); TXTIME_BATCH_LEN];
	// SAFETY: `mmsghdr` is an all-zero-valid C struct populated below before use.
	let mut msgs: [libc::mmsghdr; TXTIME_BATCH_LEN] = unsafe { std::mem::zeroed() };

	for i in 0..count {
		let chunk = chunks[i];
		let txtime = deadlines_ns[i];
		iovs[i] = libc::iovec {
			iov_base: chunk.as_ptr().cast_mut().cast(),
			iov_len: chunk.len(),
		};
		let hdr = &mut msgs[i].msg_hdr;
		hdr.msg_iov = &raw mut iovs[i];
		hdr.msg_iovlen = 1;
		hdr.msg_control = cmsgs[i].0.as_mut_ptr().cast();

		if chunk.len() > segment_size {
			hdr.msg_controllen = (seg_space + txtime_space) as _;
			// SAFETY: `msg_control` is valid, 8-byte aligned, and sized for
			// `UDP_SEGMENT` (`u16`) followed by `SCM_TXTIME` (`u64`).
			unsafe {
				let cmsg_seg = libc::CMSG_FIRSTHDR(hdr);
				(*cmsg_seg).cmsg_level = libc::SOL_UDP;
				(*cmsg_seg).cmsg_type = libc::UDP_SEGMENT;
				(*cmsg_seg).cmsg_len = libc::CMSG_LEN(std::mem::size_of::<u16>() as u32) as _;
				std::ptr::copy_nonoverlapping(
					seg.to_ne_bytes().as_ptr(),
					libc::CMSG_DATA(cmsg_seg),
					std::mem::size_of::<u16>(),
				);

				let cmsg_tx = libc::CMSG_NXTHDR(hdr, cmsg_seg);
				debug_assert!(!cmsg_tx.is_null());
				(*cmsg_tx).cmsg_level = libc::SOL_SOCKET;
				(*cmsg_tx).cmsg_type = SCM_TXTIME;
				(*cmsg_tx).cmsg_len = libc::CMSG_LEN(std::mem::size_of::<u64>() as u32) as _;
				std::ptr::copy_nonoverlapping(
					txtime.to_ne_bytes().as_ptr(),
					libc::CMSG_DATA(cmsg_tx),
					std::mem::size_of::<u64>(),
				);
			}
		} else {
			hdr.msg_controllen = txtime_space as _;
			// SAFETY: `msg_control` is valid, 8-byte aligned, and sized for one `u64` cmsg.
			unsafe {
				let cmsg_tx = libc::CMSG_FIRSTHDR(hdr);
				(*cmsg_tx).cmsg_level = libc::SOL_SOCKET;
				(*cmsg_tx).cmsg_type = SCM_TXTIME;
				(*cmsg_tx).cmsg_len = libc::CMSG_LEN(std::mem::size_of::<u64>() as u32) as _;
				std::ptr::copy_nonoverlapping(
					txtime.to_ne_bytes().as_ptr(),
					libc::CMSG_DATA(cmsg_tx),
					std::mem::size_of::<u64>(),
				);
			}
		}
	}

	// SAFETY: `socket` is a valid non-blocking connected UDP descriptor, and
	// `msgs[..count]` reference pinned stack arrays (`iovs`, `cmsgs`) and
	// caller-borrowed `chunks` slices that stay live for the syscall.
	let sent = unsafe {
		libc::sendmmsg(
			socket.as_raw_fd(),
			msgs.as_mut_ptr(),
			count as libc::c_uint,
			libc::MSG_DONTWAIT,
		)
	};
	if sent < 0 {
		Err(std::io::Error::last_os_error())
	} else {
		Ok(sent as usize)
	}
}

pub(crate) struct UdpGsoSocket {
	#[cfg(test)]
	pub(super) faults: SendFaults,
	#[cfg(test)]
	chunk_starts: Vec<Instant>,
	socket: ReadableUdpSocket,
	connected: Option<(SocketAddr, ReadableUdpSocket)>,
	qos: bool,
	udp_state: UdpSocketState,
	disable_gso: bool,
	disable_txtime: bool,
	txtime_enabled: bool,
	#[cfg(target_os = "linux")]
	last_txtime_ns: Option<u64>,
	direct_pacing: bool,
	pacing_timer: Option<PacingTimer>,
	pacing_timer_initialized: bool,
}

impl std::os::fd::AsRawFd for UdpGsoSocket {
	fn as_raw_fd(&self) -> std::os::fd::RawFd {
		self.socket.as_raw_fd()
	}
}

impl UdpGsoSocket {
	pub async fn new(address: &str, port: u16) -> Result<Self, ()> {
		let socket = ReadableUdpSocket::bind_reusable((address, port))
			.await
			.map_err(|e| tracing::error!("Failed to bind to UDP socket: {e}"))?;
		// Keep the OS default SO_SNDBUF (`net.core.wmem_default`, ~208 KiB); do
		// not raise it. For UDP it is the only bound on what one socket queues
		// below it, since sent bytes stay charged until the NIC completes them.
		// A larger buffer let a frame park milliseconds of GSO sends in the
		// qdisc, past `fq`'s per-flow limit (100 sends) or `fq_codel`'s 5 ms
		// target, which drop them after sendmsg already succeeded. At the
		// default the socket reports WouldBlock first and the rest of the frame
		// waits in the pacer, where nothing is dropped.
		let udp_state = UdpSocketState::new(UdpSockRef::from(socket.as_std()))
			.map_err(|e| tracing::error!("Failed to initialize UDP socket state: {e}"))?;
		// Diagnostic-only bypass; intentionally not a user-facing tuning knob.
		let disable_gso = std::env::var_os("MOONSHINE_VIDEO_DISABLE_GSO").is_some();
		let disable_txtime = std::env::var("MOONSHINE_VIDEO_TXTIME")
			.ok()
			.is_some_and(|v| matches!(v.as_str(), "0" | "false" | "off"));
		if disable_gso {
			tracing::warn!("Video UDP GSO disabled by MOONSHINE_VIDEO_DISABLE_GSO; using per-shard sends");
		} else if udp_state.max_gso_segments() > 1 {
			tracing::debug!("GSO enabled, max segments: {}", udp_state.max_gso_segments());
		} else {
			tracing::debug!("GSO not available, using per-shard sends");
		}
		Ok(Self {
			#[cfg(test)]
			faults: SendFaults::default(),
			#[cfg(test)]
			chunk_starts: Vec::new(),
			socket,
			connected: None,
			qos: false,
			udp_state,
			disable_gso,
			disable_txtime,
			txtime_enabled: false,
			#[cfg(target_os = "linux")]
			last_txtime_ns: None,
			direct_pacing: false,
			pacing_timer: None,
			pacing_timer_initialized: false,
		})
	}

	pub(crate) fn set_qos(&mut self, enabled: bool) {
		self.qos = enabled;
		if let Some((_, connected)) = &self.connected {
			crate::session::stream::qos::apply(
				connected.as_std(),
				crate::session::stream::qos::MediaClass::Video,
				enabled,
			);
		}
	}

	/// Maintain a connected `SO_REUSEPORT` send socket for `peer` so outgoing
	/// GSO sends reuse the kernel's cached route (`sk_dst_cache`) instead of
	/// calling `ip_route_output_flow` on every chunk. Drops it when `peer` is `None`.
	pub(crate) fn sync_peer(&mut self, peer: Option<SocketAddr>) {
		let Some(addr) = peer else {
			self.connected = None;
			self.txtime_enabled = false;
			#[cfg(target_os = "linux")]
			{
				self.last_txtime_ns = None;
			}
			return;
		};
		if self.connected.as_ref().is_some_and(|(cur, _)| *cur == addr) {
			return;
		}
		self.connected = None;
		self.txtime_enabled = false;
		#[cfg(target_os = "linux")]
		{
			self.last_txtime_ns = None;
		}
		if let Some(std_socket) = ReadableUdpSocket::open_connected_peer(
			self.socket.as_std(),
			addr,
			crate::session::stream::qos::MediaClass::Video,
			self.qos,
		) {
			#[cfg(target_os = "linux")]
			if self.direct_pacing
				&& !self.disable_gso
				&& !self.disable_txtime
				&& self.udp_state.max_gso_segments() > 1
				&& let Some(interface) = peer_qdisc_supports_txtime(addr)
			{
				match enable_socket_txtime(&std_socket) {
					Ok(()) => {
						self.txtime_enabled = true;
						tracing::info!(
							interface,
							%addr,
							"Video transport enabled kernel EDT pacing (SO_TXTIME + sendmmsg)"
						);
					},
					Err(error) => {
						tracing::debug!(%error, interface, %addr, "SO_TXTIME unavailable; keeping userspace pacing");
					},
				}
			}
			if let Ok(tokio_sock) = tokio::net::UdpSocket::from_std(std_socket)
				&& let Ok(readable) = ReadableUdpSocket::from_tokio(tokio_sock)
			{
				self.connected = Some((addr, readable));
			} else {
				self.txtime_enabled = false;
			}
		}
	}

	/// Enable direct `clock_nanosleep` pacing when this socket is driven by a
	/// dedicated OS thread (`video-tx`) rather than a shared Tokio worker.
	pub(crate) fn set_direct_pacing(&mut self, enabled: bool) {
		self.direct_pacing = enabled;
	}

	#[cfg(test)]
	pub(super) fn force_no_gso_for_test(&mut self) {
		self.disable_gso = true;
	}

	pub fn local_addr(&self) -> std::io::Result<SocketAddr> {
		self.socket.local_addr()
	}

	/// Datagrams [`Self::send_batch`] submits (and paces) together for a shard size.
	pub fn segments_per_send(&self, shard_size: usize) -> usize {
		if !self.disable_gso && self.udp_state.max_gso_segments() > 1 {
			gso_segments_per_send(
				self.udp_state.max_gso_segments().min(MAX_GSO_SEGMENTS_PER_SEND),
				shard_size,
			)
		} else {
			pacing_segments_per_send(shard_size)
		}
	}

	pub async fn recv_from(&self, buf: &mut [u8]) -> std::io::Result<(usize, SocketAddr)> {
		self.socket.recv_from(buf).await
	}

	/// Non-blocking receive; `WouldBlock` when no datagram is queued.
	pub fn try_recv_from(&self, buf: &mut [u8]) -> std::io::Result<(usize, SocketAddr)> {
		self.socket.try_recv_from(buf)
	}

	/// Send a packetized video frame, pacing GSO chunks when `pacing` is set.
	pub async fn send_batch(
		&mut self,
		batch: &mut ShardBatch,
		addr: SocketAddr,
		pacing: Option<FramePacing>,
	) -> SendStats {
		self.send_batch_interruptible(batch, addr, pacing, || false)
			.await
			.expect("uninterruptible send_batch cannot be interrupted")
	}

	/// Like [`Self::send_batch`], returning `None` if `should_stop` triggers
	/// mid-frame while pacing on the dedicated `video-tx` thread.
	pub async fn send_batch_interruptible(
		&mut self,
		batch: &mut ShardBatch,
		addr: SocketAddr,
		pacing: Option<FramePacing>,
		mut should_stop: impl FnMut() -> bool,
	) -> Option<SendStats> {
		let started = Instant::now();
		*batch.transport_parts().1 = TransportOutcome::default();
		let shard_size = batch.shard_size();
		let shard_count = batch.shard_count();
		let mut stats = SendStats {
			planned_wire_bytes: wire_bytes(batch.as_bytes().len(), shard_count, addr),
			..Default::default()
		};
		if shard_size == 0 || shard_count == 0 {
			return Some(stats);
		}

		let gso_available = !self.disable_gso && self.udp_state.max_gso_segments() > 1;
		let mut gso_active = gso_available;
		let segments_per_send = self.segments_per_send(shard_size);
		stats.gso_segments_per_send = if gso_available { segments_per_send } else { 0 };
		let chunk_bytes = segments_per_send.saturating_mul(shard_size).max(shard_size);
		let pacing_duration = pacing
			.map(|pacing| frame_pacing_duration(batch.encoded_size(), pacing.bitrate_bps))
			.unwrap_or_default();
		if !self.direct_pacing && !pacing_duration.is_zero() && !self.pacing_timer_initialized {
			self.pacing_timer_initialized = true;
			match PacingTimer::new() {
				Ok(timer) => self.pacing_timer = Some(timer),
				Err(error) => tracing::warn!(%error, "High-resolution video pacing unavailable; using Tokio timer"),
			}
		}
		// Under link pacing, a frame is done in the time it takes at its burst
		// rate when that is shorter than its bitrate window: its last datagram,
		// which the decoder waits for, arrives that much sooner.
		let pacing_duration = match pacing {
			Some(pacing) if pacing.burst_bps > 0 && !pacing_duration.is_zero() => {
				pacing_duration.min(super::link_budget::serialization_floor(
					pacing.burst_bps,
					stats.planned_wire_bytes,
					u64::try_from(shard_count).unwrap_or(u64::MAX),
				))
			},
			_ => pacing_duration,
		};
		stats.pacing_duration = pacing_duration;
		let link_floor = pacing
			.map(|pacing| {
				super::link_budget::serialization_floor(
					pacing.link_bps,
					stats.planned_wire_bytes,
					u64::try_from(shard_count).unwrap_or(u64::MAX),
				)
			})
			.unwrap_or_default();
		let requested_pacing_origin = batch.pacing_origin().unwrap_or(started);
		// A frame whose pacing window elapsed during encode, or while it waited
		// behind the previous frame, is already late. Rebase it instead of
		// releasing every overdue GSO chunk as one catch-up burst. The
		// pipeline's frame credits bound how many frames can wait here.
		let (pacing_origin, scheduled_pacing_duration, pacing_rebased, initial_lateness) = pacing_schedule(
			requested_pacing_origin,
			pacing_duration,
			pacing.map(|pacing| pacing.frame_interval).unwrap_or_default(),
			link_floor,
			started,
		);
		stats.pacing_rebased = pacing_rebased;
		stats.initial_pacing_lateness = initial_lateness;
		stats.scheduled_pacing_duration = scheduled_pacing_duration;
		let mut pacer = ChunkPacer::new(
			pacing_origin,
			scheduled_pacing_duration,
			pacing_duration,
			link_floor,
			stats.planned_wire_bytes,
		);
		let header_size = network_header_size(addr) as u64;
		let mut preceding_wire_bytes = 0u64;

		let (bytes, outcome) = batch.transport_parts();

		#[cfg(target_os = "linux")]
		let mut txtime_chunk_offset = 0usize;
		#[cfg(target_os = "linux")]
		if self.txtime_enabled
			&& self.direct_pacing
			&& gso_active
			&& !pacer.segment_duration.is_zero()
			&& self.connected.as_ref().is_some_and(|(cur, _)| *cur == addr)
		{
			let mut started_ns = monotonic_now_ns();
			let origin_offset_ns = pacing_origin
				.saturating_duration_since(started)
				.as_nanos()
				.min(u128::from(u64::MAX)) as u64;
			let mut origin_ns = started_ns.saturating_add(origin_offset_ns);
			if let Some(prev_end_ns) = self.last_txtime_ns
				&& prev_end_ns > origin_ns
			{
				origin_ns = prev_end_ns;
			}
			// Keep at most TXTIME_MAX_LOOKAHEAD_NS queued ahead in `fq` so
			// back-to-back burst frames cannot overrun `fq`'s flow_plimit.
			if origin_ns > started_ns.saturating_add(TXTIME_MAX_LOOKAHEAD_NS) {
				let wait_ns = origin_ns
					.saturating_sub(started_ns)
					.saturating_sub(TXTIME_LOOKAHEAD_RESUME_NS);
				if wait_ns > 0 {
					let now = Instant::now();
					sleep_until_direct(now, now + Duration::from_nanos(wait_ns), &mut should_stop)?;
					started_ns = monotonic_now_ns();
					if origin_ns < started_ns {
						origin_ns = started_ns;
					}
				}
			}

			let mut txtime_failed = false;
			let mut chunk_iter = bytes.chunks(chunk_bytes).peekable();
			let mut chunk_buf: [&[u8]; TXTIME_BATCH_LEN] = [&[]; TXTIME_BATCH_LEN];
			let mut deadline_buf = [0u64; TXTIME_BATCH_LEN];
			let mut wire_buf = [0u64; TXTIME_BATCH_LEN];
			let mut seg_buf = [0usize; TXTIME_BATCH_LEN];
			let mut batch_preceding_wire = 0u64;

			while chunk_iter.peek().is_some() && !txtime_failed {
				if should_stop() {
					return None;
				}
				let mut batch_len = 0usize;
				while batch_len < TXTIME_BATCH_LEN {
					let Some(chunk) = chunk_iter.next() else {
						break;
					};
					let chunk_segments = chunk.len().div_ceil(shard_size);
					let chunk_wire = u64::try_from(chunk.len()).unwrap_or(u64::MAX).saturating_add(
						u64::try_from(chunk_segments)
							.unwrap_or(u64::MAX)
							.saturating_mul(header_size),
					);
					let offset_ns = scaled_duration(
						scheduled_pacing_duration,
						batch_preceding_wire,
						stats.planned_wire_bytes,
					)
					.as_nanos()
					.min(u128::from(u64::MAX)) as u64;
					chunk_buf[batch_len] = chunk;
					deadline_buf[batch_len] = origin_ns.saturating_add(offset_ns);
					wire_buf[batch_len] = chunk_wire;
					seg_buf[batch_len] = chunk_segments;
					batch_preceding_wire = batch_preceding_wire.saturating_add(chunk_wire);
					batch_len += 1;
				}

				let mut sent_in_batch = 0usize;
				let conn = &self.connected.as_ref().expect("checked connected peer").1;
				while sent_in_batch < batch_len {
					if should_stop() {
						return None;
					}
					let mut sent_now = 0usize;
					let res = send_with_readiness(
						conn,
						true,
						&mut should_stop,
						&mut stats.would_block_events,
						&mut stats.writable_wait,
						|| {
							#[cfg(test)]
							if self.faults.reject_gso {
								return Err(std::io::ErrorKind::InvalidInput.into());
							}
							match send_gso_txtime_batch(
								conn.as_std(),
								&chunk_buf[sent_in_batch..batch_len],
								&deadline_buf[sent_in_batch..batch_len],
								shard_size,
							) {
								Ok(n) if n > 0 => {
									sent_now = n;
									Ok(())
								},
								Ok(_) => Err(std::io::ErrorKind::WouldBlock.into()),
								Err(e) => Err(e),
							}
						},
					)
					.await?;

					match res {
						Ok(()) => {
							for i in sent_in_batch..sent_in_batch + sent_now {
								stats.gso_sends = stats.gso_sends.saturating_add(1);
								stats.final_chunk_segments = seg_buf[i];
								stats.final_chunk_bytes = chunk_buf[i].len();
								outcome.attempted_datagrams += seg_buf[i];
								outcome.attempted_payload_bytes += chunk_buf[i].len();
								outcome.submitted_datagrams += seg_buf[i];
								outcome.submitted_payload_bytes += chunk_buf[i].len();
								preceding_wire_bytes = preceding_wire_bytes.saturating_add(wire_buf[i]);
							}
							sent_in_batch += sent_now;
							txtime_chunk_offset += sent_now;
						},
						Err(error) => {
							tracing::warn!(%error, "SO_TXTIME sendmmsg failed; falling back to userspace pacing");
							self.txtime_enabled = false;
							self.last_txtime_ns = None;
							txtime_failed = true;
							break;
						},
					}
				}
			}

			if !txtime_failed {
				let frame_span_ns = scheduled_pacing_duration.as_nanos().min(u128::from(u64::MAX)) as u64;
				self.last_txtime_ns = Some(origin_ns.saturating_add(frame_span_ns));
				stats.outcome = *outcome;
				stats.wire_bytes = wire_bytes(outcome.submitted_payload_bytes, outcome.submitted_datagrams, addr);
				stats.elapsed = Instant::now().saturating_duration_since(started);
				return Some(stats);
			}
		}

		let mut last_now = started;
		#[cfg(target_os = "linux")]
		let remaining_bytes = &bytes[txtime_chunk_offset.saturating_mul(chunk_bytes).min(bytes.len())..];
		#[cfg(not(target_os = "linux"))]
		let remaining_bytes = bytes;
		for chunk in remaining_bytes.chunks(chunk_bytes) {
			if should_stop() {
				return None;
			}
			if !pacer.segment_duration.is_zero() {
				let deadline = pacer.deadline_for(preceding_wire_bytes);
				let now = if preceding_wire_bytes == 0 { started } else { last_now };
				let woken = if now < deadline {
					if self.direct_pacing {
						sleep_until_direct(now, deadline, &mut should_stop)?
					} else if let Some(timer) = &mut self.pacing_timer {
						match timer.sleep_until(deadline).await {
							Ok(woken) => woken,
							Err(error) => {
								tracing::warn!(%error, "High-resolution video pacing failed; using Tokio timer");
								self.pacing_timer = None;
								tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)).await;
								Instant::now()
							},
						}
					} else {
						tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)).await;
						Instant::now()
					}
				} else {
					let lateness = now.saturating_duration_since(deadline);
					if preceding_wire_bytes == 0 && !stats.pacing_rebased {
						stats.initial_pacing_lateness = lateness;
					}
					now
				};
				// Include timer wakeup overshoot, not only arrival after a deadline.
				stats.max_pacing_lateness = stats.max_pacing_lateness.max(woken.saturating_duration_since(deadline));
			}

			#[cfg(test)]
			self.chunk_starts.push(Instant::now());
			let chunk_segments = chunk.len().div_ceil(shard_size);
			stats.final_chunk_segments = chunk_segments;
			stats.final_chunk_bytes = chunk.len();
			let before_would_block = stats.would_block_events;
			let mut chunk_would_block = false;
			if gso_active {
				outcome.attempted_datagrams += chunk_segments;
				outcome.attempted_payload_bytes += chunk.len();
				let connected = self.connected.as_ref().filter(|(cur, _)| *cur == addr).map(|(_, s)| s);
				let active_socket = connected.unwrap_or(&self.socket);
				let transmit = Transmit {
					destination: addr,
					ecn: None,
					contents: chunk,
					segment_size: Some(shard_size),
					src_ip: None,
				};
				let result = send_with_readiness(
					active_socket,
					self.direct_pacing,
					&mut should_stop,
					&mut stats.would_block_events,
					&mut stats.writable_wait,
					|| {
						#[cfg(test)]
						if self.faults.reject_gso {
							return Err(std::io::ErrorKind::InvalidInput.into());
						}
						#[cfg(target_os = "linux")]
						let result = if let Some(conn) = connected {
							send_gso_connected(conn.as_std(), chunk, shard_size)
						} else {
							self.udp_state
								.try_send(UdpSockRef::from(self.socket.as_std()), &transmit)
						};
						#[cfg(not(target_os = "linux"))]
						let result = self
							.udp_state
							.try_send(UdpSockRef::from(self.socket.as_std()), &transmit);
						chunk_would_block |= matches!(&result, Err(e) if e.kind() == std::io::ErrorKind::WouldBlock);
						result
					},
				)
				.await?;
				if let Err(e) = result {
					gso_active = false;
					stats.fallback_chunks = stats.fallback_chunks.saturating_add(1);
					outcome.last_error = Some(e.kind());
					stats.per_shard_sends = stats.per_shard_sends.saturating_add(
						self.send_shards(
							chunk,
							shard_size,
							addr,
							(&mut stats.would_block_events, &mut stats.writable_wait),
							outcome,
							true,
							&mut should_stop,
						)
						.await?,
					);
				} else {
					stats.gso_sends = stats.gso_sends.saturating_add(1);
					outcome.submitted_datagrams += chunk_segments;
					outcome.submitted_payload_bytes += chunk.len();
				}
			} else {
				stats.per_shard_sends = stats.per_shard_sends.saturating_add(
					self.send_shards(
						chunk,
						shard_size,
						addr,
						(&mut stats.would_block_events, &mut stats.writable_wait),
						outcome,
						false,
						&mut should_stop,
					)
					.await?,
				);
			}

			let chunk_wire_bytes = u64::try_from(chunk.len()).unwrap_or(u64::MAX).saturating_add(
				u64::try_from(chunk_segments)
					.unwrap_or(u64::MAX)
					.saturating_mul(header_size),
			);
			last_now = Instant::now();
			// Socket backpressure or full-window stalls rebase remaining chunks at
			// 1x; minor wakeup jitter inside the frame window is absorbed evenly
			// across remaining chunks so frames stay within their capture slot.
			if pacer.on_chunk_sent(
				preceding_wire_bytes,
				chunk_wire_bytes,
				last_now,
				chunk_would_block || stats.would_block_events > before_would_block,
			) {
				stats.backpressure_rebases = stats.backpressure_rebases.saturating_add(1);
			}
			preceding_wire_bytes = preceding_wire_bytes.saturating_add(chunk_wire_bytes);
		}
		stats.outcome = *outcome;
		stats.wire_bytes = wire_bytes(outcome.submitted_payload_bytes, outcome.submitted_datagrams, addr);
		stats.elapsed = last_now.saturating_duration_since(started);
		Some(stats)
	}

	#[allow(clippy::too_many_arguments)]
	async fn send_shards(
		&self,
		bytes: &[u8],
		shard_size: usize,
		addr: SocketAddr,
		(would_block, waited): (&mut u32, &mut Duration),
		outcome: &mut TransportOutcome,
		already_attempted: bool,
		should_stop: &mut impl FnMut() -> bool,
	) -> Option<u32> {
		if shard_size == 0 {
			return Some(0);
		}
		let mut sent = 0;
		for shard in bytes.chunks(shard_size) {
			if !already_attempted {
				outcome.attempted_datagrams += 1;
				outcome.attempted_payload_bytes += shard.len();
			}
			#[cfg(test)]
			if self.faults.stall_after == Some(outcome.submitted_datagrams) {
				*would_block += 1;
				match self.faults.stall_duration {
					Some(delay) => tokio::time::sleep(delay).await,
					None => std::future::pending::<()>().await,
				}
			}
			// Use the same readiness and stall observation as raw GSO sends.
			let connected = self.connected.as_ref().filter(|(cur, _)| *cur == addr).map(|(_, s)| s);
			let active_socket = connected.unwrap_or(&self.socket);
			let result = send_with_readiness(
				active_socket,
				self.direct_pacing,
				should_stop,
				would_block,
				waited,
				|| {
					#[cfg(test)]
					if self.faults.fail_after.is_some_and(|n| outcome.submitted_datagrams >= n) {
						return Err(std::io::ErrorKind::NetworkUnreachable.into());
					}
					let res = if let Some(conn) = connected {
						socket2::SockRef::from(conn.as_std()).send(shard)
					} else {
						socket2::SockRef::from(self.socket.as_std()).send_to(shard, &addr.into())
					};
					res.and_then(|n| {
						if n == shard.len() {
							Ok(())
						} else {
							Err(std::io::ErrorKind::WriteZero.into())
						}
					})
				},
			)
			.await?;
			match result {
				Ok(()) => {
					sent += 1;
					outcome.submitted_datagrams += 1;
					outcome.submitted_payload_bytes += shard.len();
				},
				Err(error) => {
					outcome.last_error = Some(error.kind());
					outcome.failed_datagrams += 1;
				},
			}
		}
		Some(sent)
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::session::stream::video::shard_batch::ShardBuf;

	async fn loopback_socket(disable_gso: bool) -> (UdpGsoSocket, UdpSocket, SocketAddr) {
		let receiver = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
		let destination = receiver.local_addr().unwrap();
		let raw_socket = ReadableUdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
		let udp_state = UdpSocketState::new(UdpSockRef::from(raw_socket.as_std())).unwrap();
		(
			UdpGsoSocket {
				faults: SendFaults::default(),
				chunk_starts: Vec::new(),
				socket: raw_socket,
				connected: None,
				qos: false,
				udp_state,
				disable_gso,
				disable_txtime: false,
				txtime_enabled: false,
				#[cfg(target_os = "linux")]
				last_txtime_ns: None,
				direct_pacing: false,
				pacing_timer: None,
				pacing_timer_initialized: false,
			},
			receiver,
			destination,
		)
	}

	fn test_pacing(bitrate_bps: u64) -> FramePacing {
		FramePacing {
			bitrate_bps,
			frame_interval: Duration::from_secs(1) / 60,
			link_bps: 0,
			burst_bps: 0,
		}
	}

	fn test_batch(shards: usize, shard_size: usize, encoded_size: usize) -> ShardBatch {
		let mut batch = ShardBuf::new(shards, shard_size, 0).into_batch();
		batch.set_frame_metadata(1, encoded_size, shards, 0, 1);
		batch
	}

	#[cfg(target_os = "linux")]
	#[tokio::test]
	async fn video_socket_keeps_the_os_default_send_buffer() {
		// The default varies by host (`net.core.wmem_default`), so a fresh UDP
		// socket bound the same way is the expected value.
		let video = UdpGsoSocket::new("127.0.0.1", 0).await.unwrap();
		let fresh = std::net::UdpSocket::bind(("127.0.0.1", 0)).unwrap();
		let video_sndbuf = socket2::SockRef::from(video.socket.as_std())
			.send_buffer_size()
			.unwrap();
		let fresh_sndbuf = socket2::SockRef::from(&fresh).send_buffer_size().unwrap();
		assert_eq!(video_sndbuf, fresh_sndbuf);
	}

	#[test]
	fn chunk_overruns_and_readiness_waits_rebase_without_catch_up() {
		let origin = Instant::now();
		let duration = Duration::from_millis(30);
		for waited in [false, true] {
			for stall in [100, 500] {
				let completed = origin + Duration::from_millis(stall);
				let rebased = rebase_after_chunk(origin, duration, 100, 100, 300, completed, waited).unwrap();
				let next = rebased + scaled_duration(duration, 200, 300);
				assert_eq!(next.duration_since(completed), Duration::from_millis(10));
			}
		}
		assert!(
			rebase_after_chunk(
				origin,
				duration,
				100,
				100,
				300,
				origin + Duration::from_millis(11),
				false
			)
			.is_none()
		);
	}

	#[tokio::test]
	async fn partial_and_permanent_failures_count_only_kernel_submissions() {
		for after in [0, 3] {
			let (mut socket, _receiver, destination) = loopback_socket(true).await;
			socket.faults.fail_after = Some(after);
			let mut batch = test_batch(7, 64, 448);
			let stats = socket.send_batch(&mut batch, destination, None).await;
			assert_eq!(stats.outcome.attempted_datagrams, 7);
			assert_eq!(stats.outcome.attempted_payload_bytes, 448);
			assert_eq!(stats.outcome.submitted_datagrams, after);
			assert_eq!(stats.outcome.submitted_payload_bytes, after * 64);
			assert_eq!(stats.outcome.failed_datagrams, 7 - after);
			assert_eq!(stats.wire_bytes, (after * (64 + 28)) as u64);
			let (tx, rx) = std::sync::mpsc::sync_channel(1);
			batch.set_send_completion(tx);
			batch.notify_sent();
			assert_eq!(
				rx.try_recv().unwrap().disposition,
				super::super::shard_batch::CompletionDisposition::Failed
			);
		}
	}

	#[tokio::test]
	async fn actual_fallback_submits_each_datagram_once() {
		let (mut socket, receiver, destination) = loopback_socket(false).await;
		if socket.udp_state.max_gso_segments() <= 1 {
			return;
		}
		socket.faults.reject_gso = true;
		let mut batch = test_batch(47, 1408, 47 * 1376);
		let stats = socket.send_batch(&mut batch, destination, None).await;
		assert_eq!(stats.fallback_chunks, 1);
		assert_eq!(stats.outcome.attempted_datagrams, 47);
		assert_eq!(stats.outcome.submitted_datagrams, 47);
		assert_eq!(stats.outcome.failed_datagrams, 0);
		for _ in 0..47 {
			assert_eq!(receiver.recv_from(&mut [0; 2048]).await.unwrap().0, 1408);
		}
	}

	/// Link pacing finishes a frame in its burst time when that is shorter
	/// than its bitrate window, and never takes longer than the bitrate window.
	#[tokio::test]
	async fn link_pacing_shortens_the_window_but_never_slows_a_frame() {
		// 100 datagrams of 1408 bytes carry 137,600 encoded bytes: 11 ms at
		// 100 Mb/s. At an 800 Mb/s burst they take 100 * (1408 + 28 + 38) * 8
		// bits, about 1.47 ms.
		let send = |burst_bps| async move {
			let (mut socket, _receiver, destination) = loopback_socket(true).await;
			let mut batch = test_batch(100, 1408, 100 * 1376);
			let pacing = FramePacing {
				burst_bps,
				frame_interval: Duration::ZERO,
				..test_pacing(100_000_000)
			};
			socket.send_batch(&mut batch, destination, Some(pacing)).await
		};
		let bitrate = send(0).await;
		assert_eq!(bitrate.pacing_duration, Duration::from_micros(11_008));
		let burst = send(800_000_000).await;
		assert_eq!(burst.pacing_duration, Duration::from_micros(1_474));
		assert_eq!(burst.outcome.submitted_datagrams, 100);
		assert!(
			burst.elapsed < bitrate.elapsed,
			"{:?} vs {:?}",
			burst.elapsed,
			bitrate.elapsed
		);
		// A burst slower than the bitrate leaves the bitrate window in charge.
		let slow = send(10_000_000).await;
		assert_eq!(slow.pacing_duration, Duration::from_micros(11_008));
	}

	#[tokio::test]
	async fn fallback_and_no_gso_rebase_after_100_and_500_ms_stalls() {
		for fallback in [false, true] {
			for stall in [100, 500] {
				let (mut socket, _receiver, destination) = loopback_socket(!fallback).await;
				socket.faults.reject_gso = fallback;
				socket.faults.stall_after = Some(10);
				socket.faults.stall_duration = Some(Duration::from_millis(stall));
				let mut batch = test_batch(100, 1408, 100 * 1376);
				let stats = socket
					.send_batch(&mut batch, destination, Some(test_pacing(100_000_000)))
					.await;
				let segments = socket.segments_per_send(1408);
				assert_eq!(stats.outcome.submitted_datagrams, 100);
				assert!(stats.backpressure_rebases >= 1);
				assert_eq!(socket.chunk_starts.len(), 100usize.div_ceil(segments));
				// An overdue third chunk cannot follow the second immediately:
				// it keeps (most of) its 1x share of the frame's pacing window.
				let share = stats.pacing_duration.mul_f64(segments as f64 / 100.0);
				assert!(socket.chunk_starts[2].duration_since(socket.chunk_starts[1]) >= share.mul_f64(0.75));
			}
		}
	}

	#[tokio::test]
	async fn raw_would_block_clears_stale_readiness_and_waits_until_success() {
		use std::cell::Cell;
		use std::future::Future;
		use std::os::fd::OwnedFd;
		use std::os::unix::net::UnixDatagram;
		use std::task::{Context, Poll, Waker};

		// UDP loopback normally drops packets instead of filling the send queue.
		// A Unix datagram pair supplies deterministic kernel backpressure; Tokio's
		// fd readiness tracking is the same. Use only raw I/O on this test fd.
		let (sender, receiver) = UnixDatagram::pair().unwrap();
		sender.set_nonblocking(true).unwrap();
		receiver.set_nonblocking(true).unwrap();
		let socket = ReadableUdpSocket::from_tokio(
			UdpSocket::from_std(std::net::UdpSocket::from(OwnedFd::from(sender.try_clone().unwrap()))).unwrap(),
		)
		.unwrap();
		let watcher =
			tokio::io::unix::AsyncFd::with_interest(sender.try_clone().unwrap(), tokio::io::Interest::WRITABLE)
				.unwrap();
		let fill = || loop {
			match sender.send(&[0; 1024]) {
				Ok(_) => {},
				Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
				Err(e) => panic!("filling datagram queue: {e}"),
			}
		};
		let drain = || loop {
			match receiver.recv(&mut [0; 1024]) {
				Ok(_) => {},
				Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
				Err(e) => panic!("draining datagram queue: {e}"),
			}
		};
		fill();
		let attempts = Cell::new(0);
		let mut would_block = 0;
		let mut waited = Duration::default();
		let mut never_stop = || false;
		let mut send = Box::pin(send_with_readiness(
			&socket,
			false,
			&mut never_stop,
			&mut would_block,
			&mut waited,
			|| {
				attempts.set(attempts.get() + 1);
				// Fail promptly if a regression starts spinning inside a single poll.
				assert!(attempts.get() <= 16, "raw send spun on stale readiness");
				sender.send(&[1]).map(|_| ())
			},
		));
		let mut cx = Context::from_waker(Waker::noop());
		for expected_attempts in 1..=3 {
			assert!(send.as_mut().poll(&mut cx).is_pending());
			assert_eq!(attempts.get(), expected_attempts);
			for _ in 0..1000 {
				assert!(send.as_mut().poll(&mut cx).is_pending());
			}
			assert_eq!(
				attempts.get(),
				expected_attempts,
				"retry must await a new readiness event"
			);
			drain();
			// Let the reactor process the kernel writable event on our dup fd.
			let mut guard = watcher.writable().await.unwrap();
			guard.clear_ready();
			tokio::task::yield_now().await;
			if expected_attempts < 3 {
				fill();
			}
		}
		assert!(matches!(send.as_mut().poll(&mut cx), Poll::Ready(Some(Ok(())))));
		drop(send);
		assert_eq!(attempts.get(), 4);
		assert_eq!(would_block, 3);
	}

	#[tokio::test]
	async fn cancelling_a_blocked_raw_send_leaves_the_socket_usable() {
		use std::future::Future;
		use std::task::{Context, Waker};

		let (mut socket, receiver, destination) = loopback_socket(false).await;
		let mut would_block = 0;
		let mut waited = Duration::default();
		let mut never_stop = || false;
		let mut send = Box::pin(send_with_readiness(
			&socket.socket,
			false,
			&mut never_stop,
			&mut would_block,
			&mut waited,
			|| {
				// Inject a false-positive writable event without depending on UDP
				// buffer sizes. The kernel-backpressure test above covers real I/O.
				Err(std::io::ErrorKind::WouldBlock.into())
			},
		));
		assert!(send.as_mut().poll(&mut Context::from_waker(Waker::noop())).is_pending());
		drop(send);
		assert_eq!(would_block, 1);
		let stats = socket.send_batch(&mut test_batch(1, 64, 64), destination, None).await;
		assert_eq!(stats.gso_sends + stats.per_shard_sends, 1);
		let mut buf = [1; 64];
		receiver.recv_from(&mut buf).await.unwrap();
		assert_eq!(buf, [0; 64]);
	}

	#[tokio::test]
	async fn direct_would_block_wait_respects_should_stop() {
		let (socket, _, _) = loopback_socket(false).await;
		let mut would_block = 0;
		let mut waited = Duration::default();
		let mut checks = 0usize;
		let mut stop_on_second_check = || {
			checks += 1;
			checks >= 2
		};
		let result = send_with_readiness(
			&socket.socket,
			true,
			&mut stop_on_second_check,
			&mut would_block,
			&mut waited,
			|| Err(std::io::ErrorKind::WouldBlock.into()),
		)
		.await;
		assert!(
			result.is_none(),
			"direct WouldBlock wait must stop when should_stop fires"
		);
		assert_eq!(would_block, 1);
	}

	#[tokio::test]
	async fn raw_send_fast_path_and_errors_do_not_wait_for_readiness() {
		let (socket, _, _) = loopback_socket(false).await;
		let mut would_block = 0;
		let mut never_stop = || false;
		send_with_readiness(
			&socket.socket,
			false,
			&mut never_stop,
			&mut would_block,
			&mut Duration::default(),
			|| Ok(()),
		)
		.await
		.unwrap()
		.unwrap();
		let error = send_with_readiness(
			&socket.socket,
			false,
			&mut never_stop,
			&mut would_block,
			&mut Duration::default(),
			|| Err(std::io::ErrorKind::InvalidInput.into()),
		)
		.await
		.unwrap()
		.unwrap_err();
		assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
		assert_eq!(would_block, 0);
	}

	#[test]
	fn gso_send_group_stays_within_one_drop_of_fec() {
		// One qdisc drop removes a whole GSO send. At the 25% FEC maximum, a
		// 190-shard PyroWave block has 47 parity shards: two dropped groups
		// must still be repairable.
		let shard_size = 1392;
		let segments = gso_segments_per_send(64.min(MAX_GSO_SEGMENTS_PER_SEND), shard_size);
		assert_eq!(segments, MAX_GSO_SEGMENTS_PER_SEND);
		assert!(2 * segments <= 190 / 4);
	}

	#[test]
	fn gso_segment_count_cap_binds() {
		assert_eq!(gso_segments_per_send(8, 100), 8);
	}

	#[test]
	fn gso_payload_cap_binds_at_real_moonlight_size() {
		let shard_size = 1408;
		let segments = gso_segments_per_send(64, shard_size);
		assert_eq!(segments, 46);
		assert_eq!(segments * shard_size, 64768);
		assert!((segments + 1) * shard_size > MAX_UDP_PAYLOAD);
	}

	#[test]
	fn gso_boundary_shard_sizes() {
		assert_eq!(gso_segments_per_send(64, MAX_UDP_PAYLOAD), 1);
		assert_eq!(gso_segments_per_send(64, MAX_UDP_PAYLOAD - 1), 1);
		assert_eq!(gso_segments_per_send(64, MAX_UDP_PAYLOAD + 1), 1);
		assert_eq!(gso_segments_per_send(64, 0), 1);
	}

	#[test]
	fn gso_frame_boundaries_cover_six_through_eight_chunks() {
		let segments = gso_segments_per_send(64, 1408);
		for (shards, chunks, final_segments) in [
			(segments * 6, 6, segments),
			(segments * 7, 7, segments),
			(segments * 7 + 1, 8, 1),
			(segments * 8, 8, segments),
			(segments * 8 - 7, 8, segments - 7),
		] {
			let bytes = vec![0u8; shards * 1408];
			let actual: Vec<_> = bytes.chunks(segments * 1408).map(|c| c.len() / 1408).collect();
			assert_eq!(actual.len(), chunks);
			assert_eq!(*actual.last().unwrap(), final_segments);
			assert!(actual.iter().all(|&count| count <= segments));
		}
	}

	#[test]
	fn packet_sizes_always_respect_udp_payload_cap() {
		for shard_size in [528usize, 1040, 1200, 1408, 1440, 2000] {
			let segments = gso_segments_per_send(64, shard_size);
			assert!(segments * shard_size <= MAX_UDP_PAYLOAD || segments == 1);
		}
	}

	#[test]
	fn pacing_scales_with_fps_without_a_chunk_discontinuity() {
		for fps in [60u64, 90, 120, 144] {
			for bitrate in [
				400_000_000u64,
				424_000_000,
				425_000_000,
				426_000_000,
				500_000_000,
				750_000_000,
				1_000_000_000,
				2_000_000_000,
			] {
				let bytes = (bitrate / fps / 8) as usize;
				let duration = frame_pacing_duration(bytes, bitrate);
				let frame_interval = Duration::from_nanos(1_000_000_000 / fps);
				assert!(duration <= frame_interval);
				assert!(frame_interval - duration < Duration::from_micros(1));
			}
		}
	}

	#[test]
	fn configured_bitrate_crosses_the_same_shard_boundary_at_each_fps() {
		const SHARD_PAYLOAD: u64 = 1376;
		const FRAME_HEADER: u64 = 8;
		const SEVEN_GSO_CHUNKS: u64 = 7 * 46;
		let max_encoded_for_seven = SEVEN_GSO_CHUNKS * SHARD_PAYLOAD - FRAME_HEADER;
		for fps in [60u64, 90, 120, 144] {
			let divisor = fps * 8;
			let last_seven_chunk_bitrate = max_encoded_for_seven * divisor;
			let first_eight_chunk_bitrate = (max_encoded_for_seven + 1) * divisor;
			let shards_below = (last_seven_chunk_bitrate / divisor + FRAME_HEADER).div_ceil(SHARD_PAYLOAD);
			let shards_above = (first_eight_chunk_bitrate / divisor + FRAME_HEADER).div_ceil(SHARD_PAYLOAD);
			assert_eq!(shards_below, 322);
			assert_eq!(shards_above, 323);
		}

		let shards_at_425 = (425_000_000 / (120 * 8) + FRAME_HEADER).div_ceil(SHARD_PAYLOAD);
		let shards_at_426 = (426_000_000 / (120 * 8) + FRAME_HEADER).div_ceil(SHARD_PAYLOAD);
		assert_eq!(shards_at_425, 322);
		assert_eq!(shards_at_426, 323);
	}

	#[test]
	fn pacing_arithmetic_saturates_extreme_inputs() {
		let duration = frame_pacing_duration(usize::MAX, 1);
		assert_eq!(duration, Duration::from_nanos(u64::MAX));
		assert_eq!(frame_pacing_duration(1, 0), Duration::ZERO);
		assert_eq!(scaled_duration(duration, u64::MAX, 1), duration);
	}

	#[test]
	fn encoding_lateness_is_spread_without_an_unbounded_catch_up() {
		let window = Duration::from_millis(10);
		let slot = Duration::from_millis(20);
		let started = Instant::now();

		// Encoding used part of the window: the remainder carries every chunk.
		let requested = started - Duration::from_millis(5);
		let (origin, duration, rebased, lateness) = pacing_schedule(requested, window, slot, Duration::ZERO, started);
		assert_eq!(origin, started);
		assert_eq!(duration, Duration::from_millis(5));
		assert!(!rebased);
		assert_eq!(lateness, Duration::from_millis(5));

		// Little of the window remains (the frame waited behind the previous
		// send): the remainder is stretched to the bounded catch-up rate.
		let requested = started - Duration::from_micros(9_500);
		let (origin, duration, rebased, _) = pacing_schedule(requested, window, slot, Duration::ZERO, started);
		assert_eq!(origin, started);
		assert_eq!(duration, window / LATE_FRAME_MAX_SPEEDUP);
		assert!(!rebased);

		// The window elapsed, the next capture slot (at 18 ms of 20) has not: the
		// frame finishes before it instead of adding a full window to its encode.
		let requested = started - Duration::from_millis(12);
		let (origin, duration, rebased, lateness) = pacing_schedule(requested, window, slot, Duration::ZERO, started);
		assert_eq!(origin, started);
		assert_eq!(duration, Duration::from_millis(6));
		assert!(rebased);
		assert_eq!(lateness, Duration::from_millis(12));

		// Ample slot time left: never slower than the bitrate window.
		let (_, duration, _, _) = pacing_schedule(
			started - Duration::from_millis(11),
			window,
			Duration::from_millis(100),
			Duration::ZERO,
			started,
		);
		assert_eq!(duration, window);

		// The slot is (nearly) gone: the catch-up rate stays bounded.
		for late in [17, 25, 1000] {
			let (origin, duration, rebased, _) = pacing_schedule(
				started - Duration::from_millis(late),
				window,
				slot,
				Duration::ZERO,
				started,
			);
			assert_eq!(origin, started);
			assert_eq!(duration, window / LATE_FRAME_MAX_SPEEDUP);
			assert!(rebased);
		}
		// Unknown slot length behaves like a slot that has passed.
		let (_, duration, _, _) = pacing_schedule(
			started - Duration::from_millis(12),
			window,
			Duration::ZERO,
			Duration::ZERO,
			started,
		);
		assert_eq!(duration, window / LATE_FRAME_MAX_SPEEDUP);
	}

	/// 2026-11-30: late 4K PyroWave frames caught up at four times a
	/// 1.5 Gb/s bitrate on a 2.5 GbE host, the excess queued in front of the
	/// NIC, and `fq_codel` dropped whole GSO super-packets. No schedule may be
	/// shorter than the link needs for the frame.
	#[test]
	fn no_schedule_outruns_the_link() {
		let window = Duration::from_millis(8);
		let slot = Duration::from_millis(8);
		let link_floor = Duration::from_millis(5);
		let started = Instant::now();
		for late in [0, 4, 7, 12, 1000] {
			let (_, duration, _, _) =
				pacing_schedule(started - Duration::from_millis(late), window, slot, link_floor, started);
			assert!(duration >= link_floor, "{late} ms late: {duration:?}");
		}
		// A frame the link cannot carry within its slot takes the link's time,
		// not the slot's.
		let (_, duration, _, _) = pacing_schedule(started, window, slot, Duration::from_millis(11), started);
		assert_eq!(duration, Duration::from_millis(11));
		// Without pacing there is nothing to bound.
		let (_, duration, _, _) = pacing_schedule(started, Duration::ZERO, slot, link_floor, started);
		assert!(duration.is_zero());

		// A slipped wakeup re-plans the remainder, still no faster than its
		// share of the link: 200 of 300 bytes left need 2/3 of the 6 ms floor.
		let origin = Instant::now();
		let mut pacer = ChunkPacer::new(
			origin,
			Duration::from_millis(6),
			Duration::from_millis(6),
			Duration::from_millis(6),
			300,
		);
		assert!(!pacer.on_chunk_sent(0, 100, origin + Duration::from_millis(5), false));
		let remainder = pacer
			.deadline_for(300)
			.saturating_duration_since(origin + Duration::from_millis(5));
		assert!(remainder >= Duration::from_millis(4), "{remainder:?}");
	}

	#[tokio::test]
	async fn gso_bypass_sends_every_shard_individually() {
		let (mut socket, receiver, destination) = loopback_socket(true).await;
		let mut batch = test_batch(47, 1408, 47 * 1376 - 8);
		let stats = socket.send_batch(&mut batch, destination, None).await;
		assert_eq!(stats.gso_sends, 0);
		assert_eq!(stats.per_shard_sends, 47);
		assert_eq!(stats.gso_segments_per_send, 0);

		let mut received = 0;
		let mut buffer = [0u8; 2048];
		while received < 47 {
			tokio::time::timeout(Duration::from_secs(1), receiver.recv_from(&mut buffer))
				.await
				.unwrap()
				.unwrap();
			received += 1;
		}
	}

	#[tokio::test]
	async fn available_gso_segments_a_real_loopback_batch() {
		let (mut socket, receiver, destination) = loopback_socket(false).await;
		let gso_available = socket.udp_state.max_gso_segments() > 1;
		let mut batch = test_batch(47, 1408, 47 * 1376 - 8);
		let stats = socket.send_batch(&mut batch, destination, None).await;
		if gso_available {
			assert_eq!(
				stats.gso_sends + stats.fallback_chunks,
				47usize.div_ceil(MAX_GSO_SEGMENTS_PER_SEND) as u32
			);
		} else {
			assert_eq!(stats.per_shard_sends, 47);
		}

		let mut buffer = [0u8; 2048];
		for _ in 0..47 {
			tokio::time::timeout(Duration::from_secs(1), receiver.recv_from(&mut buffer))
				.await
				.unwrap()
				.unwrap();
		}
	}

	#[tokio::test]
	async fn repeated_frame_sends_preserve_every_shard() {
		let (mut socket, receiver, destination) = loopback_socket(false).await;
		let mut batch = test_batch(47, 1408, 47 * 1376 - 8);
		let mut buffer = [0u8; 2048];
		// Drain each frame so UDP receive-buffer overflow cannot make the test
		// depend on scheduling speed. Exercise repeated use of one GSO socket.
		for _ in 0..1024 {
			let stats = socket.send_batch(&mut batch, destination, None).await;
			assert!(stats.gso_sends > 0 || stats.per_shard_sends > 0);
			for _ in 0..47 {
				let (size, _) = tokio::time::timeout(Duration::from_secs(1), receiver.recv_from(&mut buffer))
					.await
					.unwrap()
					.unwrap();
				assert_eq!(size, 1408);
			}
		}
	}

	#[tokio::test]
	async fn runtime_gso_rejection_enters_fallback_path() {
		let (mut socket, _receiver, destination) = loopback_socket(false).await;
		if socket.udp_state.max_gso_segments() <= 1 {
			return;
		}
		// One byte beyond the maximum UDP payload deterministically produces
		// EMSGSIZE. The fallback also fails visibly, but the important invariant
		// here is that rejection enters the per-shard fallback path once.
		let mut batch = test_batch(1, MAX_UDP_PAYLOAD + 1, 1024);
		let stats = socket.send_batch(&mut batch, destination, None).await;
		assert_eq!(stats.gso_sends, 0);
		assert_eq!(stats.fallback_chunks, 1);
	}

	#[tokio::test]
	async fn paced_send_is_cancellation_safe() {
		let (mut socket, _receiver, destination) = loopback_socket(true).await;
		let mut batch = test_batch(47, 1408, 125_000_000);
		batch.set_pacing_origin(Instant::now());
		let result = tokio::time::timeout(
			Duration::from_millis(10),
			socket.send_batch(&mut batch, destination, Some(test_pacing(1_000_000_000))),
		)
		.await;
		assert!(result.is_err(), "the send should be cancelled between pacing quanta");
		// Dropping the paced future leaves the socket usable for shutdown or a
		// subsequent frame; no lock or partially-owned buffer survives it.
		socket.socket.send_to(&[1], destination).await.unwrap();
	}

	#[test]
	fn chunk_pacer_absorbs_within_window_jitter_without_stretching_deadline() {
		let origin = Instant::now();
		let duration = Duration::from_millis(30);
		let mut pacer = ChunkPacer::new(origin, duration, duration, Duration::ZERO, 300);

		// Chunk 0 (100/300) slips slightly past its 10 ms slot to 12 ms with no
		// kernel backpressure: absorb the 2 ms overrun across the remaining
		// 200 bytes rather than pushing the frame deadline to 32 ms.
		assert!(!pacer.on_chunk_sent(0, 100, origin + Duration::from_millis(12), false));
		assert_eq!(pacer.deadline_for(100), origin + Duration::from_millis(12));
		assert_eq!(pacer.deadline_for(200), origin + Duration::from_millis(21));
		assert_eq!(pacer.frame_deadline, origin + duration);

		// A full overrun past frame_deadline + base_duration or a readiness wait rebases at 1x.
		let mut stalled = ChunkPacer::new(origin, duration, duration, Duration::ZERO, 300);
		let stall_at = origin + Duration::from_millis(100);
		assert!(stalled.on_chunk_sent(100, 100, stall_at, false));
		assert_eq!(
			stalled.deadline_for(200).duration_since(stall_at),
			Duration::from_millis(10)
		);

		// Final chunk finishing past frame_deadline has no remaining chunks to rebase.
		let mut final_chunk = ChunkPacer::new(origin, duration, duration, Duration::ZERO, 300);
		assert!(!final_chunk.on_chunk_sent(200, 100, origin + Duration::from_millis(31), false));

		// A small overrun past frame_deadline without WouldBlock compresses remaining
		// chunks smoothly rather than counting as socket backpressure.
		let mut slight_overrun = ChunkPacer::new(origin, duration, duration, Duration::ZERO, 300);
		let overrun_at = origin + Duration::from_millis(31);
		assert!(!slight_overrun.on_chunk_sent(100, 100, overrun_at, false));
		assert_eq!(
			slight_overrun.frame_deadline.duration_since(overrun_at),
			Duration::from_millis(10) / LATE_FRAME_MAX_SPEEDUP
		);

		// Oversized pacing durations are bounded within the frame slot (up to 4x rate).
		let now = Instant::now();
		let (sched_origin, sched_duration, rebased, _) = pacing_schedule(
			now,
			Duration::from_millis(20),
			Duration::from_millis(10),
			Duration::ZERO,
			now,
		);
		assert_eq!(sched_origin, now);
		assert_eq!(sched_duration, Duration::from_millis(9));
		assert!(!rebased);
	}

	#[tokio::test]
	async fn direct_pacing_spreads_chunks_and_stops_on_interrupt() {
		let (mut sender, _receiver, destination) = loopback_socket(false).await;
		sender.set_direct_pacing(true);
		// Size the batch from the socket's actual chunk capacity so it always
		// spans multiple paced chunks even on hosts without UDP GSO.
		let chunk_shards = sender.segments_per_send(1200).max(1);
		let total_shards = chunk_shards * 3;
		let wire_bytes = total_shards * 1200;
		// Target ~15 ms pacing window regardless of chunk count.
		let bitrate_bps = ((wire_bytes as u64 * 8) * 1_000 / 15).max(1_000_000);
		let mut batch = test_batch(total_shards, 1200, wire_bytes);
		let pacing = test_pacing(bitrate_bps);
		let stats = sender
			.send_batch_interruptible(&mut batch, destination, Some(pacing), || false)
			.await
			.expect("uninterrupted direct-paced batch must complete");
		assert_eq!(stats.outcome.submitted_datagrams, total_shards);
		assert!(stats.elapsed >= Duration::from_millis(5), "elapsed={:?}", stats.elapsed);

		// Interrupting after the first chunk stops remaining chunks promptly.
		let interrupted_shards = chunk_shards * 4;
		let mut interrupted_batch = test_batch(interrupted_shards, 1200, interrupted_shards * 1200);
		let mut checks = 0usize;
		let result = sender
			.send_batch_interruptible(&mut interrupted_batch, destination, Some(pacing), || {
				checks += 1;
				checks > 2
			})
			.await;
		assert!(result.is_none(), "interrupt signal must stop direct-paced batch");
		assert!(interrupted_batch.transport_parts().1.submitted_datagrams < interrupted_shards);
	}

	#[test]
	fn conventional_burst_pacing_preserves_rate_on_oversized_idr_frames() {
		// Simulate a 4K60 112 Mb/s HEVC stream on a 2.5 GbE host with a 2,235-shard
		// (~3.14 MB) unprotected IDR frame: burst_bps = 447.6 Mb/s (~57 ms). With
		// frame_interval = Duration::ZERO, pacing_schedule must keep the full
		// burst window instead of compressing it to 0.9 * 16.67 ms (15 ms, ~1.7 Gb/s).
		let bitrate_bps = 111_904_000u64;
		let burst_bps = super::super::link_budget::conventional_burst_bps(bitrate_bps, 2_500);
		let link_bps = super::super::link_budget::usable_link_bps(2_500);
		let shards = 2_235u64;
		let encoded_bytes = 3_075_000usize;
		let wire = shards * (1408 + 28);
		let bitrate_dur = frame_pacing_duration(encoded_bytes, bitrate_bps);
		let burst_dur = super::super::link_budget::serialization_floor(burst_bps, wire, shards);
		let pacing_duration = bitrate_dur.min(burst_dur);
		let link_floor = super::super::link_budget::serialization_floor(link_bps, wire, shards);
		let now = Instant::now();
		let (origin, scheduled, rebased, lateness) =
			pacing_schedule(now, pacing_duration, Duration::ZERO, link_floor, now);
		assert_eq!(origin, now);
		assert_eq!(scheduled, burst_dur);
		assert!(scheduled >= Duration::from_millis(55), "scheduled={scheduled:?}");
		assert!(!rebased);
		assert_eq!(lateness, Duration::ZERO);
	}

	#[cfg(target_os = "linux")]
	#[tokio::test]
	async fn connected_video_gso_socket_delivers_and_keeps_listener_open() {
		let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
		let rebound = UdpSocket::bind("127.0.0.1:0").await.unwrap();
		let peer = client.local_addr().unwrap();
		let mut sender = UdpGsoSocket::new("127.0.0.1", 0).await.unwrap();
		let server_addr = sender.local_addr().unwrap();

		sender.sync_peer(Some(peer));
		assert!(sender.connected.is_some());

		let mut batch = test_batch(4, 1200, 4800);
		for (i, byte) in batch.as_bytes_mut().iter_mut().enumerate() {
			*byte = (i / 1200 + 1) as u8;
		}
		let stats = sender.send_batch(&mut batch, peer, None).await;
		assert_eq!(stats.outcome.submitted_datagrams, 4);
		assert_eq!(stats.outcome.failed_datagrams, 0);

		let mut buf = [0u8; 2048];
		for expected_tag in 1u8..=4 {
			let (len, from) = tokio::time::timeout(Duration::from_secs(1), client.recv_from(&mut buf))
				.await
				.unwrap()
				.unwrap();
			assert_eq!(len, 1200);
			assert_eq!(from, server_addr);
			assert!(buf[..len].iter().all(|&b| b == expected_tag));
		}

		// Rebound client port PING still reaches the unconnected listener.
		rebound.send_to(b"PING", server_addr).await.unwrap();
		let (len, from) = tokio::time::timeout(Duration::from_secs(1), sender.recv_from(&mut buf))
			.await
			.unwrap()
			.unwrap();
		assert_eq!(&buf[..len], b"PING");
		assert_eq!(from, rebound.local_addr().unwrap());

		// Also verify non-GSO fallback send() on the connected socket.
		sender.force_no_gso_for_test();
		let mut fallback_batch = test_batch(2, 1000, 2000);
		let fb_stats = sender.send_batch(&mut fallback_batch, peer, None).await;
		assert_eq!(fb_stats.per_shard_sends, 2);
		assert_eq!(fb_stats.outcome.failed_datagrams, 0);

		// Clearing peer drops the connected socket.
		sender.sync_peer(None);
		assert!(sender.connected.is_none());
	}

	#[cfg(target_os = "linux")]
	#[tokio::test]
	async fn txtime_sendmmsg_delivers_multi_chunk_gso_and_tail_shard() {
		let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
		let peer = client.local_addr().unwrap();
		let mut sender = UdpGsoSocket::new("127.0.0.1", 0).await.unwrap();
		sender.set_direct_pacing(true);
		sender.sync_peer(Some(peer));
		// Loopback uses `noqueue`, so auto-detection keeps txtime off there;
		// explicitly enable SO_TXTIME on the connected socket to exercise the
		// `sendmmsg` + `UDP_SEGMENT` + `SCM_TXTIME` path end-to-end.
		let conn = &sender.connected.as_ref().unwrap().1;
		enable_socket_txtime(conn.as_std()).unwrap();
		sender.txtime_enabled = true;

		// 17 shards at 1200 B = one 16-segment GSO chunk + one 1-segment tail chunk.
		let mut batch = test_batch(17, 1200, 17 * 1200);
		for (i, byte) in batch.as_bytes_mut().iter_mut().enumerate() {
			*byte = ((i / 1200) + 1) as u8;
		}
		let pacing = test_pacing(100_000_000);
		let stats = sender.send_batch(&mut batch, peer, Some(pacing)).await;
		assert_eq!(stats.gso_sends, 2);
		assert_eq!(stats.outcome.submitted_datagrams, 17);
		assert_eq!(stats.outcome.failed_datagrams, 0);
		assert!(sender.last_txtime_ns.is_some());

		let mut buf = [0u8; 2048];
		for expected_tag in 1u8..=17 {
			let (len, _) = tokio::time::timeout(Duration::from_secs(1), client.recv_from(&mut buf))
				.await
				.unwrap()
				.unwrap();
			assert_eq!(len, 1200);
			assert!(buf[..len].iter().all(|&b| b == expected_tag));
		}
	}
}
