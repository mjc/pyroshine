//! Per-process GPU time from DRM fdinfo (`/proc/<pid>/fdinfo/<fd>`).
//!
//! Every open DRM file reports its client ID, PCI device and cumulative
//! engine time (`drm-engine-<engine>: <ns> ns`, or `drm-cycles-<engine>`
//! against `drm-total-cycles-<engine>` on xe) together with resident memory;
//! see the kernel's `Documentation/gpu/drm-usage-stats.rst`. Duplicated or
//! inherited descriptors share a client ID and are counted once.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::io::Read as _;
use std::mem::MaybeUninit;
use std::path::Path;
use std::time::Duration;

use moonshine_management::dto::GpuProcessStats;
use rustix::fs::{RawDir, readlinkat_raw};

use super::{ProcessGroup, intern_engine, process_stats};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Counter {
	Nanos(u64),
	Cycles { cycles: u64, total: u64 },
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Client {
	counters: Vec<(Cow<'static, str>, Counter)>,
	capacity: Vec<(Cow<'static, str>, u64)>,
	vram_bytes: Option<u64>,
}

impl Client {
	fn clear(&mut self) {
		self.counters.clear();
		self.capacity.clear();
		self.vram_bytes = None;
	}

	fn set_counter(&mut self, engine: Cow<'static, str>, counter: Counter) {
		if let Some((_, existing)) = self.counters.iter_mut().find(|(name, _)| *name == engine) {
			*existing = counter;
		} else {
			self.counters.push((engine, counter));
		}
	}

	fn counter(&self, engine: &str) -> Option<Counter> {
		self.counters
			.iter()
			.find_map(|(name, value)| (name.as_ref() == engine).then_some(*value))
	}

	fn set_capacity(&mut self, engine: Cow<'static, str>, cap: u64) {
		if let Some((_, existing)) = self.capacity.iter_mut().find(|(name, _)| *name == engine) {
			*existing = cap;
		} else {
			self.capacity.push((engine, cap));
		}
	}

	fn capacity(&self, engine: &str) -> u64 {
		self.capacity
			.iter()
			.find_map(|(name, cap)| (name.as_ref() == engine).then_some(*cap))
			.unwrap_or(1)
	}
}

/// One parsed fdinfo file of a DRM client.
#[derive(Debug, PartialEq, Eq)]
struct Entry {
	client_id: u64,
	client: Client,
}

enum ParseOutcome {
	Matched(u64),
	OtherDevice,
	Invalid,
}

fn parse_into(
	text: &str,
	target_pdev: Option<&str>,
	client: &mut Client,
	cycles_buf: &mut Vec<(Cow<'static, str>, u64)>,
	totals_buf: &mut Vec<(Cow<'static, str>, u64)>,
) -> ParseOutcome {
	client.clear();
	cycles_buf.clear();
	totals_buf.clear();
	let mut client_id = None;
	let mut pdev_matched = target_pdev.is_none();
	let mut pdev_seen = false;
	for line in text.lines() {
		let Some((key, value)) = line.split_once(':') else {
			continue;
		};
		let value = value.trim();
		let number = || value.split_whitespace().next()?.parse::<u64>().ok();
		if key == "drm-client-id" {
			client_id = number();
		} else if key == "drm-pdev" {
			pdev_seen = true;
			if let Some(target) = target_pdev {
				if value != target {
					return ParseOutcome::OtherDevice;
				}
				pdev_matched = true;
			}
		} else if let Some(engine) = key.strip_prefix("drm-engine-capacity-") {
			if let Some(capacity) = number() {
				client.set_capacity(intern_engine(engine), capacity.max(1));
			}
		} else if let Some(engine) = key.strip_prefix("drm-engine-") {
			if let Some(nanos) = number().filter(|_| value.ends_with("ns")) {
				client.set_counter(intern_engine(engine), Counter::Nanos(nanos));
			}
		} else if let Some(engine) = key.strip_prefix("drm-total-cycles-") {
			if let Some(total) = number() {
				totals_buf.push((intern_engine(engine), total));
			}
		} else if let Some(engine) = key.strip_prefix("drm-cycles-") {
			if let Some(count) = number() {
				cycles_buf.push((intern_engine(engine), count));
			}
		} else if key.starts_with("drm-resident-vram")
			&& let Some(bytes) = memory(value)
		{
			client.vram_bytes = Some(client.vram_bytes.unwrap_or(0) + bytes);
		}
	}
	if target_pdev.is_some() && pdev_seen && !pdev_matched {
		return ParseOutcome::OtherDevice;
	}
	for (engine, count) in cycles_buf.drain(..) {
		if let Some((_, total)) = totals_buf.iter().find(|(name, _)| *name == engine) {
			client.set_counter(
				engine,
				Counter::Cycles {
					cycles: count,
					total: *total,
				},
			);
		}
	}
	match client_id {
		Some(id) => ParseOutcome::Matched(id),
		None => ParseOutcome::Invalid,
	}
}

#[cfg(test)]
fn parse(text: &str) -> Option<(u64, Option<String>, Client)> {
	let pdev = text.lines().find_map(|line| {
		let (key, value) = line.split_once(':')?;
		(key == "drm-pdev").then(|| value.trim().to_string())
	});
	let mut client = Client::default();
	let mut cycles = Vec::new();
	let mut totals = Vec::new();
	match parse_into(text, None, &mut client, &mut cycles, &mut totals) {
		ParseOutcome::Matched(client_id) => Some((client_id, pdev, client)),
		ParseOutcome::OtherDevice | ParseOutcome::Invalid => None,
	}
}

/// `<n>`, `<n> KiB`, `<n> MiB` or `<n> GiB`.
fn memory(value: &str) -> Option<u64> {
	let mut parts = value.split_whitespace();
	let amount: u64 = parts.next()?.parse().ok()?;
	let unit = match parts.next() {
		None => 1,
		Some("KiB") => 1 << 10,
		Some("MiB") => 1 << 20,
		Some("GiB") => 1 << 30,
		Some(_) => return None,
	};
	Some(amount.saturating_mul(unit))
}

/// Full `/proc/<pid>/fd` scans run on first sight of a PID, whenever a cached
/// descriptor disappears or stops reporting DRM fdinfo, and every
/// `FD_RESCAN_INTERVAL` samples so a long-lived process opening a new DRM
/// device later is still discovered without scanning thousands of non-DRM FDs
/// on every sample.
const FD_RESCAN_INTERVAL: u8 = 10;

struct CachedPid {
	fds: Vec<u32>,
	age: u8,
}

/// Remembers each client's counters, known DRM descriptors, and reusable
/// scratch buffers between samples so steady-state polling does not reallocate.
pub(super) struct Tracker {
	pci_address: Option<String>,
	previous: HashMap<(&'static str, u64), Client>,
	current: HashMap<(&'static str, u64), Client>,
	seen: HashMap<u64, &'static str>,
	active_pids: HashSet<u32>,
	client_pool: Vec<Client>,
	pid_fds: HashMap<u32, CachedPid>,
	entries_buf: Vec<Entry>,
	cycles_buf: Vec<(Cow<'static, str>, u64)>,
	totals_buf: Vec<(Cow<'static, str>, u64)>,
	busy_buf: Vec<(Cow<'static, str>, f64)>,
	info_path: String,
	path_buf: String,
	text_buf: String,
}

impl Tracker {
	pub(super) fn new(pci_address: Option<String>) -> Self {
		Self {
			pci_address,
			previous: HashMap::new(),
			current: HashMap::new(),
			seen: HashMap::new(),
			active_pids: HashSet::new(),
			client_pool: Vec::new(),
			pid_fds: HashMap::new(),
			entries_buf: Vec::new(),
			cycles_buf: Vec::new(),
			totals_buf: Vec::new(),
			busy_buf: Vec::new(),
			info_path: String::with_capacity(64),
			path_buf: String::with_capacity(64),
			text_buf: String::with_capacity(1024),
		}
	}

	/// GPU use of each group with a DRM client on this device. Engine shares
	/// need a previous sample `elapsed` ago and are empty on the first.
	pub(super) fn sample(&mut self, groups: &[ProcessGroup], elapsed: Option<Duration>) -> Vec<GpuProcessStats> {
		self.sample_from(Path::new("/proc"), groups, elapsed)
	}

	fn sample_from(
		&mut self,
		proc_root: &Path,
		groups: &[ProcessGroup],
		elapsed: Option<Duration>,
	) -> Vec<GpuProcessStats> {
		self.seen.clear();
		for (_, client) in self.current.drain() {
			self.client_pool.push(client);
		}
		self.active_pids.clear();
		let proc_root_str = proc_root.to_string_lossy();
		for group in groups {
			for &pid in &group.pids {
				self.active_pids.insert(pid);
				self.read_pid_entries(&proc_root_str, pid);
				for entry in self.entries_buf.drain(..) {
					// A client shared between groups is attributed to the first.
					if *self.seen.entry(entry.client_id).or_insert(group.role) == group.role {
						if let Some(old) = self.current.insert((group.role, entry.client_id), entry.client) {
							self.client_pool.push(old);
						}
					} else {
						self.client_pool.push(entry.client);
					}
				}
			}
		}
		let active_pids = &self.active_pids;
		self.pid_fds.retain(|pid, _| active_pids.contains(pid));
		let stats = shares(groups, &self.previous, &self.current, elapsed, &mut self.busy_buf);
		std::mem::swap(&mut self.previous, &mut self.current);
		stats
	}

	fn read_pid_entries(&mut self, proc_root: &str, pid: u32) {
		self.entries_buf.clear();
		let target_pdev = self.pci_address.as_deref();
		if let Some(cached) = self.pid_fds.get_mut(&pid)
			&& cached.age < FD_RESCAN_INTERVAL
		{
			cached.age = cached.age.saturating_add(1);
			if cached.fds.is_empty() {
				return;
			}
			let mut valid = true;
			for &fd in &cached.fds {
				self.path_buf.clear();
				let _ = write!(&mut self.path_buf, "{proc_root}/{pid}/fdinfo/{fd}");
				let mut client = self.client_pool.pop().unwrap_or_default();
				match read_fdinfo_entry(
					&self.path_buf,
					target_pdev,
					&mut self.text_buf,
					&mut client,
					&mut self.cycles_buf,
					&mut self.totals_buf,
				) {
					ParseOutcome::Matched(client_id) => {
						self.entries_buf.push(Entry { client_id, client });
					},
					ParseOutcome::OtherDevice => {
						self.client_pool.push(client);
					},
					ParseOutcome::Invalid => {
						self.client_pool.push(client);
						valid = false;
						break;
					},
				}
			}
			if valid {
				return;
			}
			for entry in self.entries_buf.drain(..) {
				self.client_pool.push(entry.client);
			}
		}

		self.path_buf.clear();
		let _ = write!(&mut self.path_buf, "{proc_root}/{pid}");
		let fds = scan_drm_entries(
			&self.path_buf,
			target_pdev,
			&mut self.info_path,
			&mut self.text_buf,
			&mut self.cycles_buf,
			&mut self.totals_buf,
			&mut self.client_pool,
			&mut self.entries_buf,
		);
		self.pid_fds.insert(pid, CachedPid { fds, age: 1 });
	}
}

fn shares(
	groups: &[ProcessGroup],
	previous: &HashMap<(&'static str, u64), Client>,
	current: &HashMap<(&'static str, u64), Client>,
	elapsed: Option<Duration>,
	busy_buf: &mut Vec<(Cow<'static, str>, f64)>,
) -> Vec<GpuProcessStats> {
	let elapsed_ns = elapsed.map_or(0, |elapsed| elapsed.as_nanos() as u64);
	groups
		.iter()
		.filter_map(|group| {
			busy_buf.clear();
			let mut vram = None;
			let mut found = false;
			for (key, client) in current {
				if key.0 != group.role {
					continue;
				}
				found = true;
				if let Some(bytes) = client.vram_bytes {
					vram = Some(vram.unwrap_or(0) + bytes);
				}
				let Some(before) = previous.get(key) else {
					continue;
				};
				for (engine, counter) in &client.counters {
					let capacity = client.capacity(engine) as f64;
					let share = match (before.counter(engine), counter) {
						(Some(Counter::Nanos(then)), Counter::Nanos(now)) if elapsed_ns > 0 && *now >= then => {
							(*now - then) as f64 * 100.0 / elapsed_ns as f64
						},
						(
							Some(Counter::Cycles {
								cycles: then,
								total: then_total,
							}),
							Counter::Cycles { cycles: now, total },
						) if *total > then_total && *now >= then => (*now - then) as f64 * 100.0 / (*total - then_total) as f64,
						_ => continue,
					};
					let delta = share / capacity;
					if let Some((_, total)) = busy_buf.iter_mut().find(|(name, _)| name == engine) {
						*total += delta;
					} else {
						busy_buf.push((engine.clone(), delta));
					}
				}
			}
			found.then(|| process_stats(group, std::mem::take(busy_buf), vram))
		})
		.collect()
}

fn read_fdinfo_entry(
	path: &str,
	target_pdev: Option<&str>,
	text_buf: &mut String,
	client: &mut Client,
	cycles_buf: &mut Vec<(Cow<'static, str>, u64)>,
	totals_buf: &mut Vec<(Cow<'static, str>, u64)>,
) -> ParseOutcome {
	let Ok(mut file) = std::fs::File::open(path) else {
		return ParseOutcome::Invalid;
	};
	text_buf.clear();
	if file.read_to_string(text_buf).is_err() {
		return ParseOutcome::Invalid;
	}
	parse_into(text_buf, target_pdev, client, cycles_buf, totals_buf)
}

/// The fdinfo and descriptor numbers of every DRM file a process has open.
/// Unreadable processes (exited, or another user's) have none.
#[allow(clippy::too_many_arguments)]
fn scan_drm_entries(
	process_str: &str,
	target_pdev: Option<&str>,
	info_path: &mut String,
	text_buf: &mut String,
	cycles_buf: &mut Vec<(Cow<'static, str>, u64)>,
	totals_buf: &mut Vec<(Cow<'static, str>, u64)>,
	client_pool: &mut Vec<Client>,
	entries_out: &mut Vec<Entry>,
) -> Vec<u32> {
	info_path.clear();
	let _ = write!(info_path, "{process_str}/fd");
	let Ok(fds) = std::fs::File::open(info_path.as_str()) else {
		return Vec::new();
	};
	// Games can have thousands of open files. Inspect just the device prefix
	// relative to the directory, without allocating a path or target per fd.
	const DRM: &[u8] = b"/dev/dri/";
	let mut prefix = [0u8; DRM.len()];
	let mut buf = [MaybeUninit::uninit(); 8192];
	let mut dir = RawDir::new(&fds, &mut buf);
	let mut drm_fds = Vec::new();
	while let Some(Ok(fd)) = dir.next() {
		let name = fd.file_name();
		if name.to_bytes().starts_with(b".")
			|| readlinkat_raw(&fds, name, &mut prefix) != Ok(DRM.len())
			|| prefix != DRM
		{
			continue;
		}
		if let Ok(number) = name.to_str()
			&& let Ok(fd_num) = number.parse::<u32>()
		{
			info_path.clear();
			let _ = write!(info_path, "{process_str}/fdinfo/{fd_num}");
			let mut client = client_pool.pop().unwrap_or_default();
			match read_fdinfo_entry(info_path, target_pdev, text_buf, &mut client, cycles_buf, totals_buf) {
				ParseOutcome::Matched(client_id) => {
					drm_fds.push(fd_num);
					entries_out.push(Entry { client_id, client });
				},
				ParseOutcome::OtherDevice => {
					client_pool.push(client);
					drm_fds.push(fd_num);
				},
				ParseOutcome::Invalid => {
					client_pool.push(client);
				},
			}
		}
	}
	drm_fds
}

#[cfg(test)]
fn drm_entries(process: &Path) -> Vec<Entry> {
	let mut info_path = String::new();
	let mut text_buf = String::new();
	let mut cycles_buf = Vec::new();
	let mut totals_buf = Vec::new();
	let mut client_pool = Vec::new();
	let mut entries = Vec::new();
	scan_drm_entries(
		&process.to_string_lossy(),
		None,
		&mut info_path,
		&mut text_buf,
		&mut cycles_buf,
		&mut totals_buf,
		&mut client_pool,
		&mut entries,
	);
	entries
}

#[cfg(test)]
mod tests {
	use super::*;

	const AMDGPU: &str = "pos:\t0\nflags:\t0100002\ndrm-driver:\tamdgpu\ndrm-client-id:\t64\n\
		drm-pdev:\t0000:03:00.0\npasid:\t63\ndrm-total-vram:\t512 MiB\ndrm-resident-vram:\t256 MiB\n\
		drm-memory-vram:\t262144 KiB\ndrm-engine-gfx:\t1000000 ns\ndrm-engine-enc:\t250000 ns\n";

	const XE: &str = "drm-driver:\txe\ndrm-client-id:\t7\ndrm-pdev:\t0000:00:02.0\n\
		drm-resident-vram0:\t4 MiB\ndrm-cycles-rcs:\t1000\ndrm-total-cycles-rcs:\t10000\n\
		drm-cycles-vcs:\t0\ndrm-total-cycles-vcs:\t10000\ndrm-engine-capacity-vcs:\t2\n";

	#[test]
	fn parses_engine_time_and_resident_vram() {
		let (client_id, pdev, client) = parse(AMDGPU).unwrap();
		assert_eq!(client_id, 64);
		assert_eq!(pdev.as_deref(), Some("0000:03:00.0"));
		assert_eq!(
			client.vram_bytes,
			Some(256 << 20),
			"drm-memory-vram is the legacy duplicate"
		);
		assert_eq!(client.counter("gfx"), Some(Counter::Nanos(1_000_000)));
		assert_eq!(client.counter("enc"), Some(Counter::Nanos(250_000)));

		let (client_id, pdev, client) = parse(XE).unwrap();
		assert_eq!(client_id, 7);
		assert_eq!(pdev.as_deref(), Some("0000:00:02.0"));
		assert_eq!(
			client.counter("rcs"),
			Some(Counter::Cycles {
				cycles: 1000,
				total: 10000
			})
		);
		assert_eq!(client.capacity("vcs"), 2);
		assert_eq!(client.vram_bytes, Some(4 << 20));

		assert!(parse("pos:\t0\nflags:\t02\n").is_none(), "not a DRM file");
	}

	fn group(role: &'static str) -> ProcessGroup {
		ProcessGroup {
			role,
			label: role.into(),
			pids: Vec::new(),
		}
	}

	fn client(counters: &[(&'static str, Counter)], capacity: &[(&'static str, u64)]) -> Client {
		Client {
			counters: counters
				.iter()
				.map(|&(name, counter)| (Cow::Borrowed(name), counter))
				.collect(),
			capacity: capacity
				.iter()
				.map(|&(name, value)| (Cow::Borrowed(name), value))
				.collect(),
			vram_bytes: Some(1 << 20),
		}
	}

	#[test]
	fn engine_shares_are_counter_deltas_over_the_window() {
		let groups = [group("application"), group("pyroshine")];
		let mut previous = HashMap::new();
		let mut current = HashMap::new();
		// The application's two clients used 0.6 s and 0.2 s of graphics time in one second.
		previous.insert(
			("application", 1),
			client(&[("gfx", Counter::Nanos(1_000_000_000))], &[]),
		);
		current.insert(
			("application", 1),
			client(&[("gfx", Counter::Nanos(1_600_000_000))], &[]),
		);
		previous.insert(("application", 2), client(&[("gfx", Counter::Nanos(0))], &[]));
		current.insert(("application", 2), client(&[("gfx", Counter::Nanos(200_000_000))], &[]));
		// Pyroshine: half of two video engines (cycles, xe) and a client opened in the window.
		previous.insert(
			("pyroshine", 3),
			client(&[("vcs", Counter::Cycles { cycles: 0, total: 1000 })], &[("vcs", 2)]),
		);
		current.insert(
			("pyroshine", 3),
			client(
				&[(
					"vcs",
					Counter::Cycles {
						cycles: 1000,
						total: 2000,
					},
				)],
				&[("vcs", 2)],
			),
		);
		current.insert(("pyroshine", 4), client(&[("vcs", Counter::Nanos(5))], &[]));

		let mut busy_buf = Vec::new();
		let stats = shares(
			&groups,
			&previous,
			&current,
			Some(Duration::from_secs(1)),
			&mut busy_buf,
		);
		assert_eq!(stats.len(), 2);
		assert_eq!(stats[0].role, "application");
		assert_eq!(stats[0].engines.len(), 1);
		assert_eq!(
			(stats[0].engines[0].engine.as_ref(), stats[0].engines[0].busy_percent),
			("gfx", 80.0)
		);
		assert_eq!(stats[0].vram_bytes, Some(2 << 20));
		assert_eq!(stats[1].engines[0].busy_percent, 50.0);
		assert_eq!(stats[1].engines[0].class, "video");
		assert_eq!(stats[1].vram_bytes, Some(2 << 20), "a new client counts towards memory");

		let first = shares(&groups, &HashMap::new(), &current, None, &mut busy_buf);
		assert!(
			first.iter().all(|group| group.engines.is_empty()),
			"the first sample has no deltas"
		);
	}

	#[test]
	fn descriptor_scan_checks_the_full_device_prefix_and_rescans_reused_fds() {
		use std::os::unix::fs::symlink;
		let proc = tempfile::tempdir().unwrap();
		let fds = proc.path().join("fd");
		let info = proc.path().join("fdinfo");
		std::fs::create_dir(&fds).unwrap();
		std::fs::create_dir(&info).unwrap();
		for (n, target) in [
			"pipe:[45]",
			"/dev/dri/renderD128",
			"/dev/drivers",
			"/dev/dri",
			"/dev/dri/card0",
		]
		.into_iter()
		.enumerate()
		{
			symlink(target, fds.join(n.to_string())).unwrap();
			if n != 4 {
				std::fs::write(info.join(n.to_string()), AMDGPU).unwrap();
			}
		}
		let (id, _, client) = parse(AMDGPU).unwrap();
		assert_eq!(drm_entries(proc.path()), [Entry { client_id: id, client }]);
		std::fs::remove_file(fds.join("1")).unwrap();
		symlink("socket:[123]", fds.join("1")).unwrap();
		assert!(drm_entries(proc.path()).is_empty());
		symlink("/dev/dri/card1", fds.join("5")).unwrap();
		std::fs::write(info.join("5"), XE).unwrap();
		let (id, _, client) = parse(XE).unwrap();
		assert_eq!(drm_entries(proc.path()), [Entry { client_id: id, client }]);
	}

	#[test]
	fn reads_this_process_without_drm_files() {
		let groups = [ProcessGroup {
			role: "pyroshine",
			label: "Pyroshine".into(),
			pids: vec![std::process::id()],
		}];
		let mut tracker = Tracker::new(None);
		assert!(tracker.sample(&groups, None).is_empty());
	}

	#[test]
	fn tracker_caches_drm_fds_rescans_on_invalidation_and_prunes_exited_pids() {
		use std::os::unix::fs::symlink;
		let root = tempfile::tempdir().unwrap();
		let pid_dir = root.path().join("42");
		let fds = pid_dir.join("fd");
		let info = pid_dir.join("fdinfo");
		std::fs::create_dir_all(&fds).unwrap();
		std::fs::create_dir_all(&info).unwrap();
		symlink("/dev/dri/renderD128", fds.join("7")).unwrap();
		std::fs::write(info.join("7"), AMDGPU).unwrap();

		let groups = [ProcessGroup {
			role: "application",
			label: "Game".into(),
			pids: vec![42],
		}];
		let mut tracker = Tracker::new(Some("0000:03:00.0".into()));
		let first = tracker.sample_from(root.path(), &groups, None);
		assert_eq!(first.len(), 1);
		assert_eq!(first[0].vram_bytes, Some(256 << 20));

		// Remove fd/ to prove the next sample reads fdinfo/7 directly from cache.
		std::fs::remove_dir_all(&fds).unwrap();
		let cached = tracker.sample_from(root.path(), &groups, Some(Duration::from_secs(1)));
		assert_eq!(cached.len(), 1);
		assert_eq!(cached[0].vram_bytes, Some(256 << 20));

		// Invalidate fd 7 (non-DRM fdinfo) and add fd 9; tracker must rescan fd/.
		std::fs::create_dir_all(&fds).unwrap();
		std::fs::write(info.join("7"), "pos:\t0\nflags:\t02\n").unwrap();
		symlink("/dev/dri/renderD128", fds.join("9")).unwrap();
		std::fs::write(info.join("9"), AMDGPU).unwrap();
		let rescanned = tracker.sample_from(root.path(), &groups, Some(Duration::from_secs(1)));
		assert_eq!(rescanned.len(), 1);
		assert_eq!(tracker.pid_fds[&42].fds, vec![9]);

		// Exited PID is pruned from the descriptor cache.
		let empty = tracker.sample_from(root.path(), &[], Some(Duration::from_secs(1)));
		assert!(empty.is_empty());
		assert!(tracker.pid_fds.is_empty());
	}
}
