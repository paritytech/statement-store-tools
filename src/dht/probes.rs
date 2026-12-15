// This file is part of Substrate.

// Copyright (C) Parity Technologies (UK) Ltd.
// SPDX-License-Identifier: GPL-3.0-or-later WITH Classpath-exception-2.0

// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.

// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU General Public License for more details.

// You should have received a copy of the GNU General Public License
// along with this program. If not, see <https://www.gnu.org/licenses/>.

//! Probes: statements on a fixed topic pool, written through non-replicas, that time delivery to
//! the K XOR-closest nodes and check that they stay there.
//!
//! Each node subscribes once, before the load, to the pool topics it is a replica of: a topic
//! subscription changes its affinity filter, and every change makes its peers replay their stores.
//!
//! - Delivery: all K replicas within the deadline.
//! - Final: a probe gone from a replica that had stored it is lost, one a replica never stored is
//!   undelivered.

use super::{
	build_statement,
	load::Schedule,
	node::{by_distance, status},
	topic, Bench,
};
use anyhow::Result;
use codec::Encode;
use futures::{stream, StreamExt};
use jsonrpsee::core::client::Subscription;
use log::{info, warn};
use sp_core::{blake2_256, hexdisplay::HexDisplay};
use sp_statement_store::{StatementEvent, Topic, TopicFilter, MAX_ANY_TOPICS};
use std::{
	collections::{BTreeMap, HashMap, HashSet},
	fmt::Write as _,
	ops::Range,
	sync::Arc,
	time::{Duration, Instant},
};
use tokio::sync::{oneshot, watch, Mutex};

type Hash = [u8; 32];

/// Wait between attempts to subscribe again on a node that dropped its subscriptions.
const RESUBSCRIBE_BACKOFF: Duration = Duration::from_secs(1);
/// How often the probes past their deadline are settled.
const SETTLE_INTERVAL: Duration = Duration::from_secs(1);
/// How often the delivery latency of the last interval is logged.
const PROGRESS_INTERVAL: Duration = Duration::from_secs(60);
/// Nodes read at once by the final check.
const FINAL_READ_CONCURRENCY: usize = 8;

/// The probe topics and the nodes the DHT places each one on.
pub struct Pool {
	topics: Vec<Hash>,
	/// The K closest nodes of each topic.
	replicas: Vec<Vec<usize>>,
	/// The other nodes of each topic, which its probes are written through.
	entries: Vec<Vec<usize>>,
	/// Per node, filters naming the topics it is a replica of.
	filters: Vec<Vec<TopicFilter>>,
}

impl Pool {
	pub fn new(bench: &Bench, size: usize) -> Self {
		let k = bench.replication_factor;
		let mut by_node: Vec<Vec<Topic>> = vec![Vec::new(); bench.nodes.len()];
		let (mut topics, mut replicas, mut entries) = (Vec::new(), Vec::new(), Vec::new());
		for n in 0..size as u64 {
			let topic = topic(bench.run_id, "probe", n);
			let order = by_distance(&bench.dht_keys, &topic);
			for &node in &order[..k] {
				by_node[node].push(topic.into());
			}
			replicas.push(order[..k].to_vec());
			entries.push(order[k..].to_vec());
			topics.push(topic);
		}
		let filters = by_node
			.iter()
			.map(|topics| {
				topics
					.chunks(MAX_ANY_TOPICS)
					.map(|chunk| {
						TopicFilter::MatchAny(
							chunk
								.to_vec()
								.try_into()
								.expect("chunks hold at most MAX_ANY_TOPICS; qed"),
						)
					})
					.collect()
			})
			.collect();
		Self { topics, replicas, entries, filters }
	}

	/// Nodes that are a replica of at least one probe topic.
	pub fn watched(&self) -> impl Iterator<Item = usize> + '_ {
		(0..self.filters.len()).filter(|&node| !self.filters[node].is_empty())
	}
}

struct Probe {
	topic: usize,
	entry: usize,
	submitted: Instant,
	/// The load step the probe was written in.
	step: Option<usize>,
	/// Replicas that stored it so far.
	arrived: HashSet<usize>,
}

/// Delivery of the probes written in one load step, latencies in seconds.
#[derive(Default)]
struct Latencies {
	probes: u64,
	complete: u64,
	first: Vec<f64>,
	all: Vec<f64>,
}

impl Latencies {
	fn line(&mut self) -> String {
		self.first.sort_by(f64::total_cmp);
		self.all.sort_by(f64::total_cmp);
		format!(
			"{} probes, {} on all replicas in time; all replicas p50 {} p90 {} p99 {} max {}; \
			 first replica p50 {} p99 {}",
			self.probes,
			self.complete,
			quantile(&self.all, 0.5),
			quantile(&self.all, 0.9),
			quantile(&self.all, 0.99),
			quantile(&self.all, 1.0),
			quantile(&self.first, 0.5),
			quantile(&self.first, 0.99),
		)
	}
}

fn quantile(sorted: &[f64], q: f64) -> String {
	match sorted.len() {
		0 => "-".to_string(),
		len => format!("{:.2}s", sorted[((len - 1) as f64 * q).round() as usize]),
	}
}

/// Steps in run order, idle last.
fn by_step(
	latencies: &mut BTreeMap<Option<usize>, Latencies>,
) -> Vec<(Option<usize>, &mut Latencies)> {
	let mut steps: Vec<_> = latencies.iter_mut().map(|(step, l)| (*step, l)).collect();
	steps.sort_by_key(|(step, _)| step.unwrap_or(usize::MAX));
	steps
}

pub struct Tracker {
	schedule: Schedule,
	replication_factor: usize,
	/// Probes inside their deadline.
	pending: HashMap<Hash, Probe>,
	/// Probes past their deadline or on all replicas: their topic.
	settled: HashMap<Hash, usize>,
	/// Per node, the probes its subscriptions reported stored.
	stored: Vec<HashSet<Hash>>,
	/// Delivery by load step, over the run and over the current progress interval.
	run: BTreeMap<Option<usize>, Latencies>,
	interval: BTreeMap<Option<usize>, Latencies>,
}

impl Tracker {
	pub fn new(nodes: usize, replication_factor: usize, schedule: Schedule) -> Self {
		Self {
			schedule,
			replication_factor,
			pending: HashMap::new(),
			settled: HashMap::new(),
			stored: vec![HashSet::new(); nodes],
			run: BTreeMap::new(),
			interval: BTreeMap::new(),
		}
	}

	fn arrived(&mut self, bench: &Bench, node: usize, hash: Hash, now: Instant) {
		if !self.pending.contains_key(&hash) && !self.settled.contains_key(&hash) {
			return;
		}
		self.stored[node].insert(hash);
		let Some(probe) = self.pending.get_mut(&hash) else { return };
		if !probe.arrived.insert(node) {
			return;
		}
		let (step, arrived) = (probe.step, probe.arrived.len());
		let latency = now.saturating_duration_since(probe.submitted);
		let label = self.schedule.label(step);
		if arrived == 1 {
			bench.metrics.first_replica_latency(&label, latency);
			for latencies in [&mut self.run, &mut self.interval] {
				latencies.entry(step).or_default().first.push(latency.as_secs_f64());
			}
		}
		if arrived == self.replication_factor {
			let probe = self.pending.remove(&hash).expect("found above; qed");
			bench.metrics.all_replicas_latency(&label, latency);
			bench.metrics.check("delivery", "ok", 1);
			for latencies in [&mut self.run, &mut self.interval] {
				let latencies = latencies.entry(step).or_default();
				latencies.probes += 1;
				latencies.complete += 1;
				latencies.all.push(latency.as_secs_f64());
			}
			self.settled.insert(hash, probe.topic);
		}
	}

	/// Settle the probes written more than `deadline` before `now` that missed a replica.
	pub fn settle(&mut self, bench: &Bench, pool: &Pool, now: Instant, deadline: Duration) {
		let due: Vec<Hash> = self
			.pending
			.iter()
			.filter(|(_, probe)| now.saturating_duration_since(probe.submitted) >= deadline)
			.map(|(hash, _)| *hash)
			.collect();
		for hash in due {
			let probe = self.pending.remove(&hash).expect("collected from pending; qed");
			bench.metrics.check("delivery", "violation", 1);
			for latencies in [&mut self.run, &mut self.interval] {
				latencies.entry(probe.step).or_default().probes += 1;
			}
			let missed: Vec<usize> = pool.replicas[probe.topic]
				.iter()
				.copied()
				.filter(|node| !probe.arrived.contains(node))
				.collect();
			warn!(
				"Probe {} on topic {} reached {}/{} replicas within {deadline:?}, written via {}: \
				 missing on {:?}",
				HexDisplay::from(&hash),
				HexDisplay::from(&pool.topics[probe.topic]),
				probe.arrived.len(),
				self.replication_factor,
				bench.nodes[probe.entry].endpoint,
				endpoints(bench, &missed),
			);
			self.settled.insert(hash, probe.topic);
		}
	}

	/// Delivery in the progress interval, which then starts over.
	fn progress(&mut self, bench: &Bench) -> String {
		let mut text = String::new();
		for (step, latencies) in by_step(&mut self.interval) {
			let _ = write!(text, "\n  {}: {}", self.schedule.label(step), latencies.line());
		}
		self.interval.clear();
		let _ = write!(text, "\n  {} violations so far", bench.metrics.violations());
		text
	}

	/// Delivery over the run, by load step.
	pub fn report(&mut self) -> String {
		by_step(&mut self.run)
			.into_iter()
			.map(|(step, latencies)| {
				format!("  {}: {}", self.schedule.label(step), latencies.line())
			})
			.collect::<Vec<_>>()
			.join("\n")
	}
}

fn endpoints<'a>(bench: &'a Bench, nodes: &[usize]) -> Vec<&'a str> {
	nodes.iter().map(|&node| bench.nodes[node].endpoint.as_str()).collect()
}

/// Keep `node`'s probe subscriptions open, resubscribing after a drop. `opened` reports the first
/// attempt.
pub async fn watch(
	bench: Arc<Bench>,
	pool: Arc<Pool>,
	tracker: Arc<Mutex<Tracker>>,
	node: usize,
	opened: oneshot::Sender<Result<()>>,
) {
	let mut opened = Some(opened);
	loop {
		match subscribe(&bench, &pool, node).await {
			Ok(subscriptions) => {
				match opened.take() {
					Some(opened) => {
						let _ = opened.send(Ok(()));
					},
					None => bench.metrics.resubscribed(),
				}
				follow(&bench, &tracker, node, subscriptions).await;
				warn!(
					"{} dropped its probe subscriptions; subscribing again changes its affinity \
					 filter",
					bench.nodes[node].endpoint
				);
			},
			Err(e) => {
				if let Some(opened) = opened.take() {
					let _ = opened.send(Err(e));
					return;
				}
			},
		}
		tokio::time::sleep(RESUBSCRIBE_BACKOFF).await;
	}
}

async fn subscribe(
	bench: &Bench,
	pool: &Pool,
	node: usize,
) -> Result<Vec<Subscription<StatementEvent>>> {
	let mut subscriptions = Vec::new();
	for filter in &pool.filters[node] {
		subscriptions.push(bench.nodes[node].subscribe(filter.clone()).await?);
	}
	Ok(subscriptions)
}

/// Report the probes `subscriptions` deliver until one ends.
async fn follow(
	bench: &Bench,
	tracker: &Mutex<Tracker>,
	node: usize,
	subscriptions: Vec<Subscription<StatementEvent>>,
) {
	let mut events =
		stream::select_all(subscriptions.into_iter().map(|subscription| {
			subscription.map(Some).chain(stream::once(async { None })).boxed()
		}));
	while let Some(Some(Ok(StatementEvent::NewStatements { statements, .. }))) = events.next().await
	{
		let now = Instant::now();
		let mut tracker = tracker.lock().await;
		for statement in &statements {
			tracker.arrived(bench, node, blake2_256(&statement.0), now);
		}
	}
}

pub struct Probes {
	pub accounts: Range<usize>,
	pub interval: Duration,
	pub size: usize,
	pub validity: Duration,
}

/// Write one probe per interval, rotating over the pool topics and, per topic, over the nodes that
/// are not its replicas.
pub async fn submit(
	bench: Arc<Bench>,
	pool: Arc<Pool>,
	tracker: Arc<Mutex<Tracker>>,
	probes: Probes,
	schedule: Schedule,
	started: Instant,
	mut stop: watch::Receiver<bool>,
) {
	let mut ticker = tokio::time::interval(probes.interval);
	let topics = pool.topics.len() as u64;
	for n in 0u64.. {
		tokio::select! {
			_ = ticker.tick() => {},
			_ = stop.changed() => return,
		}
		let topic = (n % topics) as usize;
		let entries = &pool.entries[topic];
		let entry = entries[((n / topics) % entries.len() as u64) as usize];
		let account = probes.accounts.start + (n % probes.accounts.len() as u64) as usize;
		let statement = build_statement(
			&bench.accounts[account],
			pool.topics[topic],
			probes.validity,
			n as u32,
			probes.size,
		);
		let hash = blake2_256(&statement.encode());
		// Tracked before the write, as a replica may report the probe before the writer replies.
		tracker.lock().await.pending.insert(
			hash,
			Probe {
				topic,
				entry,
				submitted: Instant::now(),
				step: schedule.step_at(started.elapsed()),
				arrived: HashSet::new(),
			},
		);
		let (bench, tracker) = (bench.clone(), tracker.clone());
		tokio::spawn(async move {
			let result = bench.nodes[entry].submit(&statement).await;
			bench.metrics.submit("probe", &result);
			let reply = match result {
				Ok(reply) if status(&reply) == "new" => return,
				Ok(reply) => reply.to_string(),
				Err(e) => format!("{e:#}"),
			};
			tracker.lock().await.pending.remove(&hash);
			warn!(
				"Probe {} not accepted by {}: {reply}",
				HexDisplay::from(&hash),
				bench.nodes[entry].endpoint
			);
		});
	}
}

/// Settle the probes past `deadline` every second and log the delivery of each progress interval.
pub async fn settle(
	bench: Arc<Bench>,
	pool: Arc<Pool>,
	tracker: Arc<Mutex<Tracker>>,
	deadline: Duration,
	mut stop: watch::Receiver<bool>,
) {
	let mut ticker = tokio::time::interval(SETTLE_INTERVAL);
	let mut logged = Instant::now();
	loop {
		tokio::select! {
			_ = ticker.tick() => {},
			_ = stop.changed() => return,
		}
		let now = Instant::now();
		let mut tracker = tracker.lock().await;
		tracker.settle(&bench, &pool, now, deadline);
		if now.saturating_duration_since(logged) >= PROGRESS_INTERVAL {
			logged = now;
			info!("Probe delivery in the last {PROGRESS_INTERVAL:?}:{}", tracker.progress(&bench));
		}
	}
}

/// Read every watched node's probes through a second subscription to the same topics, which
/// leaves its filter unchanged, and classify each settled probe per replica. Returns whether every
/// node could be read.
pub async fn final_check(bench: &Bench, pool: &Pool, tracker: &Mutex<Tracker>) -> bool {
	let reads = stream::iter(pool.watched())
		.map(|node| async move {
			let mut held = HashSet::new();
			for filter in &pool.filters[node] {
				bench.nodes[node]
					.read_store(filter.clone(), |statement| {
						held.insert(blake2_256(statement));
					})
					.await?;
			}
			Ok::<_, anyhow::Error>((node, held))
		})
		.buffer_unordered(FINAL_READ_CONCURRENCY)
		.collect::<Vec<_>>()
		.await;
	let tracker = tracker.lock().await;
	let (mut complete, mut ok, mut undelivered) = (true, 0, HashSet::new());
	for read in reads {
		let (node, held) = match read {
			Ok(read) => read,
			Err(e) => {
				complete = false;
				warn!("Final check incomplete: {e:#}");
				continue;
			},
		};
		let mut lost = Vec::new();
		for (hash, &topic) in &tracker.settled {
			if !pool.replicas[topic].contains(&node) {
				continue;
			}
			if held.contains(hash) {
				ok += 1;
			} else if tracker.stored[node].contains(hash) {
				lost.push(hash);
			} else {
				undelivered.insert(*hash);
			}
		}
		bench.metrics.check("final", "lost", lost.len() as u64);
		if let Some(first) = lost.first() {
			warn!(
				"{} lost {} of the probes it had stored, e.g. {}",
				bench.nodes[node].endpoint,
				lost.len(),
				HexDisplay::from(*first)
			);
		}
	}
	bench.metrics.check("final", "ok", ok);
	bench.metrics.check("final", "undelivered", undelivered.len() as u64);
	if let Some(first) = undelivered.iter().next() {
		warn!(
			"{} probes never reached one of their replicas, e.g. {}",
			undelivered.len(),
			HexDisplay::from(first)
		);
	}
	complete
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::dht::{load::Step, metrics::Metrics};

	fn bench(replication_factor: usize) -> Bench {
		Bench {
			nodes: Vec::new(),
			dht_keys: Vec::new(),
			accounts: Vec::new(),
			metrics: Metrics::new().unwrap(),
			replication_factor,
			run_id: 0,
		}
	}

	fn tracker(nodes: usize, replication_factor: usize) -> Tracker {
		Tracker::new(nodes, replication_factor, Schedule(vec![Step { rate: 1, secs: 60 }]))
	}

	fn probe(submitted: Instant) -> Probe {
		Probe { topic: 0, entry: 2, submitted, step: Some(0), arrived: HashSet::new() }
	}

	#[test]
	fn probe_completes_on_its_last_replica() {
		let bench = bench(2);
		let mut tracker = tracker(3, 2);
		let (hash, submitted) = ([1; 32], Instant::now());
		tracker.pending.insert(hash, probe(submitted));

		tracker.arrived(&bench, 0, hash, submitted + Duration::from_secs(1));
		// A replay reports the probe once more.
		tracker.arrived(&bench, 0, hash, submitted + Duration::from_secs(2));
		assert!(tracker.pending.contains_key(&hash));
		assert_eq!(bench.metrics.deliveries_checked(), 0);

		tracker.arrived(&bench, 1, hash, submitted + Duration::from_secs(3));
		assert!(tracker.pending.is_empty());
		assert_eq!(tracker.settled.get(&hash), Some(&0));
		assert_eq!(bench.metrics.deliveries_checked(), 1);
		assert_eq!(bench.metrics.violations(), 0);
		let latencies = &tracker.run[&Some(0)];
		assert_eq!((latencies.probes, latencies.complete), (1, 1));
		assert_eq!(latencies.first, vec![1.0]);
		assert_eq!(latencies.all, vec![3.0]);
	}

	#[test]
	fn unknown_statement_is_ignored() {
		let bench = bench(2);
		let mut tracker = tracker(3, 2);
		tracker.arrived(&bench, 0, [7; 32], Instant::now());
		assert!(tracker.stored[0].is_empty());
	}

	#[test]
	fn late_arrival_is_stored_for_the_final_check() {
		let bench = bench(2);
		let mut tracker = tracker(3, 2);
		tracker.settled.insert([1; 32], 0);
		tracker.arrived(&bench, 1, [1; 32], Instant::now());
		assert!(tracker.stored[1].contains(&[1; 32]));
		assert!(tracker.run.is_empty());
	}

	#[test]
	fn quantile_picks_the_nearest_rank() {
		assert_eq!(quantile(&[], 0.5), "-");
		assert_eq!(quantile(&[1.0, 2.0, 3.0], 0.5), "2.00s");
		assert_eq!(quantile(&[1.0, 2.0, 3.0], 1.0), "3.00s");
	}
}
