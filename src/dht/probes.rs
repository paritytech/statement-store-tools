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
//! The bench subscribes on each node, before the load, to the pool topics it is a replica of, and
//! keeps the subscriptions for the whole run: a topic
//! subscription changes its affinity filter, and every change makes its peers replay their stores.
//!
//! Checks:
//!
//! - Delivery: a probe must reach all K replicas within the deadline. A replica that was offline at
//!   some point since the probe was written is excused. A replica whose subscription the bench lost
//!   while the node stayed up leaves the probe unobserved, which fails nothing.
//! - Restart: a node that comes back must still hold every probe it had stored.
//! - Final: a probe gone from a replica that had stored it is lost, one that a replica never stored
//!   although it stayed online is undelivered. A probe that a replica stores although its
//!   subscription never reported it points at a silent subscription.

use super::{
	build_statement,
	load::Schedule,
	metrics::Check,
	node::{by_distance, status},
	topic, Bench,
};
use anyhow::Result;
use codec::Encode;
use futures::{stream, StreamExt};
use jsonrpsee::core::client::{Subscription, SubscriptionCloseReason};
use log::{info, warn};
use sp_core::{blake2_256, hexdisplay::HexDisplay};
use sp_statement_store::{StatementEvent, Topic, TopicFilter, MAX_ANY_TOPICS};
use std::{
	collections::{BTreeMap, HashMap, HashSet},
	ops::Range,
	sync::Arc,
	time::{Duration, Instant},
};
use tokio::sync::Mutex;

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
		let mut by_node: Vec<Vec<Topic>> = vec![Vec::new(); bench.dht_keys.len()];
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
	/// Replicas that stored it so far, and when each one reported it.
	arrived: HashMap<usize, Instant>,
	/// Seconds until the first replica stored it.
	first: Option<f64>,
	/// On all replicas, or past its deadline.
	settled: bool,
}

/// How the delivery of a settled probe ended, latencies in seconds. A probe that missed a replica
/// within its deadline has no `all`.
struct Outcome {
	step: Option<usize>,
	first: Option<f64>,
	all: Option<f64>,
}

/// Delivery of `outcomes`, one line per load step in run order, idle last.
fn lines(schedule: &Schedule, outcomes: &[Outcome]) -> Vec<String> {
	let mut steps: BTreeMap<(bool, Option<usize>), Vec<&Outcome>> = BTreeMap::new();
	for outcome in outcomes {
		steps.entry((outcome.step.is_none(), outcome.step)).or_default().push(outcome);
	}
	steps
		.into_iter()
		.map(|((_, step), outcomes)| {
			let sorted = |latency: fn(&Outcome) -> Option<f64>| {
				let mut latencies: Vec<f64> =
					outcomes.iter().filter_map(|outcome| latency(outcome)).collect();
				latencies.sort_by(f64::total_cmp);
				latencies
			};
			let (first, all) = (sorted(|outcome| outcome.first), sorted(|outcome| outcome.all));
			format!(
				"  {}: {} probes, {} on all replicas in time; all replicas p50 {} p90 {} p99 {} \
				 max {}; first replica p50 {} p99 {}",
				schedule.label(step),
				outcomes.len(),
				all.len(),
				quantile(&all, 0.5),
				quantile(&all, 0.9),
				quantile(&all, 0.99),
				quantile(&all, 1.0),
				quantile(&first, 0.5),
				quantile(&first, 0.99),
			)
		})
		.collect()
}

fn quantile(sorted: &[f64], q: f64) -> String {
	match sorted.len() {
		0 => "-".to_string(),
		len => format!("{:.2}s", sorted[((len - 1) as f64 * q).round() as usize]),
	}
}

/// What the final read of one node says about the probes it is a replica of.
#[derive(Default)]
struct Verdict<'a> {
	/// Probes in its store, and those that it reported only after the read began.
	ok: u64,
	/// Probes in its store that its subscriptions never reported. A node whose subscription went
	/// silent shows up here, and the delivery violations that name it say nothing about delivery.
	unreported: Vec<&'a Hash>,
	/// Probes that it had stored and holds no more.
	lost: Vec<&'a Hash>,
	/// Probes that it missed while offline and has not stored since.
	owed: u64,
	/// Probes that it never stored although it stayed online from their write to their deadline.
	undelivered: Vec<&'a Hash>,
}

/// A replica's catch-up since its last return.
struct CatchUp {
	back: Instant,
	outage: Duration,
	/// Probes owed since the return.
	owed: usize,
	/// When the last owed probe arrived.
	last: Option<Instant>,
}

pub struct Tracker {
	/// The endpoint of each node, as the logs and the reports name it.
	endpoints: Vec<String>,
	schedule: Schedule,
	/// Time within which a probe must reach all its replicas.
	deadline: Duration,
	/// Every probe written, minus those that their entry node did not accept and no replica
	/// reported. A settled probe stays, as the final check reads where it
	/// arrived.
	probes: HashMap<Hash, Probe>,
	/// One per settled probe, in the order they settled.
	outcomes: Vec<Outcome>,
	/// How many outcomes the progress log has covered.
	logged: usize,
	/// Per node, the probes it missed while offline and has not stored since.
	owed: Vec<HashSet<Hash>>,
	/// Per node, since when it is offline, and when it last came back.
	offline_since: Vec<Option<Instant>>,
	back_at: Vec<Option<Instant>>,
	/// Per node, since when the bench cannot see what it stores although it is up, and when the
	/// bench last saw it again.
	blind_since: Vec<Option<Instant>>,
	sight_at: Vec<Option<Instant>>,
	catch_up: Vec<Option<CatchUp>>,
}

impl Tracker {
	pub fn new(endpoints: Vec<String>, schedule: Schedule, deadline: Duration) -> Self {
		let nodes = endpoints.len();
		Self {
			endpoints,
			schedule,
			deadline,
			probes: HashMap::new(),
			outcomes: Vec::new(),
			logged: 0,
			owed: vec![HashSet::new(); nodes],
			offline_since: vec![None; nodes],
			back_at: vec![None; nodes],
			blind_since: vec![None; nodes],
			sight_at: vec![None; nodes],
			catch_up: (0..nodes).map(|_| None).collect(),
		}
	}

	fn arrived(&mut self, bench: &Bench, node: usize, hash: Hash, now: Instant) {
		let Some(probe) = self.probes.get_mut(&hash) else { return };
		if probe.arrived.contains_key(&node) {
			return;
		}
		probe.arrived.insert(node, now);
		if self.owed[node].remove(&hash) {
			if let Some(catch_up) = &mut self.catch_up[node] {
				catch_up.last = Some(now);
			}
		}
		if probe.settled {
			return;
		}
		let latency = now.saturating_duration_since(probe.submitted);
		let label = self.schedule.label(probe.step);
		if probe.arrived.len() == 1 {
			bench.metrics.first_replica_latency(&label, latency);
			probe.first = Some(latency.as_secs_f64());
		}
		// A probe that completes past its deadline is left to `settle`.
		if probe.arrived.len() == bench.replication_factor && latency <= self.deadline {
			bench.metrics.all_replicas_latency(&label, latency);
			bench.metrics.check(Check::DeliveryOk, 1);
			probe.settled = true;
			self.outcomes.push(Outcome {
				step: probe.step,
				first: probe.first,
				all: Some(latency.as_secs_f64()),
			});
		}
	}

	/// Forget a probe that its entry node did not accept. A probe that a replica reported or that
	/// settled stays: the network holds it whatever the reply said, and its outcome is counted.
	fn forget(&mut self, hash: &Hash) {
		let unseen = |probe: &Probe| !probe.settled && probe.arrived.is_empty();
		if self.probes.get(hash).is_some_and(unseen) {
			self.probes.remove(hash);
		}
	}

	/// Settle the probes written more than the deadline before `now` that missed a replica.
	pub fn settle(&mut self, bench: &Bench, pool: &Pool, now: Instant) {
		let deadline = self.deadline;
		for (hash, probe) in &mut self.probes {
			if probe.settled || now.saturating_duration_since(probe.submitted) < deadline {
				continue;
			}
			probe.settled = true;
			self.outcomes.push(Outcome { step: probe.step, first: probe.first, all: None });
			// The replicas that the probe had not reached at its deadline: those offline at some
			// point since it was written, those that the bench could not see at some point since
			// then, and the others.
			let due = probe.submitted + deadline;
			let (excused, missed): (Vec<usize>, Vec<usize>) = pool.replicas[probe.topic]
				.iter()
				.filter(|node| probe.arrived.get(node).is_none_or(|at| *at > due))
				.partition(|&&node| {
					self.offline_since[node].is_some() ||
						self.back_at[node].is_some_and(|back| back > probe.submitted)
				});
			let (unseen, missed): (Vec<usize>, Vec<usize>) =
				missed.into_iter().partition(|&node| {
					self.blind_since[node].is_some() ||
						self.sight_at[node].is_some_and(|sight| sight > probe.submitted)
				});
			let result = match (missed.is_empty(), unseen.is_empty()) {
				(false, _) => Check::DeliveryViolation,
				(true, false) => Check::DeliveryUnobserved,
				(true, true) => Check::DeliveryExcused,
			};
			bench.metrics.check(result, 1);
			for &node in &excused {
				// An offline replica's debt is counted when it comes back.
				if !probe.arrived.contains_key(&node) &&
					self.owed[node].insert(*hash) &&
					self.offline_since[node].is_none()
				{
					if let Some(catch_up) = &mut self.catch_up[node] {
						catch_up.owed += 1;
					}
				}
			}
			if !missed.is_empty() {
				warn!(
					"Probe {} on topic {} reached {}/{} replicas within {deadline:?}, written via {}: \
					 missing on {:?}, excused offline {:?}, unobserved on {:?}",
					HexDisplay::from(hash),
					HexDisplay::from(&pool.topics[probe.topic]),
					bench
						.replication_factor
						.saturating_sub(missed.len() + excused.len() + unseen.len()),
					bench.replication_factor,
					self.endpoints[probe.entry],
					names(&self.endpoints, &missed),
					names(&self.endpoints, &excused),
					names(&self.endpoints, &unseen),
				);
			}
		}
	}

	/// `node` counts as offline from its first drop until the replay of its reopened
	/// subscriptions ends.
	fn went_offline(&mut self, node: usize) {
		self.offline_since[node].get_or_insert_with(Instant::now);
	}

	/// The bench lost the subscriptions of `node` although the node is up. Until their replay ends,
	/// the bench cannot tell a probe that `node` missed from one that it stored.
	fn went_blind(&mut self, node: usize) {
		self.blind_since[node].get_or_insert_with(Instant::now);
	}

	/// The replay of the reopened subscriptions of `node` ended with `held`, its store now.
	fn replayed(&mut self, bench: &Bench, node: usize, now: Instant, held: &HashSet<Hash>) {
		if self.blind_since[node].take().is_some() {
			self.sight_at[node] = Some(now);
		}
		if self.offline_since[node].is_some() {
			self.back_online(bench, node, now, held);
		}
	}

	/// `node` is back. `held`, its store now, must include every probe it had stored.
	fn back_online(&mut self, bench: &Bench, node: usize, now: Instant, held: &HashSet<Hash>) {
		let outage = self.offline_since[node]
			.take()
			.map_or(Duration::ZERO, |since| now.saturating_duration_since(since));
		self.back_at[node] = Some(now);
		self.catch_up[node] =
			Some(CatchUp { back: now, outage, owed: self.owed[node].len(), last: None });
		let stored: Vec<&Hash> = self
			.probes
			.iter()
			.filter(|(_, probe)| probe.arrived.contains_key(&node))
			.map(|(hash, _)| hash)
			.collect();
		let lost: Vec<&Hash> =
			stored.iter().copied().filter(|hash| !held.contains(*hash)).collect();
		bench.metrics.check(Check::RestartOk, (stored.len() - lost.len()) as u64);
		bench.metrics.check(Check::RestartViolation, lost.len() as u64);
		let endpoint = &self.endpoints[node];
		match lost.first() {
			None => info!(
				"{endpoint} is back after {outage:.1?} with all {} probes it had stored",
				stored.len()
			),
			Some(first) => warn!(
				"{endpoint} is back after {outage:.1?} without {} of the {} probes it had stored, \
				 e.g. {}",
				lost.len(),
				stored.len(),
				HexDisplay::from(*first),
			),
		}
	}

	/// How each replica that came back caught up on the probes it missed while offline, and which
	/// replicas are still offline.
	pub fn catch_up_report(&self, now: Instant) -> String {
		self.catch_up
			.iter()
			.enumerate()
			.filter_map(|(node, catch_up)| {
				let endpoint = &self.endpoints[node];
				let left = self.owed[node].len();
				if let Some(since) = self.offline_since[node] {
					return Some(format!(
						"  {endpoint}: offline for {:.1?} and not back, {left} probes missing",
						now.saturating_duration_since(since)
					));
				}
				let CatchUp { back, outage, owed, last } = catch_up.as_ref()?;
				Some(match (left, last) {
					(0, Some(last)) => format!(
						"  {endpoint}: back after {outage:.1?} offline, caught up on {owed} probes \
						 {:.1?} after its return",
						last.saturating_duration_since(*back)
					),
					(0, None) => {
						format!("  {endpoint}: back after {outage:.1?} offline, owed no probes")
					},
					(left, _) => format!(
						"  {endpoint}: back after {outage:.1?} offline, {left} of {owed} probes still \
						 missing {:.1?} after its return",
						now.saturating_duration_since(*back)
					),
				})
			})
			.collect::<Vec<_>>()
			.join("\n")
	}

	/// Compare `held`, the store of `node` as read from `read_at` on, with what the run saw of the
	/// probes that `node` is a replica of.
	fn verdict(
		&self,
		pool: &Pool,
		node: usize,
		read_at: Instant,
		held: &HashSet<Hash>,
	) -> Verdict<'_> {
		let mut verdict = Verdict::default();
		for (hash, probe) in &self.probes {
			if !pool.replicas[probe.topic].contains(&node) {
				continue;
			}
			let reported = probe.arrived.get(&node);
			if held.contains(hash) {
				verdict.ok += 1;
				if reported.is_none() {
					verdict.unreported.push(hash);
				}
			} else if let Some(at) = reported {
				// The read is a snapshot of the store: a probe that the node reported after the
				// read began may have missed it.
				if *at < read_at {
					verdict.lost.push(hash);
				} else {
					verdict.ok += 1;
				}
			} else if self.owed[node].contains(hash) {
				verdict.owed += 1;
			} else {
				verdict.undelivered.push(hash);
			}
		}
		verdict
	}

	/// Delivery of the probes settled since the last call, by load step.
	fn progress(&mut self, bench: &Bench) -> String {
		let mut lines = lines(&self.schedule, &self.outcomes[self.logged..]);
		self.logged = self.outcomes.len();
		lines.push(format!("  {} violations so far", bench.metrics.violations()));
		lines.join("\n")
	}

	/// Delivery over the run, by load step.
	pub fn report(&self) -> String {
		lines(&self.schedule, &self.outcomes).join("\n")
	}
}

fn names<'a>(endpoints: &'a [String], nodes: &[usize]) -> Vec<&'a str> {
	nodes.iter().map(|&node| endpoints[node].as_str()).collect()
}

/// Why `follow` stopped.
enum End {
	/// The connection closed, as when the node restarts.
	Offline,
	/// The subscription broke while the node stayed up.
	Broken(String),
}

/// Follow `node`'s probe `subscriptions`, opening them again after each drop.
pub async fn watch(
	bench: Arc<Bench>,
	pool: Arc<Pool>,
	tracker: Arc<Mutex<Tracker>>,
	node: usize,
	mut subscriptions: Vec<Subscription<StatementEvent>>,
) {
	let mut resubscribed = false;
	loop {
		// Only a node that was away is excused the probes it missed. A subscription that broke
		// on a node that stayed up says nothing about that node, so the probes that it did not
		// report in time count as unobserved.
		let mut offline = match follow(&bench, &tracker, node, subscriptions, resubscribed).await {
			End::Offline => true,
			End::Broken(cause) => {
				warn!(
					"The probe subscription on {} broke although the node stayed up, so the probes \
					 that it does not report in time count as unobserved: {cause}",
					bench.nodes[node].endpoint
				);
				false
			},
		};
		if offline {
			tracker.lock().await.went_offline(node);
		} else {
			tracker.lock().await.went_blind(node);
		}
		warn!(
			"{} dropped its probe subscriptions; subscribing again changes its affinity filter",
			bench.nodes[node].endpoint
		);
		let mut logged = false;
		subscriptions = loop {
			tokio::time::sleep(RESUBSCRIBE_BACKOFF).await;
			match subscribe(&bench, &pool, node).await {
				Ok(subscriptions) => break subscriptions,
				Err(e) => {
					if !offline {
						offline = true;
						tracker.lock().await.went_offline(node);
					}
					// One line per outage: a node that restarts refuses every attempt until it is
					// up.
					if !logged {
						logged = true;
						warn!(
							"{} refuses the probe subscriptions, trying every \
							 {RESUBSCRIBE_BACKOFF:?}: {e:#}",
							bench.nodes[node].endpoint
						);
					}
				},
			}
		};
		bench.metrics.resubscribed();
		resubscribed = true;
	}
}

/// Subscribe on `node` to the probe topics it is a replica of.
pub async fn subscribe(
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

/// Report the probes `subscriptions` deliver until one ends, and say why it ended. After a
/// resubscription, the tracker gets the replay and the probes arriving with it as the node's
/// store.
async fn follow(
	bench: &Bench,
	tracker: &Mutex<Tracker>,
	node: usize,
	subscriptions: Vec<Subscription<StatementEvent>>,
	resubscribed: bool,
) -> End {
	let mut replaying = subscriptions.len();
	let mut held = resubscribed.then(HashSet::new);
	// Each stream ends with the reason why its subscription closed.
	let mut events = stream::select_all(subscriptions.into_iter().map(|subscription| {
		stream::unfold(Some(subscription), |subscription| async move {
			let mut subscription = subscription?;
			Some(match subscription.next().await {
				Some(event) => (Ok(event), Some(subscription)),
				None => (Err(subscription.close_reason()), None),
			})
		})
		.boxed()
	}));
	loop {
		let (statements, remaining) = match events.next().await {
			Some(Ok(Ok(StatementEvent::NewStatements { statements, remaining }))) => {
				(statements, remaining)
			},
			Some(Ok(Err(e))) => return End::Broken(format!("an event did not decode: {e}")),
			Some(Err(Some(SubscriptionCloseReason::Lagged))) => {
				return End::Broken("the bench read it slower than the node wrote".to_string())
			},
			Some(Err(_)) | None => return End::Offline,
		};
		let now = Instant::now();
		let mut tracker = tracker.lock().await;
		for statement in &statements {
			let hash = blake2_256(&statement.0);
			tracker.arrived(bench, node, hash, now);
			if let (true, Some(held)) = (replaying > 0, &mut held) {
				held.insert(hash);
			}
		}
		// Only the replay carries `remaining`, counting down to zero in each subscription.
		if remaining == Some(0) && replaying > 0 {
			replaying -= 1;
			if let (0, Some(held)) = (replaying, &held) {
				tracker.replayed(bench, node, now, held);
			}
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
) {
	let mut ticker = tokio::time::interval(probes.interval);
	let topics = pool.topics.len() as u64;
	for n in 0u64.. {
		ticker.tick().await;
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
		tracker.lock().await.probes.insert(
			hash,
			Probe {
				topic,
				entry,
				submitted: Instant::now(),
				step: schedule.step_at(started.elapsed()),
				arrived: HashMap::new(),
				first: None,
				settled: false,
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
			tracker.lock().await.forget(&hash);
			warn!(
				"Probe {} not accepted by {}: {reply}",
				HexDisplay::from(&hash),
				bench.nodes[entry].endpoint
			);
		});
	}
}

/// Settle the probes past their deadline every second and log the delivery of each progress
/// interval.
pub async fn settle(bench: Arc<Bench>, pool: Arc<Pool>, tracker: Arc<Mutex<Tracker>>) {
	let mut ticker = tokio::time::interval(SETTLE_INTERVAL);
	let mut logged = Instant::now();
	loop {
		ticker.tick().await;
		let now = Instant::now();
		let mut tracker = tracker.lock().await;
		tracker.settle(&bench, &pool, now);
		if now.saturating_duration_since(logged) >= PROGRESS_INTERVAL {
			logged = now;
			info!(
				"Probes settled in the last {PROGRESS_INTERVAL:?}:\n{}",
				tracker.progress(&bench)
			);
		}
	}
}

/// Read every watched node's probes through a second subscription to the same topics, which
/// leaves its filter unchanged while the watcher's subscription is open, and classify every
/// tracked probe per replica. Returns whether every
/// node could be read.
pub async fn final_check(bench: &Bench, pool: &Pool, tracker: &Mutex<Tracker>) -> bool {
	let reads = stream::iter(pool.watched())
		.map(|node| async move {
			let read_at = Instant::now();
			let mut held = HashSet::new();
			for filter in &pool.filters[node] {
				bench.nodes[node]
					.read_store(filter.clone(), |statement| {
						held.insert(blake2_256(statement));
					})
					.await?;
			}
			Ok::<_, anyhow::Error>((node, read_at, held))
		})
		.buffer_unordered(FINAL_READ_CONCURRENCY)
		.collect::<Vec<_>>()
		.await;
	let tracker = tracker.lock().await;
	let (mut complete, mut ok, mut owed, mut undelivered) = (true, 0, 0, HashSet::new());
	for read in reads {
		let (node, read_at, held) = match read {
			Ok(read) => read,
			Err(e) => {
				complete = false;
				warn!("Final check incomplete: {e:#}");
				continue;
			},
		};
		let verdict = tracker.verdict(pool, node, read_at, &held);
		let endpoint = &bench.nodes[node].endpoint;
		ok += verdict.ok;
		owed += verdict.owed;
		undelivered.extend(verdict.undelivered.into_iter().copied());
		bench.metrics.check(Check::FinalLost, verdict.lost.len() as u64);
		if let Some(first) = verdict.lost.first() {
			warn!(
				"{endpoint} lost {} of the probes it had stored, e.g. {}",
				verdict.lost.len(),
				HexDisplay::from(*first)
			);
		}
		bench.metrics.check(Check::FinalUnreported, verdict.unreported.len() as u64);
		if let Some(first) = verdict.unreported.first() {
			warn!(
				"{endpoint} stores {} probes that its subscription never reported, e.g. {}: \
				 delivery violations that name this node may be a fault of the subscription, not \
				 of the delivery",
				verdict.unreported.len(),
				HexDisplay::from(*first)
			);
		}
	}
	bench.metrics.check(Check::FinalOk, ok);
	bench.metrics.check(Check::FinalCatchingUp, owed);
	bench.metrics.check(Check::FinalUndelivered, undelivered.len() as u64);
	if let Some(first) = undelivered.iter().next() {
		warn!(
			"{} probes never reached a replica that stayed online from their write to their \
			 deadline, e.g. {}",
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

	const DEADLINE: Duration = Duration::from_secs(60);

	fn tracker() -> Tracker {
		Tracker::new(
			(0..4).map(|node| format!("node{node}")).collect(),
			Schedule(vec![Step { rate: 1, secs: 60 }]),
			DEADLINE,
		)
	}

	fn probe(submitted: Instant) -> Probe {
		Probe {
			topic: 0,
			entry: 2,
			submitted,
			step: Some(0),
			arrived: HashMap::new(),
			first: None,
			settled: false,
		}
	}

	#[test]
	fn probe_completes_on_its_last_replica() {
		let bench = bench(2);
		let mut tracker = tracker();
		let (hash, submitted) = ([1; 32], Instant::now());
		tracker.probes.insert(hash, probe(submitted));

		tracker.arrived(&bench, 0, hash, submitted + Duration::from_secs(1));
		// A replay reports the probe once more.
		tracker.arrived(&bench, 0, hash, submitted + Duration::from_secs(2));
		assert!(!tracker.probes[&hash].settled);
		assert_eq!(bench.metrics.deliveries_checked(), 0);

		tracker.arrived(&bench, 1, hash, submitted + Duration::from_secs(3));
		assert!(tracker.probes[&hash].settled);
		assert_eq!(bench.metrics.deliveries_checked(), 1);
		assert_eq!(bench.metrics.violations(), 0);
		let [outcome] = &tracker.outcomes[..] else { panic!("one probe settled") };
		assert_eq!((outcome.step, outcome.first, outcome.all), (Some(0), Some(1.0), Some(3.0)));
	}

	#[test]
	fn unknown_statement_is_ignored() {
		let bench = bench(2);
		let mut tracker = tracker();
		tracker.arrived(&bench, 0, [7; 32], Instant::now());
		assert!(tracker.probes.is_empty());
		assert!(tracker.outcomes.is_empty());
	}

	#[test]
	fn only_an_unseen_probe_is_forgotten() {
		let bench = bench(2);
		let mut tracker = tracker();
		let submitted = Instant::now();
		let (unseen, reported, settled) = ([1; 32], [2; 32], [3; 32]);
		tracker.probes.insert(unseen, probe(submitted));
		tracker.probes.insert(reported, probe(submitted));
		tracker.probes.insert(settled, Probe { settled: true, ..probe(submitted) });
		tracker.arrived(&bench, 0, reported, submitted + Duration::from_secs(1));

		for hash in [unseen, reported, settled] {
			tracker.forget(&hash);
		}
		assert!(!tracker.probes.contains_key(&unseen));
		assert!(tracker.probes.contains_key(&reported));
		assert!(tracker.probes.contains_key(&settled));
	}

	#[test]
	fn late_arrival_is_kept_for_the_final_check() {
		let bench = bench(2);
		let mut tracker = tracker();
		let (hash, submitted) = ([1; 32], Instant::now());
		tracker.probes.insert(hash, Probe { settled: true, ..probe(submitted) });
		tracker.arrived(&bench, 1, hash, submitted + Duration::from_secs(90));
		assert!(tracker.probes[&hash].arrived.contains_key(&1));
		assert!(tracker.outcomes.is_empty());
		assert_eq!(bench.metrics.deliveries_checked(), 0);
	}

	/// One topic with nodes 0 and 1 as its replicas.
	fn pool() -> Pool {
		Pool {
			topics: vec![[0; 32]],
			replicas: vec![vec![0, 1]],
			entries: vec![vec![2, 3]],
			filters: Vec::new(),
		}
	}

	#[test]
	fn probe_missing_only_on_an_offline_replica_is_excused() {
		let (bench, pool) = (bench(2), pool());
		let mut tracker = tracker();
		let (hash, submitted) = ([1; 32], Instant::now());
		tracker.probes.insert(hash, probe(submitted));
		tracker.arrived(&bench, 0, hash, submitted + Duration::from_secs(1));
		tracker.went_offline(1);

		tracker.settle(&bench, &pool, submitted + DEADLINE);
		assert!(tracker.probes[&hash].settled);
		assert!(tracker.owed[1].contains(&hash));
		assert_eq!(bench.metrics.deliveries_checked(), 1);
		assert_eq!(bench.metrics.violations(), 0);
		let [outcome] = &tracker.outcomes[..] else { panic!("one probe settled") };
		assert_eq!(outcome.all, None);
	}

	#[test]
	fn replica_that_returned_after_the_write_is_excused_and_pays_its_debt() {
		let (bench, pool) = (bench(2), pool());
		let mut tracker = tracker();
		let (hash, submitted) = ([1; 32], Instant::now());
		tracker.probes.insert(hash, probe(submitted));
		tracker.arrived(&bench, 0, hash, submitted + Duration::from_secs(1));
		tracker.back_at[1] = Some(submitted + Duration::from_secs(30));

		tracker.settle(&bench, &pool, submitted + DEADLINE);
		assert_eq!(bench.metrics.violations(), 0);
		assert!(tracker.owed[1].contains(&hash));

		tracker.arrived(&bench, 1, hash, submitted + Duration::from_secs(70));
		assert!(tracker.owed[1].is_empty());
		assert_eq!(tracker.outcomes.len(), 1);
	}

	#[test]
	fn final_verdict_tells_a_silent_subscription_from_a_missing_statement() {
		let (bench, pool) = (bench(2), pool());
		let mut tracker = tracker();
		let submitted = Instant::now();
		let (ok, unreported, lost, owed, undelivered) =
			([1; 32], [2; 32], [3; 32], [4; 32], [5; 32]);
		for hash in [ok, unreported, lost, owed, undelivered] {
			tracker.probes.insert(hash, Probe { settled: true, ..probe(submitted) });
		}
		for hash in [ok, lost] {
			tracker.arrived(&bench, 1, hash, submitted);
		}
		tracker.owed[1].insert(owed);

		let held = HashSet::from([ok, unreported]);
		let read_at = submitted + Duration::from_secs(1);
		let verdict = tracker.verdict(&pool, 1, read_at, &held);
		assert_eq!(verdict.ok, 2);
		assert_eq!(verdict.unreported, [&unreported]);
		assert_eq!(verdict.lost, [&lost]);
		assert_eq!(verdict.owed, 1);
		assert_eq!(verdict.undelivered, [&undelivered]);
		// Node 2 is no replica of the topic.
		assert_eq!(tracker.verdict(&pool, 2, read_at, &held).ok, 0);
	}

	#[test]
	fn probe_reported_after_the_read_began_is_not_lost() {
		let (bench, pool) = (bench(2), pool());
		let mut tracker = tracker();
		let (hash, submitted) = ([1; 32], Instant::now());
		tracker.probes.insert(hash, Probe { settled: true, ..probe(submitted) });
		let read_at = submitted + Duration::from_secs(90);
		tracker.arrived(&bench, 1, hash, read_at + Duration::from_secs(1));

		let verdict = tracker.verdict(&pool, 1, read_at, &HashSet::new());
		assert_eq!(verdict.ok, 1);
		assert!(verdict.lost.is_empty());
		assert!(verdict.undelivered.is_empty());
	}

	#[test]
	fn probe_missing_on_an_online_replica_is_a_violation() {
		let (bench, pool) = (bench(2), pool());
		let mut tracker = tracker();
		let (hash, submitted) = ([1; 32], Instant::now());
		tracker.probes.insert(hash, probe(submitted));
		tracker.arrived(&bench, 0, hash, submitted + Duration::from_secs(1));

		// One second before the deadline the probe is still open.
		tracker.settle(&bench, &pool, submitted + Duration::from_secs(59));
		assert!(!tracker.probes[&hash].settled);
		assert_eq!(bench.metrics.deliveries_checked(), 0);

		tracker.settle(&bench, &pool, submitted + DEADLINE);
		assert!(tracker.probes[&hash].settled);
		assert_eq!(bench.metrics.count(Check::DeliveryViolation), 1);
		assert_eq!(bench.metrics.violations(), 1);
		assert!(tracker.owed[1].is_empty());
		let [outcome] = &tracker.outcomes[..] else { panic!("one probe settled") };
		assert_eq!((outcome.first, outcome.all), (Some(1.0), None));
	}

	#[test]
	fn probe_missing_on_an_online_and_an_offline_replica_is_a_violation() {
		let (bench, pool) = (bench(2), pool());
		let mut tracker = tracker();
		let (hash, submitted) = ([1; 32], Instant::now());
		tracker.probes.insert(hash, probe(submitted));
		tracker.went_offline(1);

		tracker.settle(&bench, &pool, submitted + DEADLINE);
		assert_eq!(bench.metrics.count(Check::DeliveryViolation), 1);
		assert!(tracker.owed[0].is_empty());
		assert!(tracker.owed[1].contains(&hash));
	}

	#[test]
	fn replica_that_returned_before_the_write_is_not_excused() {
		let (bench, pool) = (bench(2), pool());
		let mut tracker = tracker();
		let now = Instant::now();
		tracker.went_offline(1);
		tracker.back_online(&bench, 1, now, &HashSet::new());
		let (hash, submitted) = ([1; 32], now + Duration::from_secs(10));
		tracker.probes.insert(hash, probe(submitted));
		tracker.arrived(&bench, 0, hash, submitted + Duration::from_secs(1));

		tracker.settle(&bench, &pool, submitted + DEADLINE);
		assert_eq!(bench.metrics.count(Check::DeliveryViolation), 1);
		assert!(tracker.owed[1].is_empty());
	}

	#[test]
	fn probe_that_completes_past_its_deadline_is_not_in_time() {
		let (bench, pool) = (bench(2), pool());
		let mut tracker = tracker();
		let (hash, submitted) = ([1; 32], Instant::now());
		tracker.probes.insert(hash, probe(submitted));
		tracker.arrived(&bench, 0, hash, submitted + Duration::from_secs(1));
		// The last replica reports between the deadline and the next settling.
		tracker.arrived(&bench, 1, hash, submitted + DEADLINE + Duration::from_millis(500));
		assert!(!tracker.probes[&hash].settled);

		tracker.settle(&bench, &pool, submitted + DEADLINE + Duration::from_secs(1));
		assert_eq!(bench.metrics.count(Check::DeliveryOk), 0);
		assert_eq!(bench.metrics.count(Check::DeliveryViolation), 1);
		assert!(tracker.owed[1].is_empty());
	}

	#[test]
	fn probe_that_completes_at_its_deadline_is_in_time() {
		let bench = bench(2);
		let mut tracker = tracker();
		let (hash, submitted) = ([1; 32], Instant::now());
		tracker.probes.insert(hash, probe(submitted));
		tracker.arrived(&bench, 0, hash, submitted + Duration::from_secs(1));
		tracker.arrived(&bench, 1, hash, submitted + DEADLINE);
		assert_eq!(bench.metrics.count(Check::DeliveryOk), 1);
	}

	#[test]
	fn outage_excuses_a_probe_and_the_return_starts_its_catch_up() {
		let (bench, pool) = (bench(2), pool());
		let mut tracker = tracker();
		tracker.went_offline(1);
		let (hash, submitted) = ([1; 32], Instant::now());
		tracker.probes.insert(hash, probe(submitted));
		tracker.arrived(&bench, 0, hash, submitted + Duration::from_secs(1));
		let back = submitted + Duration::from_secs(30);
		tracker.back_online(&bench, 1, back, &HashSet::new());

		tracker.settle(&bench, &pool, submitted + DEADLINE);
		assert_eq!(bench.metrics.count(Check::DeliveryExcused), 1);
		assert_eq!(bench.metrics.violations(), 0);
		assert!(tracker.owed[1].contains(&hash));
		let report = tracker.catch_up_report(back + Duration::from_secs(40));
		assert!(report.contains("node1: back after"), "{report}");
		assert!(report.contains("1 of 1 probes still missing 40.0s after its return"), "{report}");

		tracker.arrived(&bench, 1, hash, back + Duration::from_secs(45));
		let report = tracker.catch_up_report(back + Duration::from_secs(50));
		assert!(report.contains("caught up on 1 probes 45.0s after its return"), "{report}");
	}

	#[test]
	fn probe_that_a_broken_subscription_hid_is_unobserved() {
		let (bench, pool) = (bench(2), pool());
		let mut tracker = tracker();
		let submitted = Instant::now();
		let (hidden, missed) = ([1; 32], [2; 32]);
		tracker.probes.insert(hidden, probe(submitted));
		tracker.arrived(&bench, 0, hidden, submitted + Duration::from_secs(1));
		tracker.went_blind(1);
		tracker.replayed(&bench, 1, submitted + Duration::from_secs(90), &HashSet::new());
		// Written after the bench saw the node again.
		let later = submitted + Duration::from_secs(100);
		tracker.probes.insert(missed, probe(later));
		tracker.arrived(&bench, 0, missed, later + Duration::from_secs(1));

		tracker.settle(&bench, &pool, submitted + DEADLINE);
		assert_eq!(bench.metrics.count(Check::DeliveryUnobserved), 1);
		assert_eq!(bench.metrics.violations(), 0);
		assert!(tracker.owed[1].is_empty());
		assert!(tracker.catch_up[1].is_none());

		tracker.settle(&bench, &pool, later + DEADLINE);
		assert_eq!(bench.metrics.count(Check::DeliveryViolation), 1);
		assert_eq!(bench.metrics.deliveries_checked(), 2);
	}

	#[test]
	fn replica_that_is_still_offline_is_reported() {
		let mut tracker = tracker();
		tracker.went_offline(1);
		tracker.owed[1].insert([1; 32]);
		let report = tracker.catch_up_report(Instant::now() + Duration::from_secs(5));
		assert!(report.contains("node1: offline for"), "{report}");
		assert!(report.contains("and not back, 1 probes missing"), "{report}");
	}

	#[test]
	fn returned_node_must_hold_the_probes_it_had_stored() {
		let bench = bench(2);
		let mut tracker = tracker();
		let submitted = Instant::now();
		let (kept, lost, never_stored) = ([1; 32], [2; 32], [3; 32]);
		for hash in [kept, lost, never_stored] {
			tracker.probes.insert(hash, probe(submitted));
		}
		for hash in [kept, lost] {
			tracker.arrived(&bench, 1, hash, submitted + Duration::from_secs(1));
		}
		tracker.went_offline(1);

		tracker.back_online(&bench, 1, submitted + Duration::from_secs(20), &HashSet::from([kept]));
		assert_eq!(bench.metrics.count(Check::RestartOk), 1);
		assert_eq!(bench.metrics.count(Check::RestartViolation), 1);
		assert_eq!(bench.metrics.violations(), 1);
		assert!(tracker.offline_since[1].is_none());
	}

	#[test]
	fn pool_places_each_topic_on_its_closest_nodes() {
		let mut bench = bench(1);
		bench.dht_keys = vec![[0x00; 32], [0x40; 32], [0x80; 32], [0xc0; 32]];
		let pool = Pool::new(&bench, MAX_ANY_TOPICS * 5);
		for (idx, topic) in pool.topics.iter().enumerate() {
			let order = by_distance(&bench.dht_keys, topic);
			assert_eq!(pool.replicas[idx], order[..1]);
			assert_eq!(pool.entries[idx], order[1..]);
		}
		for node in 0..4 {
			let topics = pool.replicas.iter().filter(|replicas| replicas[0] == node).count();
			assert_eq!(pool.filters[node].len(), topics.div_ceil(MAX_ANY_TOPICS));
			let named: usize = pool.filters[node]
				.iter()
				.map(|filter| match filter {
					TopicFilter::MatchAny(topics) => topics.len(),
					_ => panic!("the pool builds only any-of filters"),
				})
				.sum();
			assert_eq!(named, topics);
		}
		// With five times the filter size in topics, some node needs a second filter.
		assert!(pool.filters.iter().any(|filters| filters.len() > 1));
		assert_eq!(pool.watched().count(), pool.filters.iter().filter(|f| !f.is_empty()).count());
	}

	#[test]
	fn report_orders_the_steps_and_puts_idle_last() {
		let schedule = Schedule(vec![Step { rate: 5, secs: 60 }, Step { rate: 9, secs: 60 }]);
		let outcome = |step, all| Outcome { step, first: Some(0.5), all };
		let outcomes =
			[outcome(None, Some(1.0)), outcome(Some(1), None), outcome(Some(0), Some(2.0))];
		let lines = lines(&schedule, &outcomes);
		assert!(lines[0].starts_with("  1:5/s: 1 probes, 1 on all replicas in time"));
		assert!(lines[1].starts_with("  2:9/s: 1 probes, 0 on all replicas in time"));
		assert!(lines[2].starts_with("  idle: 1 probes, 1 on all replicas in time"));
	}

	#[test]
	fn quantile_picks_the_nearest_rank() {
		assert_eq!(quantile(&[], 0.5), "-");
		assert_eq!(quantile(&[1.0, 2.0, 3.0], 0.5), "2.00s");
		assert_eq!(quantile(&[1.0, 2.0, 3.0], 1.0), "3.00s");
	}
}
