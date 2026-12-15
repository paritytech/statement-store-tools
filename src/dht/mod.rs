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

//! A v2 DHT statement network under a stepped statement load from many accounts, with probes that
//! time how long a statement takes to reach its K XOR-closest nodes and check that it stays there.

pub mod load;
pub mod metrics;
pub mod node;
pub mod probes;

use anyhow::{ensure, Result};
use clap::Parser;
use load::{Schedule, Step};
use log::{info, warn};
use metrics::Check;
use sc_statement_store::test_utils::get_keypair;
use sp_core::{blake2_256, sr25519};
use sp_statement_store::Statement;
use std::{
	collections::HashSet,
	net::SocketAddr,
	sync::{
		atomic::{AtomicU64, Ordering},
		Arc,
	},
	time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::{sync::Mutex, task::JoinHandle};

/// Time the nodes get to advertise their new affinity filters before the load starts.
const FILTER_SETTLE: Duration = Duration::from_secs(10);

#[derive(Parser, Debug)]
#[command(name = "statement-dht-bench")]
#[command(about = "Load a v2 DHT statement network step by step and time statement delivery")]
pub struct Args {
	/// RPC WebSocket endpoints of every statement node in the network.
	#[arg(long, value_delimiter = ',', required = true)]
	pub rpc_endpoints: Vec<String>,

	/// Replication factor (K) the nodes run with.
	#[arg(long, default_value_t = 20)]
	pub replication_factor: usize,

	/// Statement allowance count each account was provisioned with.
	#[arg(long, default_value_t = 2_000)]
	pub allowance_max_count: u64,

	/// Load accounts: `setup-allowances` indices `0..load_accounts`.
	#[arg(long, default_value_t = 10_000)]
	pub load_accounts: u32,

	/// Load steps as `statements_per_second:seconds`, run in order. The load stops after the last
	/// one. The probes go on until the end of the run.
	#[arg(long, value_delimiter = ',', required = true)]
	pub load_steps: Vec<Step>,

	/// Statement payload size in bytes.
	#[arg(long, default_value_t = 1_000)]
	pub payload_size: usize,

	/// Validity of load statements in seconds.
	#[arg(long, default_value_t = 14_400)]
	pub load_expiry_secs: u64,

	/// Upper bound on load submissions awaiting a reply.
	#[arg(long, default_value_t = 4_096)]
	pub max_in_flight: usize,

	/// Probe accounts, the indices right after the load accounts.
	#[arg(long, default_value_t = 600)]
	pub probe_accounts: u32,

	/// Milliseconds between probes.
	#[arg(long, default_value_t = 200)]
	pub probe_interval_ms: u64,

	/// Topics the probes rotate over. Every node subscribes to those it is a replica of.
	#[arg(long, default_value_t = 200)]
	pub probe_topics: usize,

	/// Validity of probes in seconds.
	#[arg(long, default_value_t = 14_400)]
	pub probe_expiry_secs: u64,

	/// Seconds within which a probe must reach all K replicas.
	#[arg(long, default_value_t = 60)]
	pub probe_deadline_secs: u64,

	/// Run length in seconds: the load steps, then probes alone.
	#[arg(long, default_value_t = 6_000)]
	pub duration_secs: u64,

	/// Prometheus exposition address.
	#[arg(long, default_value = "0.0.0.0:9615")]
	pub metrics_addr: SocketAddr,
}

impl Args {
	fn validate(&self) -> Result<()> {
		let nodes = self.rpc_endpoints.len();
		ensure!(
			nodes > self.replication_factor,
			"{nodes} endpoints leave no non-replica to write probes through with K={}",
			self.replication_factor
		);
		ensure!(
			self.load_accounts > 0 && self.probe_accounts > 0,
			"the load and the probes need accounts"
		);
		ensure!(
			self.load_accounts.checked_add(self.probe_accounts).is_some(),
			"{} load and {} probe accounts are more than the account index holds",
			self.load_accounts,
			self.probe_accounts
		);
		ensure!(
			self.probe_topics > 0 && self.probe_interval_ms > 0,
			"the probes need topics and an interval"
		);
		// With no slot in flight the load sends nothing, and the probes would still pass.
		ensure!(
			self.max_in_flight > 0 && self.replication_factor > 0 && self.probe_deadline_secs > 0,
			"the in-flight bound, the replication factor and the probe deadline must be above zero"
		);
		let schedule = Schedule(self.load_steps.clone());
		ensure!(
			schedule.secs() <= self.duration_secs,
			"the load steps last {}s, longer than the {}s run",
			schedule.secs(),
			self.duration_secs
		);
		// Nothing may expire during the run: a node reaps at most 10,000 expired statements per
		// 31 s, far slower than this load adds new ones.
		ensure!(
			self.load_expiry_secs > self.duration_secs,
			"load statements expire after {}s, within the {}s run",
			self.load_expiry_secs,
			self.duration_secs
		);
		ensure!(
			self.probe_expiry_secs > self.duration_secs + self.probe_deadline_secs,
			"probes expire after {}s, before the final check",
			self.probe_expiry_secs
		);
		// Nothing may be evicted: a node holds K/N of an account's load, but all of a probe
		// account's probes, as such an account can end up writing to a single topic, e.g. when the
		// topic count divides the account count.
		let load_share = self.replication_factor as f64 / nodes as f64;
		let probes = self.duration_secs * 1_000 / self.probe_interval_ms;
		for (class, statements, accounts, share) in [
			("load", schedule.total(), self.load_accounts, load_share),
			("probe", probes, self.probe_accounts, 1.0),
		] {
			let per_node = (statements as f64 / accounts as f64 * share).ceil() as u64;
			ensure!(
				per_node < self.allowance_max_count,
				"each {class} account would hold {per_node} statements per node, allowance {}",
				self.allowance_max_count
			);
		}
		Ok(())
	}
}

/// State every task reads: the nodes, the signing keys of every account and the metrics.
pub struct Bench {
	pub nodes: Vec<node::Node>,
	pub dht_keys: Vec<[u8; 32]>,
	pub accounts: Vec<sr25519::Pair>,
	pub metrics: metrics::Metrics,
	pub replication_factor: usize,
	pub run_id: u64,
}

/// A signed statement on `topic`, valid for `validity`, filled with `size` bytes. The expiry time,
/// then `seq`, order the account's statements: the lowest one is evicted first once its allowance
/// is reached.
pub fn build_statement(
	key: &sr25519::Pair,
	topic: [u8; 32],
	validity: Duration,
	seq: u32,
	size: usize,
) -> Statement {
	let mut statement = Statement::new();
	statement.set_expiry_from_parts(unix_now().saturating_add(validity.as_secs()) as u32, seq);
	statement.set_topic(0, topic.into());
	statement.set_plain_data(vec![0u8; size]);
	statement.sign_sr25519_private(key);
	statement
}

pub fn topic(run_id: u64, class: &str, n: u64) -> [u8; 32] {
	blake2_256(format!("statement-dht-{run_id}-{class}-{n}").as_bytes())
}

fn unix_now() -> u64 {
	SystemTime::now()
		.duration_since(UNIX_EPOCH)
		.expect("system clock after 1970; qed")
		.as_secs()
}

/// Stop `task` and wait until it is gone. A task that panicked fails the run.
async fn stop(task: JoinHandle<()>) -> Result<()> {
	task.abort();
	match task.await {
		Err(e) if e.is_panic() => Err(e.into()),
		_ => Ok(()),
	}
}

pub async fn run(args: Args) -> Result<()> {
	args.validate()?;
	let nodes =
		futures::future::try_join_all(args.rpc_endpoints.iter().map(|e| node::Node::connect(e)))
			.await?;
	let dht_keys: Vec<[u8; 32]> = nodes.iter().map(|node| node.dht_key).collect();
	ensure!(
		dht_keys.iter().collect::<HashSet<_>>().len() == nodes.len(),
		"two endpoints lead to the same node"
	);

	let probe_start = args.load_accounts;
	let total = probe_start + args.probe_accounts;
	info!("Deriving {total} account keys");
	let accounts: Vec<sr25519::Pair> =
		tokio::task::spawn_blocking(move || (0..total).map(get_keypair).collect()).await?;

	let run_id = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos() as u64;
	let bench = Arc::new(Bench {
		nodes,
		dht_keys,
		accounts,
		metrics: metrics::Metrics::new()?,
		replication_factor: args.replication_factor,
		run_id,
	});
	let schedule = Schedule(args.load_steps.clone());
	let deadline = Duration::from_secs(args.probe_deadline_secs);

	let metrics_task = {
		let bench = bench.clone();
		let addr = args.metrics_addr;
		tokio::spawn(async move {
			if let Err(e) = bench.metrics.serve(addr).await {
				warn!("{e}");
			}
		})
	};

	// Subscribe while the stores are empty: each subscription makes the node's peers replay their
	// stores to it.
	let pool = Arc::new(probes::Pool::new(&bench, args.probe_topics));
	let tracker = Arc::new(Mutex::new(probes::Tracker::new(
		bench.nodes.iter().map(|node| node.endpoint.clone()).collect(),
		schedule.clone(),
		deadline,
	)));
	let subscriptions = futures::future::try_join_all(
		pool.watched().map(|node| probes::subscribe(&bench, &pool, node)),
	)
	.await?;
	let watchers: Vec<_> = pool
		.watched()
		.zip(subscriptions)
		.map(|(node, subscriptions)| {
			tokio::spawn(probes::watch(
				bench.clone(),
				pool.clone(),
				tracker.clone(),
				node,
				subscriptions,
			))
		})
		.collect();
	// A port that is taken fails at once, long before the subscriptions are open.
	ensure!(
		!metrics_task.is_finished(),
		"the metrics server on {} did not start, see the warning above",
		args.metrics_addr
	);
	info!(
		"Run {run_id}: {} nodes, K={}, probes subscribed on {} nodes; load steps {} of {} B from \
		 {} accounts, then probes alone until {}s",
		bench.nodes.len(),
		args.replication_factor,
		pool.watched().count(),
		schedule
			.0
			.iter()
			.map(|s| format!("{}/s×{}s", s.rate, s.secs))
			.collect::<Vec<_>>()
			.join(", "),
		args.payload_size,
		args.load_accounts,
		args.duration_secs
	);
	tokio::time::sleep(FILTER_SETTLE).await;

	let started = Instant::now();
	let accepted: Arc<Vec<AtomicU64>> =
		Arc::new(schedule.0.iter().map(|_| AtomicU64::new(0)).collect());
	let writers = [
		tokio::spawn(load::run(
			bench.clone(),
			load::Load {
				accounts: 0..args.load_accounts as usize,
				schedule: schedule.clone(),
				size: args.payload_size,
				validity: Duration::from_secs(args.load_expiry_secs),
				max_in_flight: args.max_in_flight,
				accepted: accepted.clone(),
			},
			started,
		)),
		tokio::spawn(probes::submit(
			bench.clone(),
			pool.clone(),
			tracker.clone(),
			probes::Probes {
				accounts: probe_start as usize..total as usize,
				interval: Duration::from_millis(args.probe_interval_ms),
				size: args.payload_size,
				validity: Duration::from_secs(args.probe_expiry_secs),
			},
			schedule.clone(),
			started,
		)),
	];
	// Settling outlives the writes by one deadline, so the last probes get the same deadline.
	let settle = tokio::spawn(probes::settle(bench.clone(), pool.clone(), tracker.clone()));

	let interrupted = tokio::select! {
		_ = tokio::time::sleep(Duration::from_secs(args.duration_secs)) => false,
		_ = tokio::signal::ctrl_c() => {
			info!("Interrupted");
			true
		},
	};
	for writer in writers {
		stop(writer).await?;
	}
	tokio::time::sleep(deadline).await;
	stop(settle).await?;
	tracker.lock().await.settle(&bench, &pool, Instant::now());
	let final_read = probes::final_check(&bench, &pool, &tracker).await;
	let (report, catch_up) = {
		let tracker = tracker.lock().await;
		(tracker.report(), tracker.catch_up_report(Instant::now()))
	};
	for watcher in watchers {
		stop(watcher).await?;
	}
	metrics_task.abort();
	warn!(
		"Probe subscriptions closed: every watched node's affinity filter changes, so its peers \
		 replay their stores to it"
	);

	info!("Run {run_id} load by step:\n{}", load::report(&schedule, &accepted));
	info!("Run {run_id} probe delivery by load step:\n{report}");
	if !catch_up.is_empty() {
		info!("Run {run_id} restarted replicas:\n{catch_up}");
	}
	info!("Run {run_id} totals:\n{}", bench.metrics.summary()?);
	let violations = bench.metrics.violations();
	ensure!(violations == 0, "run {run_id} ended with {violations} violations");
	ensure!(final_read, "run {run_id}: the final check could not read every watched node");
	ensure!(bench.metrics.deliveries_checked() > 0, "run {run_id} checked no probe delivery");
	let owed = match bench.metrics.count(Check::FinalCatchingUp) {
		0 => String::new(),
		owed => format!(", {owed} probes still owed by replicas that were offline"),
	};
	let unobserved = match bench.metrics.count(Check::DeliveryUnobserved) {
		0 => String::new(),
		unobserved => format!(", {unobserved} probes unobserved behind a broken subscription"),
	};
	let notes = owed + &unobserved;
	if interrupted {
		info!("Run {run_id} was interrupted before its end, without violations so far{notes}");
		return Ok(());
	}
	// Probes that pass while the nodes take no load say nothing about delivery under that load.
	for (idx, step) in schedule.0.iter().enumerate() {
		ensure!(
			step.rate == 0 || step.secs == 0 || accepted[idx].load(Ordering::Relaxed) > 0,
			"run {run_id}: the nodes accepted no statement of load step {}",
			schedule.label(Some(idx))
		);
	}
	info!("Run {run_id} ended without violations{notes}");
	Ok(())
}

#[cfg(test)]
mod tests {
	use super::*;

	/// The README run: 80 nodes, K = 20 and the default accounts.
	fn args(extra: &[&str]) -> Args {
		let endpoints = (0..80).map(|n| format!("ws://node{n}:9944")).collect::<Vec<_>>().join(",");
		let base = [
			"statement-dht-bench",
			"--rpc-endpoints",
			&endpoints,
			"--load-steps",
			"2500:600,5000:600,10000:600,15000:1980,2500:300",
		];
		Args::parse_from(base.iter().chain(extra))
	}

	#[test]
	fn readme_run_is_valid() {
		args(&[]).validate().unwrap();
	}

	#[test]
	fn run_without_a_non_replica_is_refused() {
		assert!(args(&["--replication-factor", "80"]).validate().is_err());
	}

	#[test]
	fn steps_longer_than_the_run_are_refused() {
		assert!(args(&["--duration-secs", "4079"]).validate().is_err());
		args(&["--duration-secs", "4080"]).validate().unwrap();
	}

	#[test]
	fn statements_that_expire_within_the_run_are_refused() {
		assert!(args(&["--load-expiry-secs", "6000"]).validate().is_err());
		assert!(args(&["--probe-expiry-secs", "6060"]).validate().is_err());
	}

	#[test]
	fn allowance_at_the_per_node_share_is_refused() {
		// Each load account writes 4095 statements, and a node holds 20 of 80 of them.
		assert!(args(&["--allowance-max-count", "1024"]).validate().is_err());
		args(&["--allowance-max-count", "1025"]).validate().unwrap();
		// A node holds all 50 probes of a probe account.
		assert!(args(&["--load-accounts", "1000000", "--allowance-max-count", "50"])
			.validate()
			.is_err());
	}

	#[test]
	fn zero_bounds_are_refused() {
		for flag in [
			"--max-in-flight",
			"--replication-factor",
			"--probe-deadline-secs",
			"--load-accounts",
			"--probe-accounts",
			"--probe-topics",
			"--probe-interval-ms",
		] {
			assert!(args(&[flag, "0"]).validate().is_err(), "{flag}");
		}
	}

	#[test]
	fn accounts_beyond_the_index_are_refused() {
		assert!(args(&["--load-accounts", "4294967295"]).validate().is_err());
	}
}
