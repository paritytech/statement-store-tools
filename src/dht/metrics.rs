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

//! Prometheus metrics of `statement-dht-bench`.

use super::node::{status, SubmitError};
use anyhow::Result;
use serde_json::Value;
use std::{
	net::SocketAddr,
	sync::atomic::{AtomicU64, Ordering},
	time::Duration,
};
use substrate_prometheus_endpoint::{
	prometheus::{Encoder, TextEncoder},
	register, Counter, CounterVec, HistogramOpts, HistogramVec, Opts, Registry, U64,
};

const LATENCY_BUCKETS: [f64; 12] =
	[0.1, 0.25, 0.5, 1.0, 1.5, 2.0, 3.0, 5.0, 10.0, 20.0, 30.0, 60.0];

/// The result of one probe check.
#[derive(Clone, Copy, Debug)]
pub enum Check {
	DeliveryOk,
	DeliveryExcused,
	DeliveryUnobserved,
	DeliveryViolation,
	RestartOk,
	RestartViolation,
	FinalOk,
	FinalLost,
	FinalCatchingUp,
	FinalUnreported,
	FinalUndelivered,
}

impl Check {
	/// The `check` and `result` labels of its series.
	fn labels(self) -> [&'static str; 2] {
		match self {
			Self::DeliveryOk => ["delivery", "ok"],
			Self::DeliveryExcused => ["delivery", "excused"],
			Self::DeliveryUnobserved => ["delivery", "unobserved"],
			Self::DeliveryViolation => ["delivery", "violation"],
			Self::RestartOk => ["restart", "ok"],
			Self::RestartViolation => ["restart", "violation"],
			Self::FinalOk => ["final", "ok"],
			Self::FinalLost => ["final", "lost"],
			Self::FinalCatchingUp => ["final", "catching_up"],
			Self::FinalUnreported => ["final", "unreported"],
			Self::FinalUndelivered => ["final", "undelivered"],
		}
	}

	/// Whether it fails the run.
	fn fails(self) -> bool {
		match self {
			Self::DeliveryViolation |
			Self::RestartViolation |
			Self::FinalLost |
			Self::FinalUndelivered => true,
			Self::DeliveryOk |
			Self::DeliveryExcused |
			Self::DeliveryUnobserved |
			Self::RestartOk |
			Self::FinalOk |
			Self::FinalCatchingUp |
			Self::FinalUnreported => false,
		}
	}
}

pub struct Metrics {
	registry: Registry,
	submit: CounterVec<U64>,
	load_skipped: Counter<U64>,
	checks: CounterVec<U64>,
	resubscriptions: Counter<U64>,
	first_replica_seconds: HistogramVec,
	all_replicas_seconds: HistogramVec,
	/// Submissions that a node answered with anything but `new` or `known`, whatever the status
	/// is called.
	refused: AtomicU64,
	/// Probe checks that ended with a result that fails the run.
	failed: AtomicU64,
}

fn counter_vec(
	registry: &Registry,
	name: &str,
	help: &str,
	labels: &[&str],
) -> Result<CounterVec<U64>> {
	Ok(register(CounterVec::new(Opts::new(name, help), labels)?, registry)?)
}

fn latency(registry: &Registry, name: &str, help: &str) -> Result<HistogramVec> {
	Ok(register(
		HistogramVec::new(
			HistogramOpts::new(name, help).buckets(LATENCY_BUCKETS.to_vec()),
			&["step"],
		)?,
		registry,
	)?)
}

impl Metrics {
	pub fn new() -> Result<Self> {
		let registry = Registry::new();
		Ok(Self {
			submit: counter_vec(
				&registry,
				"statement_dht_submit_total",
				"Statements submitted, by traffic class and node reply.",
				&["class", "result"],
			)?,
			load_skipped: register(
				Counter::new(
					"statement_dht_load_skipped_total",
					"Load statements skipped because the bench fell more than a second behind.",
				)?,
				&registry,
			)?,
			checks: counter_vec(
				&registry,
				"statement_dht_checks_total",
				"Probe checks (delivery, restart, final), by check and result.",
				&["check", "result"],
			)?,
			resubscriptions: register(
				Counter::new(
					"statement_dht_resubscriptions_total",
					"Probe subscriptions opened again after a node dropped them.",
				)?,
				&registry,
			)?,
			first_replica_seconds: latency(
				&registry,
				"statement_dht_probe_first_replica_seconds",
				"Time from a probe's submission to its storage on the first replica, by load step.",
			)?,
			all_replicas_seconds: latency(
				&registry,
				"statement_dht_probe_all_replicas_seconds",
				"Time from a probe's submission to its storage on all K replicas, by load step.",
			)?,
			refused: AtomicU64::new(0),
			failed: AtomicU64::new(0),
			registry,
		})
	}

	pub async fn serve(&self, addr: SocketAddr) -> Result<()> {
		substrate_prometheus_endpoint::init_prometheus(addr, self.registry.clone())
			.await
			.map_err(|e| anyhow::anyhow!("prometheus exposition server failed: {e}"))
	}

	pub fn submit(&self, class: &str, result: &Result<Value, SubmitError>) {
		let result = match result {
			Ok(reply) => status(reply),
			Err(SubmitError::Refused(_)) => "error",
			Err(SubmitError::Rpc(_)) => "rpc_error",
		};
		self.submit.with_label_values(&[class, result]).inc();
		// An RPC error is no refusal: writes to a node that restarts fail this way.
		if !matches!(result, "new" | "known" | "rpc_error") {
			self.refused.fetch_add(1, Ordering::Relaxed);
		}
	}

	pub fn load_skipped(&self, count: u64) {
		self.load_skipped.inc_by(count);
	}

	pub fn check(&self, check: Check, count: u64) {
		self.checks.with_label_values(&check.labels()).inc_by(count);
		if check.fails() {
			self.failed.fetch_add(count, Ordering::Relaxed);
		}
	}

	/// How many times `check` was counted.
	pub fn count(&self, check: Check) -> u64 {
		self.checks.with_label_values(&check.labels()).get()
	}

	pub fn resubscribed(&self) {
		self.resubscriptions.inc();
	}

	pub fn first_replica_latency(&self, step: &str, latency: Duration) {
		self.first_replica_seconds
			.with_label_values(&[step])
			.observe(latency.as_secs_f64());
	}

	pub fn all_replicas_latency(&self, step: &str, latency: Duration) {
		self.all_replicas_seconds
			.with_label_values(&[step])
			.observe(latency.as_secs_f64());
	}

	/// Every series but the histogram buckets, one `name{labels} value` per line.
	pub fn summary(&self) -> Result<String> {
		let mut text = Vec::new();
		TextEncoder::new().encode(&self.registry.gather(), &mut text)?;
		Ok(String::from_utf8(text)?
			.lines()
			.filter(|line| !line.starts_with('#') && !line.contains("_bucket{"))
			.collect::<Vec<_>>()
			.join("\n"))
	}

	/// Probes checked for delivery, whatever the result.
	pub fn deliveries_checked(&self) -> u64 {
		[
			Check::DeliveryOk,
			Check::DeliveryExcused,
			Check::DeliveryUnobserved,
			Check::DeliveryViolation,
		]
		.into_iter()
		.map(|check| self.count(check))
		.sum()
	}

	/// Outcomes that fail the run: a failed probe check, and a submission that a node refused.
	pub fn violations(&self) -> u64 {
		self.failed.load(Ordering::Relaxed) + self.refused.load(Ordering::Relaxed)
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use serde_json::json;

	#[test]
	fn violations_count_each_failing_outcome() {
		let metrics = Metrics::new().unwrap();
		metrics.check(Check::DeliveryViolation, 1);
		metrics.check(Check::FinalLost, 1);
		metrics.check(Check::FinalUndelivered, 1);
		metrics.submit("load", &Ok(json!({ "status": "rejected", "reason": "storeFull" })));
		metrics.submit("probe", &Ok(json!({ "status": "rejected", "reason": "trackFull" })));
		assert_eq!(metrics.violations(), 5);
		metrics.check(Check::RestartViolation, 2);
		metrics.submit("load", &Ok(json!({ "status": "invalid", "reason": "badProof" })));
		metrics.submit("load", &Ok(json!("a reply without a status")));
		metrics.submit("load", &Err(SubmitError::Refused(anyhow::anyhow!("internal error"))));
		assert_eq!(metrics.violations(), 10);
		assert_eq!(metrics.deliveries_checked(), 1);
	}

	#[test]
	fn other_outcomes_are_no_violations() {
		let metrics = Metrics::new().unwrap();
		metrics.check(Check::DeliveryOk, 1);
		metrics.check(Check::DeliveryExcused, 1);
		metrics.check(Check::DeliveryUnobserved, 1);
		metrics.check(Check::RestartOk, 1);
		metrics.check(Check::FinalOk, 1);
		metrics.check(Check::FinalCatchingUp, 1);
		metrics.check(Check::FinalUnreported, 1);
		metrics.submit("load", &Ok(json!({ "status": "new" })));
		metrics.submit("load", &Ok(json!({ "status": "known" })));
		metrics.submit("load", &Err(SubmitError::Rpc(anyhow::anyhow!("connection closed"))));
		assert_eq!(metrics.violations(), 0);
		assert_eq!(metrics.deliveries_checked(), 3);
	}
}
