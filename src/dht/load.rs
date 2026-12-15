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

//! The stepped statement load: the accounts submit in turn, round-robin over the nodes, each
//! statement on a fresh topic and without a channel. The rate follows the configured steps and
//! drops to zero after the last one.

use super::{build_statement, node::status, topic, Bench};
use anyhow::{anyhow, Context};
use std::{
	ops::Range,
	str::FromStr,
	sync::{
		atomic::{AtomicU64, Ordering},
		Arc,
	},
	time::{Duration, Instant},
};
use tokio::sync::Semaphore;

/// How often the load tops up the statements due so far.
const PACE: Duration = Duration::from_millis(10);
/// How far the load may fall behind before it skips statements.
const MAX_LAG: Duration = Duration::from_secs(1);

/// A load step: `rate` statements per second across all accounts for `secs` seconds.
#[derive(Clone, Debug)]
pub struct Step {
	pub rate: u32,
	pub secs: u64,
}

impl FromStr for Step {
	type Err = anyhow::Error;

	/// Parse `rate:secs`.
	fn from_str(s: &str) -> anyhow::Result<Self> {
		let (rate, secs) =
			s.split_once(':').ok_or_else(|| anyhow!("load step {s:?} is not rate:secs"))?;
		Ok(Self {
			rate: rate.parse().with_context(|| format!("load step {s:?}: bad rate"))?,
			secs: secs.parse().with_context(|| format!("load step {s:?}: bad seconds"))?,
		})
	}
}

#[derive(Clone, Debug)]
pub struct Schedule(pub Vec<Step>);

impl Schedule {
	/// The index of the step `elapsed` into the load, `None` after the last step.
	pub fn step_at(&self, elapsed: Duration) -> Option<usize> {
		let mut end = Duration::ZERO;
		self.0.iter().position(|step| {
			end += Duration::from_secs(step.secs);
			elapsed < end
		})
	}

	/// How reports name a step: its number and rate, or `idle` after the load.
	pub fn label(&self, step: Option<usize>) -> String {
		match step {
			Some(idx) => format!("{}:{}/s", idx + 1, self.0[idx].rate),
			None => "idle".to_string(),
		}
	}

	/// Statements due `elapsed` into the load.
	pub fn due_at(&self, elapsed: Duration) -> u64 {
		let mut left = elapsed.as_secs_f64();
		let mut due = 0.0;
		for step in &self.0 {
			let secs = left.min(step.secs as f64);
			due += secs * step.rate as f64;
			left -= secs;
		}
		due as u64
	}

	pub fn total(&self) -> u64 {
		self.0.iter().map(|step| step.rate as u64 * step.secs).sum()
	}

	pub fn secs(&self) -> u64 {
		self.0.iter().map(|step| step.secs).sum()
	}
}

pub struct Load {
	pub accounts: Range<usize>,
	pub schedule: Schedule,
	pub size: usize,
	pub validity: Duration,
	pub max_in_flight: usize,
	/// Per step, the statements that a node answered with `new`.
	pub accepted: Arc<Vec<AtomicU64>>,
}

/// The load that the nodes accepted against the plan, one line per step. A step label names the
/// configured rate, and this line tells what rate the nodes took.
pub fn report(schedule: &Schedule, accepted: &[AtomicU64]) -> String {
	schedule
		.0
		.iter()
		.zip(accepted)
		.enumerate()
		.map(|(idx, (step, accepted))| {
			let (accepted, planned) =
				(accepted.load(Ordering::Relaxed), step.rate as u64 * step.secs);
			format!(
				"  {}: {accepted} accepted of {planned} planned ({:.1}%), {:.0}/s",
				schedule.label(Some(idx)),
				accepted as f64 * 100.0 / planned.max(1) as f64,
				accepted as f64 / step.secs.max(1) as f64,
			)
		})
		.collect::<Vec<_>>()
		.join("\n")
}

pub async fn run(bench: Arc<Bench>, load: Load, started: Instant) {
	let in_flight = Arc::new(Semaphore::new(load.max_in_flight));
	let mut ticker = tokio::time::interval(PACE);
	let mut sent = 0u64;
	loop {
		ticker.tick().await;
		let elapsed = started.elapsed();
		let due = load.schedule.due_at(elapsed);
		let last_second = due - load.schedule.due_at(elapsed.saturating_sub(MAX_LAG));
		let (resume, skipped) = resume_from(sent, due, last_second);
		bench.metrics.load_skipped(skipped);
		sent = resume;
		while sent < due {
			let permit = in_flight
				.clone()
				.acquire_owned()
				.await
				.expect("the semaphore is never closed; qed");
			let n = sent;
			sent += 1;
			let bench = bench.clone();
			let account = load.accounts.start + (n % load.accounts.len() as u64) as usize;
			let (size, validity) = (load.size, load.validity);
			let (step, accepted) = (load.schedule.step_at(elapsed), load.accepted.clone());
			tokio::spawn(async move {
				let topic = topic(bench.run_id, "load", n);
				let statement =
					build_statement(&bench.accounts[account], topic, validity, n as u32, size);
				let node = &bench.nodes[(n % bench.nodes.len() as u64) as usize];
				let result = node.submit(&statement).await;
				bench.metrics.submit("load", &result);
				if let (Some(step), Ok(reply)) = (step, &result) {
					if status(reply) == "new" {
						accepted[step].fetch_add(1, Ordering::Relaxed);
					}
				}
				drop(permit);
			});
		}
	}
}

/// Where to resume from `sent` when `due` statements are due: a backlog beyond `max_backlog`, the
/// load of the last second, is skipped instead of burst out, so a catch-up burst never exceeds
/// one second of load. Returns the resume point and the number skipped.
fn resume_from(sent: u64, due: u64, max_backlog: u64) -> (u64, u64) {
	let skipped = due.saturating_sub(sent).saturating_sub(max_backlog);
	(sent + skipped, skipped)
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn report_shows_the_rate_that_the_nodes_took() {
		let schedule = Schedule(vec![Step { rate: 100, secs: 10 }, Step { rate: 200, secs: 10 }]);
		let accepted = [AtomicU64::new(1000), AtomicU64::new(500)];
		assert_eq!(
			report(&schedule, &accepted),
			"  1:100/s: 1000 accepted of 1000 planned (100.0%), 100/s\n  2:200/s: 500 accepted \
			 of 2000 planned (25.0%), 50/s"
		);
	}

	fn schedule() -> Schedule {
		Schedule(vec![Step { rate: 100, secs: 10 }, Step { rate: 20, secs: 5 }])
	}

	#[test]
	fn step_parses_rate_and_seconds() {
		let step: Step = "2500:600".parse().unwrap();
		assert_eq!((step.rate, step.secs), (2500, 600));
		assert!("2500".parse::<Step>().is_err());
		assert!("fast:600".parse::<Step>().is_err());
	}

	#[test]
	fn schedule_follows_its_steps() {
		let schedule = schedule();
		assert_eq!(schedule.total(), 1_100);
		assert_eq!(schedule.secs(), 15);
		assert_eq!(schedule.step_at(Duration::from_secs(9)), Some(0));
		assert_eq!(schedule.step_at(Duration::from_secs(10)), Some(1));
		assert_eq!(schedule.step_at(Duration::from_secs(15)), None);
		assert_eq!(schedule.due_at(Duration::from_millis(500)), 50);
		assert_eq!(schedule.due_at(Duration::from_secs(12)), 1_040);
		assert_eq!(schedule.due_at(Duration::from_secs(60)), 1_100);
		assert_eq!(schedule.label(Some(1)), "2:20/s");
		assert_eq!(schedule.label(None), "idle");
	}

	#[test]
	fn backlog_within_the_last_second_is_kept() {
		assert_eq!(resume_from(900, 1_000, 100), (900, 0));
		assert_eq!(resume_from(1_000, 1_000, 0), (1_000, 0));
	}

	#[test]
	fn backlog_beyond_the_last_second_is_skipped() {
		assert_eq!(resume_from(700, 1_000, 100), (900, 200));
	}

	#[test]
	fn step_down_keeps_the_last_second_of_both_steps() {
		let schedule = schedule();
		let elapsed = Duration::from_millis(10_500);
		let due = schedule.due_at(elapsed);
		let last_second = due - schedule.due_at(elapsed.saturating_sub(MAX_LAG));
		assert_eq!(last_second, 60);
		assert_eq!(resume_from(due - 60, due, last_second), (due - 60, 0));
	}

	#[test]
	fn end_of_the_load_skips_nothing() {
		// The last tick of the last step leaves a few statements unsent. They are still inside
		// the last second when the next tick comes, after the load.
		let schedule = schedule();
		let elapsed = Duration::from_millis(15_005);
		let due = schedule.due_at(elapsed);
		let last_second = due - schedule.due_at(elapsed.saturating_sub(MAX_LAG));
		assert_eq!(resume_from(due - 1, due, last_second), (due - 1, 0));
	}
}
