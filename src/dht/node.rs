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

//! Statement nodes as the bench sees them: an RPC client and the key the DHT ranks the node by.

use anyhow::{anyhow, Context, Result};
use codec::Encode;
use jsonrpsee::{
	core::client::{ClientT, Error as ClientError, Subscription, SubscriptionClientT},
	rpc_params,
	ws_client::{WsClient, WsClientBuilder},
};
use sc_network_types::PeerId;
use serde_json::Value;
use sp_core::{blake2_256, Bytes};
use sp_statement_store::{Statement, StatementEvent, TopicFilter};
use std::{str::FromStr, sync::Arc, time::Duration};
use tokio::sync::RwLock;

/// Longest gap between two batches of a store replay before the read is abandoned.
const REPLAY_STALL: Duration = Duration::from_secs(60);

pub struct Node {
	pub endpoint: String,
	/// `blake2_256` of the node's peer id bytes, the key its DHT replica rank derives from.
	pub dht_key: [u8; 32],
	requests: RwLock<Arc<WsClient>>,
	/// Kept apart from `requests`: the node drops a subscription whose events back up behind the
	/// load's replies.
	subscriptions: RwLock<Arc<WsClient>>,
}

/// Why a submission brought no reply with a status.
#[derive(Debug)]
pub enum SubmitError {
	/// The node answered with a JSON-RPC error, as it does for an internal error of its store.
	Refused(anyhow::Error),
	/// The node did not answer, as when it restarts.
	Rpc(anyhow::Error),
}

impl std::fmt::Display for SubmitError {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		let (Self::Refused(error) | Self::Rpc(error)) = self;
		write!(f, "{error:#}")
	}
}

async fn connect(endpoint: &str) -> Result<WsClient> {
	WsClientBuilder::default()
		.max_concurrent_requests(10_000)
		.build(endpoint)
		.await
		.with_context(|| format!("failed to connect to {endpoint}"))
}

impl Node {
	pub async fn connect(endpoint: &str) -> Result<Self> {
		let client = connect(endpoint).await?;
		let peer_id: String = client
			.request("system_localPeerId", rpc_params![])
			.await
			.with_context(|| format!("system_localPeerId failed on {endpoint}"))?;
		let peer_id = PeerId::from_str(&peer_id)
			.map_err(|e| anyhow!("{endpoint} reported an invalid peer id {peer_id}: {e:?}"))?;
		Ok(Self {
			endpoint: endpoint.to_string(),
			dht_key: blake2_256(&peer_id.to_bytes()),
			requests: RwLock::new(Arc::new(client)),
			subscriptions: RwLock::new(Arc::new(connect(endpoint).await?)),
		})
	}

	/// The client of `connection`, reconnected first if it dropped, e.g. when the node restarted.
	async fn client(&self, connection: &RwLock<Arc<WsClient>>) -> Result<Arc<WsClient>> {
		let current = connection.read().await.clone();
		if current.is_connected() {
			return Ok(current);
		}
		let mut client = connection.write().await;
		if !client.is_connected() {
			*client = Arc::new(connect(&self.endpoint).await?);
		}
		Ok(client.clone())
	}

	/// Submit `statement` and return the node's reply as JSON, so that a status or a rejection
	/// reason unknown to the pinned `sp-statement-store` is still told from an RPC failure.
	pub async fn submit(&self, statement: &Statement) -> Result<Value, SubmitError> {
		// A submission fails at once while another one reconnects: queueing behind a node that
		// does not answer would hold the in-flight slots of the whole load.
		if self.requests.try_read().is_err() {
			return Err(SubmitError::Rpc(anyhow!("{} is reconnecting", self.endpoint)));
		}
		let encoded: Bytes = statement.encode().into();
		self.client(&self.requests)
			.await
			.map_err(SubmitError::Rpc)?
			.request("statement_submit", rpc_params![encoded])
			.await
			.map_err(|e| {
				let error = anyhow!("statement_submit failed on {}: {e}", self.endpoint);
				match e {
					ClientError::Call(_) => SubmitError::Refused(error),
					_ => SubmitError::Rpc(error),
				}
			})
	}

	pub async fn subscribe(&self, filter: TopicFilter) -> Result<Subscription<StatementEvent>> {
		self.client(&self.subscriptions)
			.await?
			.subscribe(
				"statement_subscribeStatement",
				rpc_params![filter],
				"statement_unsubscribeStatement",
			)
			.await
			.map_err(|e| anyhow!("statement_subscribeStatement failed on {}: {e}", self.endpoint))
	}

	/// Pass every statement the node stores under `filter` to `visit`. The read leaves the node's
	/// advertised affinity untouched only while another subscription already names its topics.
	pub async fn read_store(
		&self,
		filter: TopicFilter,
		mut visit: impl FnMut(&[u8]),
	) -> Result<()> {
		let mut subscription = self.subscribe(filter).await?;
		loop {
			let event = tokio::time::timeout(REPLAY_STALL, subscription.next())
				.await
				.map_err(|_| anyhow!("store replay stalled on {}", self.endpoint))?
				.ok_or_else(|| {
					anyhow!("subscription closed during the replay on {}", self.endpoint)
				})?
				.map_err(|e| anyhow!("store replay failed on {}: {e}", self.endpoint))?;
			let StatementEvent::NewStatements { statements, remaining } = event;
			// Statements arriving live carry no `remaining`. Only the replay counts down to zero.
			let Some(remaining) = remaining else { continue };
			for statement in &statements {
				visit(&statement.0);
			}
			if remaining == 0 {
				return Ok(());
			}
		}
	}
}

/// The `status` of a `statement_submit` reply as the node names it, e.g. `new`, `known`,
/// `rejected` or `invalid`, and `unknown` for a reply without one.
pub fn status(reply: &Value) -> &str {
	reply.get("status").and_then(Value::as_str).unwrap_or("unknown")
}

/// Node indices by the XOR distance of their key to `topic`, closest first: the order the DHT
/// ranks replicas in. Distinct keys never tie.
pub fn by_distance(keys: &[[u8; 32]], topic: &[u8; 32]) -> Vec<usize> {
	let mut order: Vec<usize> = (0..keys.len()).collect();
	order.sort_by_cached_key(|&idx| -> [u8; 32] {
		std::array::from_fn(|i| keys[idx][i] ^ topic[i])
	});
	order
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn nodes_rank_by_xor_distance_to_the_topic() {
		let keys = [[0b0000_0000; 32], [0b1111_0000; 32], [0b1100_0000; 32]];
		assert_eq!(by_distance(&keys, &[0b1110_0000; 32]), vec![1, 2, 0]);
		assert_eq!(by_distance(&keys, &[0b0000_0001; 32]), vec![0, 2, 1]);
	}

	#[test]
	fn status_reads_replies_the_pinned_types_lack() {
		let reply = serde_json::json!({ "status": "rejected", "reason": "trackFull" });
		assert_eq!(status(&reply), "rejected");
		assert_eq!(status(&serde_json::json!({ "status": "new" })), "new");
		assert_eq!(status(&serde_json::json!("garbage")), "unknown");
	}
}
