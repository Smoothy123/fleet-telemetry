//! A dedicated MQTT connection for *outgoing* publishes.
//!
//! Why a separate connection? rumqttc sends everything (our publishes, our
//! PUBACKs for messages we consume) through one ordered request queue. When
//! the outgoing inflight window (QoS 1 publishes awaiting the broker's ack)
//! is full, the event loop stops reading that queue entirely, so PUBACKs get
//! stuck behind publishes.
//!
//! With manual acks this deadlocks. A burst of publishes (e.g. 1,500 offline
//! alerts at once) holds back our PUBACKs. The broker's inflight window
//! towards us then fills, it stops delivering, and the connection stalls.
//! The 4x load test hit exactly this. Keeping consumption (acks) and
//! production (publishes) on separate connections removes the shared queue.

use std::time::Duration;

use rumqttc::{AsyncClient, Event, MqttOptions, Outgoing, Packet};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

/// Connects a publish-only client and polls it in a background task until
/// `stop` is cancelled. Then it sends DISCONNECT (after anything already
/// queued) and returns.
pub fn spawn_publisher(
    opts: MqttOptions,
    queue_capacity: usize,
    stop: CancellationToken,
) -> (AsyncClient, JoinHandle<()>) {
    let (client, mut eventloop) = AsyncClient::new(opts, queue_capacity);
    let control = client.clone();
    let handle = tokio::spawn(async move {
        let mut backoff = Duration::from_millis(250);
        let mut disconnecting = false;
        loop {
            tokio::select! {
                biased;
                () = stop.cancelled(), if !disconnecting => {
                    disconnecting = true;
                    if control.try_disconnect().is_err() {
                        return;
                    }
                }
                event = eventloop.poll() => match event {
                    Ok(Event::Incoming(Packet::ConnAck(_))) => {
                        debug!("publisher connected");
                        backoff = Duration::from_millis(250);
                    }
                    Ok(Event::Outgoing(Outgoing::Disconnect)) => return,
                    Ok(_) => {}
                    Err(e) => {
                        if disconnecting {
                            return;
                        }
                        warn!(error = %e, "publisher connection error; reconnecting");
                        tokio::select! {
                            () = stop.cancelled() => return,
                            () = tokio::time::sleep(backoff) => {}
                        }
                        backoff = (backoff * 2).min(Duration::from_secs(10));
                    }
                }
            }
        }
    });
    (client, handle)
}
