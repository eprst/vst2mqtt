use anyhow::{anyhow, Result};
use rumqttc::{AsyncClient, Event, MqttOptions, QoS};
use std::collections::VecDeque;
use std::time::Duration;
use tokio::sync::mpsc;
use tracing::{debug, error, info, warn};

#[derive(Debug, Clone)]
pub struct MqttSettings {
    pub host: String,
    pub port: u16,
    pub client_id: String,
    pub username: Option<String>,
    pub password: Option<String>,
    pub keep_alive_secs: u16,
    pub clean_session: bool,
}

#[derive(Debug)]
struct MqttMessage {
    topic: String,
    payload: Vec<u8>,
    qos: QoS,
    retain: bool,
}

#[derive(Clone)]
pub struct MqttClient {
    tx: mpsc::Sender<MqttMessage>,
}

impl MqttClient {
    pub fn spawn(settings: MqttSettings) -> Self {
        let (tx, mut rx) = mpsc::channel::<MqttMessage>(100);

        tokio::spawn(async move {
            let mut backlog: VecDeque<MqttMessage> = VecDeque::new();

            loop {
                // Configure options
                let mut opts = MqttOptions::new(settings.client_id.clone(), settings.host.clone(), settings.port);
                if let (Some(u), Some(p)) = (settings.username.clone(), settings.password.clone()) {
                    opts.set_credentials(u, p);
                }
                opts.set_keep_alive(Duration::from_secs(settings.keep_alive_secs as u64));
                opts.set_clean_session(settings.clean_session);

                // Create client and eventloop
                let (client, mut eventloop) = AsyncClient::new(opts, 50);
                info!("MQTT connecting to {}:{}", settings.host, settings.port);

                // Inner loop: poll eventloop and publish messages
                let reconnect = loop {
                    // If we have a backlog, try to flush one message first
                    if let Some(msg) = backlog.pop_front() {
                        match client.publish(msg.topic.clone(), msg.qos, msg.retain, msg.payload.clone()).await {
                            Ok(_) => {
                                // flushed one, continue to the next iteration to try more/back to select
                                continue;
                            }
                            Err(e) => {
                                warn!("MQTT publish (backlog) failed: {e:?}, reconnecting...");
                                backlog.push_front(msg);
                                break true;
                            }
                        }
                    }

                    tokio::select! {
                        ev = eventloop.poll() => {
                            match ev {
                                Ok(Event::Incoming(incoming)) => {
                                    debug!("MQTT incoming event: {:?}", incoming);
                                    if matches!(incoming, rumqttc::Incoming::ConnAck(_)) {
                                        info!("MQTT successfully connected");
                                    }
                                }
                                Ok(Event::Outgoing(outgoing)) => {
                                    debug!("MQTT outgoing event: {:?}", outgoing);
                                }
                                Err(e) => {
                                    error!("MQTT eventloop error: {e:?}, reconnecting...");
                                    break true;
                                }
                            }
                        }
                        maybe = rx.recv() => {
                            match maybe {
                                Some(msg) => {
                                    debug!("Publishing MQTT message to topic: {}", msg.topic);
                                    if let Err(e) = client.publish(msg.topic.clone(), msg.qos, msg.retain, msg.payload.clone()).await {
                                        warn!("MQTT publish failed: {e:?}, queueing and reconnecting...");
                                        backlog.push_back(msg);
                                        break true;
                                    } else {
                                        debug!("MQTT message queued successfully");
                                    }
                                }
                                None => {
                                    // All senders dropped; wait a bit to avoid spin
                                    warn!("All MQTT publishers dropped; keeping loop alive");
                                    tokio::time::sleep(Duration::from_millis(500)).await;
                                }
                            }
                        }
                    }
                };

                if reconnect {
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    continue;
                } else {
                    // Not expected: clean shutdown
                    break;
                }
            }
        });

        Self { tx }
    }

    pub async fn publish(&self, topic: String, payload: Vec<u8>) -> Result<()> {
        debug!("Queuing MQTT message for topic: {} ({} bytes)", topic, payload.len());
        self.tx
            .send(MqttMessage {
                topic,
                payload,
                qos: QoS::AtMostOnce,
                retain: false,
            })
            .await
            .map_err(|e| anyhow!("failed to queue mqtt message: {}", e))
    }
}
