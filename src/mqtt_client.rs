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

#[derive(Debug)]
pub struct ReceivedMessage {
    pub topic: String,
    pub payload: Vec<u8>,
}

#[derive(Debug)]
enum MqttCommand {
    Publish(MqttMessage),
    Subscribe(String), // topic to subscribe to
}

#[derive(Clone)]
pub struct MqttClient {
    tx: mpsc::Sender<MqttCommand>,
}

impl MqttClient {
    pub fn spawn(settings: MqttSettings) -> (Self, mpsc::Receiver<ReceivedMessage>) {
        let (tx, mut rx) = mpsc::channel::<MqttCommand>(100);
        let (msg_tx, msg_rx) = mpsc::channel::<ReceivedMessage>(100);

        tokio::spawn(async move {
            let mut backlog: VecDeque<MqttMessage> = VecDeque::new();
            let mut pending_subscriptions: Vec<String> = Vec::new();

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

                // Subscribe to pending topics after connection
                let mut subscribed = false;

                // Inner loop: poll eventloop and handle messages
                let reconnect = loop {
                    // Handle pending subscriptions after connection
                    if !subscribed && !pending_subscriptions.is_empty() {
                        for topic in &pending_subscriptions {
                            if let Err(e) = client.subscribe(topic, QoS::AtMostOnce).await {
                                warn!("Failed to subscribe to {}: {e:?}", topic);
                            } else {
                                debug!("Successfully subscribed to topic: {}", topic);
                            }
                        }
                        pending_subscriptions.clear();
                        subscribed = true;
                    }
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
                                    match incoming {
                                        rumqttc::Incoming::ConnAck(_) => {
                                            info!("MQTT successfully connected");
                                            subscribed = false; // Reset subscription flag on reconnect
                                        }
                                        rumqttc::Incoming::Publish(publish) => {
                                            // Forward received message to the receiver
                                            let received = ReceivedMessage {
                                                topic: publish.topic.clone(),
                                                payload: publish.payload.to_vec(),
                                            };
                                            if let Err(e) = msg_tx.send(received).await {
                                                warn!("Failed to forward received MQTT message: {e:?}");
                                            }
                                        }
                                        _ => {}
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
                                Some(cmd) => {
                                    match cmd {
                                        MqttCommand::Publish(msg) => {
                                            debug!("Publishing MQTT message to topic: {}", msg.topic);
                                            if let Err(e) = client.publish(msg.topic.clone(), msg.qos, msg.retain, msg.payload.clone()).await {
                                                warn!("MQTT publish failed: {e:?}, queueing and reconnecting...");
                                                backlog.push_back(msg);
                                                break true;
                                            } else {
                                                debug!("MQTT message queued successfully");
                                            }
                                        }
                                        MqttCommand::Subscribe(topic) => {
                                            debug!("Subscribing to MQTT topic: {}", topic);
                                            if let Err(e) = client.subscribe(&topic, QoS::AtMostOnce).await {
                                                warn!("MQTT subscribe failed: {e:?}, adding to pending subscriptions");
                                                pending_subscriptions.push(topic);
                                            } else {
                                                debug!("Successfully subscribed to topic: {}", topic);
                                            }
                                        }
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

        (Self { tx }, msg_rx)
    }

    pub async fn publish(&self, topic: String, payload: Vec<u8>) -> Result<()> {
        debug!("Queuing MQTT message for topic: {} ({} bytes)", topic, payload.len());
        self.tx
            .send(MqttCommand::Publish(MqttMessage {
                topic,
                payload,
                qos: QoS::AtMostOnce,
                retain: false,
            }))
            .await
            .map_err(|e| anyhow!("failed to queue mqtt message: {}", e))
    }

    pub async fn subscribe(&self, topic: String) -> Result<()> {
        debug!("Queuing MQTT subscription for topic: {}", topic);
        self.tx
            .send(MqttCommand::Subscribe(topic))
            .await
            .map_err(|e| anyhow!("failed to queue mqtt subscription: {}", e))
    }
}
