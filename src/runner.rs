use anyhow::Result;
use serde_json::json;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_serial::{DataBits, FlowControl, Parity, SerialPortBuilderExt, StopBits};
use tracing::{debug, error, info, warn};

use crate::mqtt_client::{MqttClient, ReceivedMessage};
use tokio::sync::mpsc;
use crate::protocol::{build_a5_frame, decode_pump_status, A5Decoder};

pub struct RunnerConfig {
    pub serial_port: String,
    pub baud_rate: u32,
    pub base_topic: String,
    pub pump_dst: u8,
    pub controller_src: u8,
    pub poll_secs: u64,
    pub mqtt: MqttClient,
    pub mqtt_rx: mpsc::Receiver<ReceivedMessage>,
    // Subtopic configurations for each attribute
    pub running_subtopic: String,
    pub rpm_subtopic: String,
    pub watts_subtopic: String,
    pub clock_hr_subtopic: String,
    pub clock_min_subtopic: String,
    pub dst_subtopic: String,
    pub src_subtopic: String,
    pub checksum_ok_subtopic: String,
    pub frame_subtopic: String,
    pub rpm_update_subtopic: String,
}

pub async fn run(mut cfg: RunnerConfig) -> Result<()> {
    // Serial setup
    let mut port = tokio_serial::new(cfg.serial_port.clone(), cfg.baud_rate)
        .data_bits(DataBits::Eight)
        .flow_control(FlowControl::None)
        .parity(Parity::None)
        .stop_bits(StopBits::One)
        .timeout(Duration::from_millis(1000))
        .open_native_async()?;

    #[cfg(unix)]
    {
        if let Err(e) = port.set_exclusive(false) {
            warn!("Unable to set serial port exclusive=false: {e:?}");
        }
    }

    info!(
        "Listening on RS485 {} @ {} baud; publishing to MQTT {}/...",
        cfg.serial_port, cfg.baud_rate, cfg.base_topic
    );

    let topic_frame = format!("{}/{}", cfg.base_topic, cfg.frame_subtopic);
    let rpm_update_topic = format!("{}/{}", cfg.base_topic, cfg.rpm_update_subtopic);

    // Subscribe to the RPM update topic to listen for external RPM commands
    if let Err(e) = cfg.mqtt.subscribe(rpm_update_topic.clone()).await {
        warn!("Failed to subscribe to RPM update topic {}: {e:?}", rpm_update_topic);
    } else {
        info!("Subscribed to RPM update topic: {}", rpm_update_topic);
    }

    let mut decoder = A5Decoder::new();
    let mut buf = [0u8; 1024];

    // Build periodic status request (controller requests status from pump)
    let mut ticker = tokio::time::interval(Duration::from_secs(cfg.poll_secs.max(1)));

    loop {
        tokio::select! {
            // Handle incoming MQTT messages
            mqtt_msg = cfg.mqtt_rx.recv() => {
                match mqtt_msg {
                    Some(msg) => {
                        // Check if this is an RPM update command
                        if msg.topic == rpm_update_topic {
                            // Convert payload to string and parse the RPM command
                            match String::from_utf8(msg.payload) {
                                Ok(rpm_value_str) => {
                                    // Try to parse the RPM value as a number
                                    match rpm_value_str.trim().parse::<u16>() {
                                        Ok(rpm_value) => {
                                            info!("External RPM command received: {} -> {}", rpm_update_topic, rpm_value);

                                            // Send pump speed command using direct RPM setting
                                            // Based on Pentair protocol: Action=1, Mode=4, Value=196 (set pump to rpm speed)
                                            // Format: [Mode/Command=4, Action=196, RPM_High, RPM_Low]
                                            let rpm_high = (rpm_value >> 8) as u8;
                                            let rpm_low = (rpm_value & 0xFF) as u8;

                                            let pump_cmd_data = [4, 196, rpm_high, rpm_low];
                                            let pump_cmd = build_a5_frame(cfg.pump_dst, cfg.controller_src, 1, &pump_cmd_data);

                                            debug!("Sending pump speed command: {} RPM (direct speed setting)", rpm_value);
                                            if let Err(e) = port.write_all(&pump_cmd).await {
                                                error!("Failed to send pump speed command: {e:?}");
                                            } else {
                                                info!("Pump speed command sent: {} RPM (direct speed setting)", rpm_value);
                                            }
                                        }
                                        Err(e) => {
                                            warn!("Failed to parse RPM command '{}' as number: {e:?}", rpm_value_str);
                                        }
                                    }
                                }
                                Err(e) => {
                                    warn!("Failed to decode RPM command payload as UTF-8: {e:?}");
                                }
                            }
                        } else {
                            debug!("Received MQTT message on topic: {}", msg.topic);
                        }
                    }
                    None => {
                        warn!("MQTT receiver channel closed");
                        return Ok(());
                    }
                }
            }
            _ = ticker.tick() => {
                // Request pump status: type 0x07 with an empty body
                let req = build_a5_frame(cfg.pump_dst, cfg.controller_src, 0x07, &[]);
                debug!("Sending status request: {} bytes to pump 0x{:02X}", req.len(), cfg.pump_dst);
                if let Err(e) = port.write_all(&req).await {
                    warn!("Failed to write status request: {e:?}");
                } else {
                    debug!("Status request sent successfully");
                }
            }
            read_res = port.read(&mut buf) => {
                match read_res {
                    Ok(0) => {
                        // No data; yield a bit
                        debug!("No serial data available");
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    Ok(n) => {
                        debug!("Read {} bytes from serial: {}", n, crate::protocol::hex_str(&buf[..n]));
                        let frames = decoder.push_bytes(&buf[..n]);
                        debug!("Decoded {} frames from {} bytes", frames.len(), n);

                        for frame in frames {
                            debug!("Processing frame: dst=0x{:02X}, src=0x{:02X}, type=0x{:02X}, len={}, checksum_ok={}",
                                frame.dst, frame.src, frame.msg_type, frame.len, frame.checksum_ok);

                            // Dump raw frame for analysis
                            if frame.msg_type == 0x07 {
                                debug!("Raw type 0x07 frame: {}", crate::protocol::hex_str(&frame.raw));
                            }

                            if let Some(status) = decode_pump_status(frame.msg_type, &frame.data) {
                                // Publish individual pump status attributes
                                debug!("Decoded pump status: running={}, rpm={}, watts={}, clock={}:{}",
                                    status.running, status.rpm, status.watts, status.clock_hr, status.clock_min);

                                // Publish each attribute to its own topic using explicit subtopics
                                let attributes = [
                                    (&cfg.running_subtopic, if status.running { "1" } else { "0" }),
                                    (&cfg.rpm_subtopic, &status.rpm.to_string()),
                                    (&cfg.watts_subtopic, &status.watts.to_string()),
                                    (&cfg.clock_hr_subtopic, &status.clock_hr.to_string()),
                                    (&cfg.clock_min_subtopic, &status.clock_min.to_string()),
                                    (&cfg.dst_subtopic, &frame.dst.to_string()),
                                    (&cfg.src_subtopic, &frame.src.to_string()),
                                    (&cfg.checksum_ok_subtopic, if frame.checksum_ok { "1" } else { "0" }),
                                ];

                                for (subtopic, value) in attributes {
                                    let topic = format!("{}/{}", cfg.base_topic, subtopic);
                                    if let Err(e) = cfg.mqtt.publish(topic, value.as_bytes().to_vec()).await {
                                        error!("Publish {} failed: {e:?}", subtopic);
                                    } else {
                                        debug!("Published {}: {}", subtopic, value);
                                    }
                                }
                            } else {
                                // For non-status frames, publish a minimal summary to aid troubleshooting
                                debug!("Non-status frame, publishing to frame topic");
                                let payload = json!({
                                    "dst": frame.dst,
                                    "src": frame.src,
                                    "type": frame.msg_type,
                                    "len": frame.len,
                                    "checksum_ok": frame.checksum_ok,
                                })
                                .to_string();

                                debug!("Publishing frame to topic: {}", topic_frame);
                                if let Err(e) = cfg.mqtt.publish(topic_frame.clone(), payload.into_bytes()).await {
                                    error!("Publish frame failed: {e:?}");
                                } else {
                                    debug!("Frame published successfully");
                                }
                            }
                        }
                    }
                    Err(e) => {
                        error!("Serial read error: {e:?}");
                        tokio::time::sleep(Duration::from_millis(200)).await;
                    }
                }
            }
        }
    }
}
