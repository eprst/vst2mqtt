use anyhow::Result;
use serde_json::json;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_serial::{DataBits, FlowControl, Parity, SerialPortBuilderExt, StopBits};
use tracing::{debug, error, info, warn};

use crate::mqtt_client::MqttClient;
use crate::protocol::{build_a5_frame, decode_pump_status, A5Decoder};

pub struct RunnerConfig {
    pub serial_port: String,
    pub baud_rate: u32,
    pub base_topic: String,
    pub pump_dst: u8,
    pub controller_src: u8,
    pub poll_secs: u64,
    pub mqtt: MqttClient,
}

pub async fn run(cfg: RunnerConfig) -> Result<()> {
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

    let topic_frame = format!("{}/frame", cfg.base_topic);

    let mut decoder = A5Decoder::new();
    let mut buf = [0u8; 1024];

    // Build periodic status request (controller requests status from pump)
    let mut ticker = tokio::time::interval(Duration::from_secs(cfg.poll_secs.max(1)));

    loop {
        tokio::select! {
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
                        debug!("Read {} bytes from serial", n);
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

                                // Publish each attribute to its own topic
                                let attributes = [
                                    ("running", if status.running { "1" } else { "0" }),
                                    ("rpm", &status.rpm.to_string()),
                                    ("watts", &status.watts.to_string()),
                                    ("clock_hr", &status.clock_hr.to_string()),
                                    ("clock_min", &status.clock_min.to_string()),
                                    ("dst", &frame.dst.to_string()),
                                    ("src", &frame.src.to_string()),
                                    ("checksum_ok", if frame.checksum_ok { "1" } else { "0" }),
                                ];

                                for (attr, value) in attributes {
                                    let topic = format!("{}/{}", cfg.base_topic, attr);
                                    if let Err(e) = cfg.mqtt.publish(topic, value.as_bytes().to_vec()).await {
                                        error!("Publish {} failed: {e:?}", attr);
                                    } else {
                                        debug!("Published {}: {}", attr, value);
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
