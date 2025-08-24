use anyhow::{Context, Result};
use serde::Deserialize;
use std::fs;
use tracing::info;
use tracing_subscriber::EnvFilter;

// links

// protocol:
// https://coertvonk.com/sw/embedded/opnpool-design/protocol-31965
// https://docs.google.com/document/d/1M0KMfXfvbszKeqzu6MUF_7yM6KDHk8cZ5nrH1_OUcAc/edit?tab=t.0
// https://github.com/tagyoureit/nodejs-poolController/wiki/Pumps
// https://github.com/michaelusner/pentair-pool-controler/blob/master/PACKET_SPEC.txt

// apps and discussions:
// https://cocoontech.com/threads/intelliflow-pump-rs485-protocol.13548/page-14
// https://github.com/tagyoureit/nodejs-poolController
// https://github.com/cvonk/OPNpool

mod protocol;
mod mqtt_client;
mod runner;

use crate::mqtt_client::{MqttClient, MqttSettings};
use crate::runner::RunnerConfig;

#[derive(Debug, Clone, Deserialize)]
struct Config {
    serial: SerialConfig,
    mqtt: MqttConfig,
    pump: Option<PumpConfig>,
}

#[derive(Debug, Clone, Deserialize)]
struct SerialConfig {
    // e.g. "/dev/ttyUSB0"
    port: String,
    // Usually 9600 for Pentair RS485 bus
    baud_rate: u32,
}

#[derive(Debug, Clone, Deserialize)]
struct MqttConfig {
    host: String,           // e.g. "127.0.0.1"
    port: u16,              // e.g. 1883
    base_topic: String,     // e.g. "pool/pump"
    client_id: Option<String>,
    username: Option<String>,
    password: Option<String>,
    keep_alive_secs: Option<u16>,
    clean_session: Option<bool>,
    // Subtopic configurations for each attribute
    running_subtopic: Option<String>,
    rpm_subtopic: Option<String>,
    watts_subtopic: Option<String>,
    clock_hr_subtopic: Option<String>,
    clock_min_subtopic: Option<String>,
    dst_subtopic: Option<String>,
    src_subtopic: Option<String>,
    checksum_ok_subtopic: Option<String>,
    frame_subtopic: Option<String>,
    // Topic for receiving external RPM update commands
    rpm_update_subtopic: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
struct PumpConfig {
    // Destination address of pump on RS-485 bus (commonly 0x96)
    dst: Option<u8>,
    // Source address for this controller (commonly 0x33)
    src: Option<u8>,
    // Polling interval in seconds for status requests
    poll_secs: Option<u64>,
}

fn load_config_from(path: &str) -> Result<Config> {
    let content = fs::read_to_string(path)
        .with_context(|| format!("Failed to read config file at '{}'", path))?;
    let cfg: Config = toml::from_str(&content)
        .with_context(|| format!("Failed to parse TOML config at '{}'", path))?;
    Ok(cfg)
}

#[tokio::main]
async fn main() -> Result<()> {
    // Logging
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env().add_directive("info".parse()?))
        .with_target(false)
        .init();

    // Config path: CLI arg 1 or env POOL2MQTT_CONFIG or default "config.toml"
    let config_path = std::env::args()
        .nth(1)
        .or_else(|| std::env::var("VST2MQTT_CONFIG").ok())
        .unwrap_or_else(|| "config.toml".to_string());

    let cfg = load_config_from(&config_path)?;
    info!("Loaded config from {}", config_path);

    // MQTT setup (handled by mqtt_client with auto-reconnect)
    let client_id = cfg
        .mqtt
        .client_id
        .clone()
        .unwrap_or_else(|| format!("pentair-bridge-{}", std::process::id()));
    let settings = MqttSettings {
        host: cfg.mqtt.host.clone(),
        port: cfg.mqtt.port,
        client_id,
        username: cfg.mqtt.username.clone().filter(|u| !u.is_empty()),
        password: cfg.mqtt.password.clone().filter(|p| !p.is_empty()),
        keep_alive_secs: cfg.mqtt.keep_alive_secs.unwrap_or(30),
        clean_session: cfg.mqtt.clean_session.unwrap_or(true),
    };
    let (mqtt, mqtt_rx) = MqttClient::spawn(settings);

    // Runner config
    let pump_dst = cfg.pump.as_ref().and_then(|p| p.dst).unwrap_or(0x96);
    let controller_src = cfg.pump.as_ref().and_then(|p| p.src).unwrap_or(0x33);
    let poll_secs = cfg.pump.as_ref().and_then(|p| p.poll_secs).unwrap_or(5);

    let runcfg = RunnerConfig {
        serial_port: cfg.serial.port.clone(),
        baud_rate: cfg.serial.baud_rate,
        base_topic: cfg.mqtt.base_topic.clone(),
        pump_dst,
        controller_src,
        poll_secs,
        mqtt,
        mqtt_rx,
        // Use configured subtopics or fall back to default attribute names
        running_subtopic: cfg.mqtt.running_subtopic.unwrap_or_else(|| "running".to_string()),
        rpm_subtopic: cfg.mqtt.rpm_subtopic.unwrap_or_else(|| "rpm".to_string()),
        watts_subtopic: cfg.mqtt.watts_subtopic.unwrap_or_else(|| "watts".to_string()),
        clock_hr_subtopic: cfg.mqtt.clock_hr_subtopic.unwrap_or_else(|| "clock_hr".to_string()),
        clock_min_subtopic: cfg.mqtt.clock_min_subtopic.unwrap_or_else(|| "clock_min".to_string()),
        dst_subtopic: cfg.mqtt.dst_subtopic.unwrap_or_else(|| "dst".to_string()),
        src_subtopic: cfg.mqtt.src_subtopic.unwrap_or_else(|| "src".to_string()),
        checksum_ok_subtopic: cfg.mqtt.checksum_ok_subtopic.unwrap_or_else(|| "checksum_ok".to_string()),
        frame_subtopic: cfg.mqtt.frame_subtopic.unwrap_or_else(|| "frame".to_string()),
        rpm_update_subtopic: cfg.mqtt.rpm_update_subtopic.unwrap_or_else(|| "set_rpm".to_string()),
    };

    runner::run(runcfg).await
}

// req = vec![255, 0, 255, 165, 0, 96, 33, 7, 0, 1, 45];