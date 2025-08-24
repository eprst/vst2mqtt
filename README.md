# VST2MQTT
A Rust application to bridge a Pentair VSP/IntelliFlo pump to MQTT.

This app provides a bridge between the pump's RS485
bus and an MQTT broker, allowing you to integrate it with other smart home systems.

At this point it can only report pump status such as RPM and watts.

I'm running it on Odroid C4, but it should run on any platform that supports Rust and
has an RS485 adapter. Consider using more sophisticated software on a more powerful device
if you need more features, for example [OPNpool](https://github.com/cvonk/OPNpool)
or [nodejs-poolController](https://github.com/tagyoureit/nodejs-poolController).

# Building for arm64
Cross-compiling for aarch64 on Mac with static linking:
- install `aarch64-unknown-linux-gnu` toolchain from https://github.com/messense/homebrew-macos-cross-toolchains
- `rustup target add aarch64-unknown-linux-musl`
- `cargo build --target aarch64-unknown-linux-musl`