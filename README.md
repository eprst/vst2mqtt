# Building
Cross-compiling for aarch64 on Mac with static linking:
- install `aarch64-unknown-linux-gnu` toolchain from https://github.com/messense/homebrew-macos-cross-toolchains
- `rustup target add aarch64-unknown-linux-musl`
- `cargo build --target aarch64-unknown-linux-musl`