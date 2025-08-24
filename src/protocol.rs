pub struct PentairFrame {
    pub raw: Vec<u8>,
    pub dst: u8,
    pub src: u8,
    pub msg_type: u8,
    pub len: u8,
    pub data: Vec<u8>,
    pub checksum_ok: bool,
}

pub struct A5Decoder {
    buf: Vec<u8>,
}

impl A5Decoder {
    pub fn new() -> Self {
        Self { buf: Vec::with_capacity(2048) }
    }

    // Push bytes and extract any complete A5 frames
    pub fn push_bytes(&mut self, incoming: &[u8]) -> Vec<PentairFrame> {
        self.buf.extend_from_slice(incoming);
        let mut frames = Vec::new();

        // Keep scanning as long as a full frame is available
        'outer: loop {
            // find an 0xA5 preceded by known preambles:
            // Pattern 1: [0xFF, 0x00, 0xFF, 0xA5]
            // Pattern 2: [0x00, 0xFF, 0xA5]
            let mut a5_index: Option<(usize, usize)> = None; // (start_of_preamble, index_of_a5)

            // Search for 0xA5
            let mut i = 0usize;
            while i < self.buf.len() {
                if self.buf[i] == 0xA5 {
                    // Check pattern 1
                    if i >= 3 && self.buf[i - 3] == 0xFF && self.buf[i - 2] == 0x00 && self.buf[i - 1] == 0xFF {
                        a5_index = Some((i - 3, i));
                        break;
                    }
                    // Check pattern 2
                    if i >= 2 && self.buf[i - 2] == 0x00 && self.buf[i - 1] == 0xFF {
                        a5_index = Some((i - 2, i));
                        break;
                    }
                }
                i += 1;
            }

            let (start, a5_pos) = match a5_index {
                Some(x) => x,
                None => {
                    // No preamble found: to avoid unbounded growth, keep the last 3 bytes (max preamble-1)
                    if self.buf.len() > 4 {
                        let keep = self.buf.split_off(self.buf.len().min(3));
                        self.buf = keep;
                    }
                    break 'outer;
                }
            };

            // Ensure we have enough header bytes after A5:
            // Expect structure after A5:
            //   0xA5, reserved(1), dst(1), src(1), type(1), len(1), data(len), checksum(2)
            // Need at least A5 + 1+1+1+1+1 + 2 = 7 bytes from a5_pos to verify minimum
            if self.buf.len() < a5_pos + 7 {
                // Not enough data yet
                // If there's junk before 'start', drop it to keep buffer small
                if start > 0 {
                    self.buf.drain(0..start);
                }
                break 'outer;
            }

            let dst_idx = a5_pos + 2;
            let src_idx = a5_pos + 3;
            let typ_idx = a5_pos + 4;
            let len_idx = a5_pos + 5;

            let payload_len = self.buf[len_idx] as usize;
            let frame_total_len = (len_idx + 1) + payload_len + 2; // header up to len + data + 2-byte checksum
            if self.buf.len() < frame_total_len {
                // Not enough data yet
                if start > 0 {
                    self.buf.drain(0..start);
                }
                break 'outer;
            }

            // Now we can parse the frame fully
            let checksum_hi_idx = (len_idx + 1) + payload_len;
            let checksum_lo_idx = checksum_hi_idx + 1;

            let dst = self.buf[dst_idx];
            let src = self.buf[src_idx];
            let msg_type = self.buf[typ_idx];
            let len = self.buf[len_idx];
            let data_start = len_idx + 1;
            let data_end = data_start + payload_len;

            let checksum_bytes = ((self.buf[checksum_hi_idx] as u16) << 8) | (self.buf[checksum_lo_idx] as u16);

            // Compute checksum: sum of bytes from A5 (inclusive) up to last data byte (inclusive)
            let sum: u32 = self.buf[a5_pos..data_end].iter().map(|b| *b as u32).sum();
            let computed = (sum & 0xFFFF) as u16;
            let checksum_ok = computed == checksum_bytes;

            let raw_end = checksum_lo_idx + 1;
            let raw = self.buf[start..raw_end].to_vec();
            let data = self.buf[data_start..data_end].to_vec();

            frames.push(PentairFrame {
                raw,
                dst,
                src,
                msg_type,
                len,
                data,
                checksum_ok,
            });

            // Drain up to end of this frame
            self.buf.drain(0..raw_end);
        }

        frames
    }
}

#[derive(Debug, Clone)]
pub struct PumpStatus {
    pub running: bool,
    pub rpm: u16,
    pub watts: u16,
    pub clock_hr: u8,
    pub clock_min: u8,
}

/// Best-effort decode of Pentair A5 pump status (type 0x07) payload.
/// Notes:
/// - Field offsets are based on commonly observed frames. Some models may vary.
/// - 16-bit fields are treated as big-endian.
/// - "running" is inferred heuristically if any of rpm/watts/gpm are non-zero.
pub fn decode_pump_status(msg_type: u8, data: &[u8]) -> Option<PumpStatus> {
    use tracing::debug;

    if msg_type != 0x07 {
        return None;
    }

    debug!("Decoding pump status payload ({} bytes): {}", data.len(), hex_str(data));

    let running = data[0] == 0x0a;
    let watts = u16::from_be_bytes([data[3], data[3]]);
    let rpm = u16::from_be_bytes([data[5], data[6]]);
    let clock_hr = data[13];
    let clock_min = data[14];

    debug!("Final decode: running={}, rpm={}, watts={}, clock_hr={}, clock_min={}",
        running, rpm, watts, clock_hr, clock_min);

    Some(PumpStatus {
        running,
        rpm,
        watts,
        clock_hr,
        clock_min,
    })
}

pub fn hex_str(data: &[u8]) -> String {
    let mut s = String::with_capacity(data.len() * 2);
    for b in data {
        s.push_str(&format!("{:02X}", b));
    }
    s
}

/// Build a Pentair A5 frame with the standard preamble [FF,00,FF].
/// Layout after A5: reserved(0x00), dst, src, type, len, data[len], checksum(2, BE)
pub fn build_a5_frame(dst: u8, src: u8, msg_type: u8, data: &[u8]) -> Vec<u8> {
    use tracing::debug;

    let mut frame: Vec<u8> = Vec::with_capacity(3 + 1 + 5 + data.len() + 2);
    // Preamble
    frame.extend_from_slice(&[0xFF, 0x00, 0xFF]);
    // Header
    frame.push(0xA5);
    frame.push(0x00); // reserved
    frame.push(dst);
    frame.push(src);
    frame.push(msg_type);
    frame.push(data.len() as u8);
    // Data
    frame.extend_from_slice(data);
    // Checksum: sum of bytes from 0xA5 through last data byte (inclusive), big-endian 16-bit
    let mut sum: u32 = 0;
    // Index of A5 within current buffer is 3
    for b in &frame[3..(3 + 1 + 1 + 1 + 1 + 1 + data.len())] {
        sum += *b as u32;
    }
    let csum = (sum & 0xFFFF) as u16;
    frame.push((csum >> 8) as u8);
    frame.push((csum & 0xFF) as u8);

    debug!("Built A5 frame: dst=0x{:02X}, src=0x{:02X}, type=0x{:02X}, data_len={}, frame={}", 
           dst, src, msg_type, data.len(), hex_str(&frame));
    frame
}
