// Vendored from discord-native-voice (MIT): https://github.com/dolfies/discord-native-voice
// Commit:        18bbd204bfe46a781bee37cc8c10d574bdf435dd
// Original path: src/video/common.rs
// Copyright (c) 2026-present Dolfies. MIT licence text: see NOTICE.

use std::cell::Cell;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::rtp::{MediaPacket, RtpPacket};

pub(super) const DEFAULT_MTU: usize = 1200;
const MAX_FRAME_BYTES: usize = 4 * 1024 * 1024;

fn fallback_random_bytes<const N: usize>() -> [u8; N] {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or_default();
    let mut state = nanos as u64 ^ (std::process::id() as u64).rotate_left(17);
    let mut bytes = [0u8; N];
    for byte in &mut bytes {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        *byte = state as u8;
    }
    bytes
}

fn random_bytes<const N: usize>() -> [u8; N] {
    let mut bytes = [0u8; N];
    if getrandom::fill(&mut bytes).is_err() {
        return fallback_random_bytes();
    }
    bytes
}

pub(crate) fn random_u16() -> u16 {
    u16::from_ne_bytes(random_bytes())
}

fn random_u32() -> u32 {
    u32::from_ne_bytes(random_bytes())
}

#[derive(Debug, Default)]
pub(super) struct DepacketizerState {
    timestamp: Option<u32>,
    last_sequence: Option<u16>,
    // Survives frame boundaries so a lost first packet of a frame is detected.
    prev_sequence: Option<u16>,
    discarding: bool,
    pub(super) frame: Vec<u8>,
}

impl DepacketizerState {
    pub(super) fn begin_packet(&mut self, sequence: u16, timestamp: u32) {
        // A frame that never ends must not grow without bound: drop it as a loss.
        if self.frame.len() > MAX_FRAME_BYTES {
            self.discard_frame();
        }
        if self.timestamp != Some(timestamp) {
            self.reset(timestamp);
            if let Some(prev) = self.prev_sequence
                && prev.wrapping_add(1) != sequence
            {
                self.discard_frame();
            }
        } else if let Some(last_sequence) = self.last_sequence
            && last_sequence.wrapping_add(1) != sequence
        {
            self.discard_frame();
        }
        self.last_sequence = Some(sequence);
        self.prev_sequence = Some(sequence);
    }

    /// Advances past a padding packet only when it continues the sequence, so a gap before it is
    /// still detected.
    pub(super) fn skip_packet(&mut self, sequence: u16) {
        let follows = |last: Option<u16>| last.is_some_and(|s| s.wrapping_add(1) == sequence);
        if follows(self.prev_sequence) {
            self.prev_sequence = Some(sequence);
        }
        if follows(self.last_sequence) {
            self.last_sequence = Some(sequence);
        }
    }

    fn reset(&mut self, timestamp: u32) {
        self.timestamp = Some(timestamp);
        self.last_sequence = None;
        self.discarding = false;
        self.frame.clear();
    }

    pub(super) fn discard_frame(&mut self) {
        self.discarding = true;
        self.frame.clear();
    }

    pub(super) fn is_discarding(&self) -> bool {
        self.discarding
    }

    pub(super) fn finish_frame(&mut self) -> Option<Vec<u8>> {
        let frame = std::mem::take(&mut self.frame);
        self.timestamp = None;
        self.last_sequence = None;
        self.discarding = false;

        if frame.is_empty() { None } else { Some(frame) }
    }
}

pub(super) struct PacketizerState {
    payload_type: u8,
    ssrc: u32,
    mtu: usize,
    sequence: Cell<u16>,
    timestamp: Cell<u32>,
    timestamp_remainder: Cell<f64>,
}

impl PacketizerState {
    pub(super) fn new(ssrc: u32, payload_type: u8) -> Self {
        Self {
            payload_type,
            ssrc,
            mtu: DEFAULT_MTU,
            sequence: Cell::new(random_u16()),
            timestamp: Cell::new(random_u32()),
            timestamp_remainder: Cell::new(0.0),
        }
    }

    pub(super) fn mtu(&self) -> usize {
        self.mtu
    }

    pub(super) fn packet_for_payload(&self, payload: Vec<u8>, marker: bool) -> MediaPacket {
        let sequence = self.next_sequence();
        let timestamp = self.timestamp.get();
        let header = RtpPacket::new_header(
            self.payload_type,
            sequence,
            timestamp,
            self.ssrc,
            marker,
            false,
        );
        MediaPacket {
            header,
            payload,
            marker,
            sequence,
            timestamp,
            ssrc: self.ssrc,
            payload_type: self.payload_type,
        }
    }

    pub(super) fn increment_timestamp(&self, frame_time_ms: f64) {
        let duration_ms = if frame_time_ms.is_finite() {
            frame_time_ms.max(0.0)
        } else {
            0.0
        };
        let ticks = duration_ms * 90.0 + self.timestamp_remainder.get();
        let whole_ticks = (ticks + 1e-9).floor();
        let step = whole_ticks.clamp(0.0, u32::MAX as f64) as u32;
        self.timestamp_remainder.set(ticks - whole_ticks);
        self.timestamp.set(self.timestamp.get().wrapping_add(step));
    }

    pub(super) fn timestamp(&self) -> u32 {
        self.timestamp.get()
    }

    pub(super) fn set_timestamp(&self, timestamp: u32) {
        self.timestamp.set(timestamp);
        self.timestamp_remainder.set(0.0);
    }

    fn next_sequence(&self) -> u16 {
        let next = self.sequence.get().wrapping_add(1);
        self.sequence.set(next);
        next
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lost_first_packet_of_a_frame_discards_it() {
        let mut state = DepacketizerState::default();
        state.begin_packet(1, 100);
        assert!(!state.is_discarding());
        state.frame.push(1);
        assert!(state.finish_frame().is_some());
        // sequence 2 (first packet of the next frame) is lost
        state.begin_packet(3, 200);
        assert!(state.is_discarding());
        state.begin_packet(4, 200);
        assert!(state.is_discarding());
        // a contiguous frame afterwards is accepted
        state.finish_frame();
        state.begin_packet(5, 300);
        assert!(!state.is_discarding());
    }

    #[test]
    fn oversized_frame_is_discarded() {
        let mut state = DepacketizerState::default();
        state.begin_packet(1, 100);
        state.frame.resize(MAX_FRAME_BYTES + 1, 0);
        state.begin_packet(2, 100);
        assert!(state.is_discarding());
        assert!(state.frame.is_empty());
    }

    #[test]
    fn padding_between_frames_is_not_a_loss() {
        let mut state = DepacketizerState::default();
        state.begin_packet(1, 100);
        state.frame.push(1);
        assert!(state.finish_frame().is_some());
        state.skip_packet(2);
        state.begin_packet(3, 200);
        assert!(!state.is_discarding());
    }

    #[test]
    fn padding_after_a_gap_keeps_the_gap() {
        let mut state = DepacketizerState::default();
        state.begin_packet(1, 100);
        state.frame.push(1);
        assert!(state.finish_frame().is_some());
        // 2 lost, 3 is padding: the frame starting at 4 still follows a loss
        state.skip_packet(3);
        state.begin_packet(4, 200);
        assert!(state.is_discarding());
    }
}
