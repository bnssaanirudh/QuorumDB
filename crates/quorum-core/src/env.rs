//! Deterministic environment abstractions (Section 1.4, 1.17).
//!
//! Factoring clock and PRNG interfaces behind traits allows the same consensus
//! and transaction state machines to run both in live Tokio servers and inside
//! the deterministic discrete-event simulator.

use std::sync::OnceLock;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

/// Abstract monotonic/logical clock in milliseconds.
pub trait Clock: Send + Sync {
    fn now_ms(&self) -> u64;
}

/// Abstract PRNG source.
pub trait RngSource: Send + Sync {
    fn next_u64(&mut self) -> u64;
}

/// Wall-clock backed implementation for timestamps and retention deadlines.
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_ms(&self) -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0)
    }
}

/// Monotonic elapsed-time clock for Raft timeouts and heartbeat intervals.
#[derive(Debug, Default, Clone, Copy)]
pub struct MonotonicClock;

impl Clock for MonotonicClock {
    fn now_ms(&self) -> u64 {
        static START: OnceLock<Instant> = OnceLock::new();
        let origin = START.get_or_init(Instant::now);
        origin.elapsed().as_millis() as u64
    }
}

/// Deterministic `SplitMix64` PRNG for reproducible simulation and jitter.
#[derive(Debug, Clone)]
pub struct SplitMixRng(u64);

impl SplitMixRng {
    pub fn new(seed: u64) -> Self {
        Self(seed.wrapping_add(0x9E37_79B9_7F4A_7C15))
    }
}

impl RngSource for SplitMixRng {
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
}
