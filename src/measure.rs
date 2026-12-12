//! Measurement harness: interleaved A/B sampling.
//!
//! # Why the naive benchmark lied
//!
//! The first kernel comparison in this project timed variant A seven times,
//! then variant B seven times, then C. On a Windows machine with a browser
//! open that produced 44.9 ms and 57.8 ms for the *same* single-threaded kernel
//! at 20M rows in two consecutive sessions — a 29% swing — and 17.4 ms versus
//! 10.7 ms for the same 4-thread parallel kernel at 10M rows, a 63% swing.
//!
//! A benchmark whose run-to-run variance exceeds the effect it is measuring
//! cannot rank implementations. Interleaving removes the drift: A, B, A, B, …
//! so a machine that speeds up midway penalises every variant equally.
//!
//! # What this does not fix
//!
//! Frequency scaling, other processes, and the OS scheduler are still there.
//! Interleaving makes them *fair*, not absent. That is why every table in
//! `docs/OPTIMIZATION_ROUND2.md` reports the spread (`min..max`) next to the
//! median, and why a difference smaller than the spread is described as
//! indistinguishable rather than as a win.

use std::time::Instant;

/// One round of measurements for a set of variants.
pub struct AbResult {
    /// Per-variant samples in nanoseconds, in call order.
    pub samples: Vec<Vec<u64>>,
}

impl AbResult {
    /// Median sample for a variant, in nanoseconds.
    pub fn median(&self, variant: usize) -> u64 {
        let mut s = self.samples[variant].clone();
        s.sort_unstable();
        s[s.len() / 2]
    }

    /// `(min, max)` in nanoseconds.
    pub fn spread(&self, variant: usize) -> (u64, u64) {
        let s = &self.samples[variant];
        (*s.iter().min().unwrap(), *s.iter().max().unwrap())
    }

    /// Nearest-rank percentile, in nanoseconds.
    pub fn pct(&self, variant: usize, p: f64) -> u64 {
        let mut s = self.samples[variant].clone();
        s.sort_unstable();
        let rank = ((p / 100.0) * s.len() as f64).ceil() as usize;
        s[rank.saturating_sub(1).min(s.len() - 1)]
    }

    /// Whether two variants differ by more than their combined spread.
    ///
    /// This is the only comparison this module will call a difference. If the
    /// median gap is smaller than the larger of the two `max - min` ranges,
    /// the honest answer is "indistinguishable".
    pub fn separable(&self, a: usize, b: usize) -> bool {
        let (amin, amax) = self.spread(a);
        let (bmin, bmax) = self.spread(b);
        let gap = self.median(a).abs_diff(self.median(b));
        let noise = (amax - amin).max(bmax - bmin);
        gap > noise
    }
}

/// Run `rounds` interleaved rounds of every variant.
///
/// Each variant is called once per round, in order, so drift affects all of
/// them alike. One untimed warm-up round is performed first so the first-touch
/// page faults are not in the samples.
pub fn interleaved(rounds: usize, variants: &mut [&mut dyn FnMut()]) -> AbResult {
    // Warm-up: touch every code path and every accumulator page.
    for v in variants.iter_mut() {
        v();
    }
    let mut samples: Vec<Vec<u64>> = vec![Vec::with_capacity(rounds); variants.len()];
    for _ in 0..rounds {
        for (i, v) in variants.iter_mut().enumerate() {
            let t = Instant::now();
            v();
            samples[i].push(t.elapsed().as_nanos() as u64);
        }
    }
    AbResult { samples }
}

/// Print a formatted table row: `name`, median, spread, throughput.
pub fn print_row(name: &str, r: &AbResult, i: usize, rows: usize) {
    let med = r.median(i);
    let (lo, hi) = r.spread(i);
    println!(
        "  {:<34} {:>9.2} {:>9.2} {:>9.2} {:>11.1}",
        name,
        med as f64 / 1e6,
        lo as f64 / 1e6,
        hi as f64 / 1e6,
        rows as f64 / (med as f64 / 1e9) / 1e6
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn median_and_spread() {
        let r = AbResult {
            samples: vec![vec![10, 30, 20, 40, 5]],
        };
        assert_eq!(r.median(0), 20);
        assert_eq!(r.spread(0), (5, 40));
    }

    #[test]
    fn separable_requires_gap_larger_than_noise() {
        // Wide overlap: gap 10, noise 90 -> not separable.
        let r = AbResult {
            samples: vec![vec![100, 200, 150], vec![110, 210, 160]],
        };
        assert!(!r.separable(0, 1));
        // Disjoint: gap 1000, noise 10 -> separable.
        let r = AbResult {
            samples: vec![vec![100, 105, 110], vec![1100, 1105, 1110]],
        };
        assert!(r.separable(0, 1));
    }
}
