//! Process counters for the single-threaded client. Count requested heap bytes,
//! including the harness. Freed warm-up buffers can produce a negative delta.
#![allow(unsafe_code)]
use super::cpu::process_cpu;
use serde_json::{Value, json};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::{Duration, Instant};

struct Counter;
#[global_allocator]
static ALLOC: Counter = Counter;
static CALLS: AtomicUsize = AtomicUsize::new(0);
static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

fn add(n: usize) {
    CALLS.fetch_add(1, Relaxed);
    let live = LIVE.fetch_add(n, Relaxed) + n;
    PEAK.fetch_max(live, Relaxed);
}

// SAFETY: forward the original pointer and layout to System. The counters never allocate.
unsafe impl GlobalAlloc for Counter {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        // SAFETY: caller provides a valid layout.
        let p = unsafe { System.alloc(l) };
        if !p.is_null() {
            add(l.size());
        }
        p
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        LIVE.fetch_sub(l.size(), Relaxed);
        // SAFETY: p and l are the corresponding allocation from System.
        unsafe { System.dealloc(p, l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        // SAFETY: forward unchanged under the GlobalAlloc contract.
        let q = unsafe { System.realloc(p, l, n) };
        if !q.is_null() {
            LIVE.fetch_sub(l.size(), Relaxed);
            add(n);
        }
        q
    }
}

pub struct Meter {
    pub start: Instant,
    cpu: Duration,
    live: usize,
    calls: usize,
}
impl Meter {
    pub fn start() -> Self {
        let live = LIVE.load(Relaxed);
        PEAK.store(live, Relaxed);
        Self {
            live,
            calls: CALLS.load(Relaxed),
            cpu: process_cpu().expect("requires Unix getrusage"),
            start: Instant::now(),
        }
    }
    pub fn retained(&self) -> i64 {
        LIVE.load(Relaxed) as i64 - self.live as i64
    }
    pub fn finish(self, n: usize) -> Value {
        let elapsed = self.start.elapsed();
        let cpu = process_cpu().unwrap() - self.cpu;
        let allocs = CALLS.load(Relaxed) - self.calls;
        let peak = PEAK.load(Relaxed).saturating_sub(self.live);
        let retained = self.retained();
        json!({"completed":n,"elapsed_ns":elapsed.as_nanos(),"cpu_ns_per_record":cpu.as_nanos() as f64/n as f64,
        "allocations":allocs,"peak_extra_bytes":peak,"live_delta_bytes":retained})
    }
}
