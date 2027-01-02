// Copyright (C) 2026 Qomicex Launcher Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[derive(Debug)]
struct Window {
    end: u64,
    reserved: u64,
    sample: Option<(Instant, u64)>,
}

#[derive(Clone, Debug)]
pub(crate) struct Segment {
    pub index: u32,
    pub start: u64,
    pub downloaded: Arc<AtomicU64>,
    window: Arc<Mutex<Window>>,
}

impl Segment {
    pub fn new(index: u32, start: u64, end: u64) -> Self {
        Self {
            index,
            start,
            downloaded: Arc::new(AtomicU64::new(0)),
            window: Arc::new(Mutex::new(Window {
                end,
                reserved: 0,
                sample: None,
            })),
        }
    }

    pub fn end(&self) -> u64 {
        self.window.lock().unwrap().end
    }

    pub fn len(&self) -> u64 {
        self.end() - self.start + 1
    }

    pub fn finished(&self) -> bool {
        self.downloaded.load(Ordering::Relaxed) >= self.len()
    }

    pub fn begin_body(&self) {
        let mut w = self.window.lock().unwrap();
        w.reserved = self.downloaded.load(Ordering::Relaxed);
        w.sample = Some((Instant::now(), w.reserved));
    }

    pub fn end_body(&self) {
        self.window.lock().unwrap().sample = None;
    }

    // 预留与缩短边界共用一把锁。异步写入期间不得把预留区间分给其他任务，
    // 续传位图和进度则只认 write_all 成功后的 downloaded。
    pub fn reserve(&self, size: usize, requested_end: u64) -> (usize, bool) {
        let mut w = self.window.lock().unwrap();
        let len = w.end - self.start + 1;
        let take = (len - w.reserved).min(size as u64);
        w.reserved += take;
        (take as usize, w.end < requested_end && w.reserved == len)
    }

    pub fn estimate(&self) -> Option<(u64, f64)> {
        let w = self.window.lock().unwrap();
        let (at, base) = w.sample?;
        let elapsed = at.elapsed();
        let bytes = self.downloaded.load(Ordering::Relaxed) - base;
        if elapsed < Duration::from_millis(100) || bytes == 0 {
            return None;
        }
        Some((
            w.end - self.start + 1 - w.reserved,
            bytes as f64 / elapsed.as_secs_f64(),
        ))
    }

    pub fn split(&self, index: u32, minimum: u64, keep: f64) -> Option<Segment> {
        let mut w = self.window.lock().unwrap();
        w.sample?;
        let left = w.end - self.start + 1 - w.reserved;
        if left < minimum.max(2) {
            return None;
        }
        let retained = ((left as f64 * keep) as u64).clamp(1, left - 1);
        let boundary = self.start + w.reserved + retained;
        let tail = Segment::new(index, boundary, w.end);
        w.end = boundary - 1;
        Some(tail)
    }
}

/// 按"段大小导向"切片：总大小 ≤ `split_threshold` 时单段（小文件直传）；
/// 否则均分为每段 ≈ `segment_size`，段数不超过 `max_segments`。
pub(crate) fn build_segments(
    total: u64,
    segment_size: u64,
    max_segments: u32,
    split_threshold: u64,
) -> Vec<Segment> {
    if total == 0 || total <= split_threshold {
        return vec![Segment::new(0, 0, total.saturating_sub(1))];
    }
    let mut n = total.div_ceil(segment_size);
    n = n.min(max_segments as u64).max(1);
    let base = total / n;
    let rem = total % n;
    (0..n)
        .map(|i| {
            let start = i * base + i.min(rem);
            let len = base + u64::from(i < rem);
            Segment::new(i as u32, start, start + len - 1)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn small_file_single_segment() {
        let segs = build_segments(8 * 1024, 8 * 1024 * 1024, 16, 10 * 1024 * 1024);
        assert_eq!(segs.len(), 1);
        assert_eq!(segs[0].len(), 8 * 1024);
    }

    #[test]
    fn big_file_split_by_size() {
        let segs = build_segments(30 * 1024 * 1024, 8 * 1024 * 1024, 16, 10 * 1024 * 1024);
        assert_eq!(segs.len(), 4);
        let total: u64 = segs.iter().map(|s| s.len()).sum();
        assert_eq!(total, 30 * 1024 * 1024);
        for w in segs.windows(2) {
            assert_eq!(w[0].end() + 1, w[1].start);
        }
    }

    #[test]
    fn concurrent_reserve_and_split_cover_each_byte_once() {
        let barrier = std::sync::Barrier::new(2);
        let segments: Vec<_> = (0..1024)
            .map(|_| {
                let seg = Segment::new(0, 0, 999);
                seg.begin_body();
                seg
            })
            .collect();
        std::thread::scope(|scope| {
            let writer = scope.spawn(|| {
                segments
                    .iter()
                    .map(|seg| {
                        barrier.wait();
                        let (head, _) = seg.reserve(600, 999);
                        barrier.wait();
                        let (rest, _) = seg.reserve(1000, 999);
                        head + rest
                    })
                    .collect::<Vec<_>>()
            });
            let tails: Vec<_> = segments
                .iter()
                .map(|seg| {
                    barrier.wait();
                    let tail = seg.split(1, 2, 0.5).unwrap();
                    barrier.wait();
                    tail
                })
                .collect();
            for (written, tail) in writer.join().unwrap().into_iter().zip(tails) {
                assert_eq!(written as u64, tail.start);
                assert_eq!(written as u64 + tail.len(), 1000);
            }
        });
    }

    #[test]
    fn split_preserves_written_and_inflight_bytes() {
        let s = Segment::new(0, 100, 199);
        s.downloaded.store(60, Ordering::Relaxed);
        s.begin_body();
        let writer = s.clone();
        assert_eq!(writer.reserve(10, 199), (10, false));
        assert!(s.split(1, 31, 0.5).is_none());
        let tail = s.split(1, 30, 0.5).unwrap();
        assert_eq!((writer.end(), tail.start, tail.end()), (184, 185, 199));
        assert_eq!(s.downloaded.load(Ordering::Relaxed), 60);
        assert_eq!(tail.downloaded.load(Ordering::Relaxed), 0);
        assert_eq!(writer.reserve(40, 199), (15, true));
        assert!(s.split(2, 0, 0.5).is_none());
    }

    #[test]
    fn split_rechecks_progress_on_retry() {
        let s = Segment::new(0, 0, 99);
        assert!(s.split(1, 2, 0.5).is_none());
        s.begin_body();
        s.reserve(70, 99);
        s.end_body();
        assert!(s.split(1, 2, 0.5).is_none());
        s.begin_body();
        let tail = s.split(1, 2, 0.5).unwrap();
        assert_eq!(tail.start, 50);
        assert_eq!(s.reserve(50, 49), (50, false));
    }

    #[test]
    fn shared_counter_visible_across_clones() {
        // 回归防护核心语义：clone 出去的任务副本与原对象共享同一计数。
        let original = Segment::new(0, 0, 999);
        let task_copy = original.clone();
        task_copy.downloaded.fetch_add(123, Ordering::Relaxed);
        assert_eq!(original.downloaded.load(Ordering::Relaxed), 123);
        original.downloaded.store(50, Ordering::Relaxed); // store 走同一 Arc
        assert_eq!(task_copy.downloaded.load(Ordering::Relaxed), 50);
    }
}
