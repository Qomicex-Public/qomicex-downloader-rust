// Copyright (C) 2026 Qomicex Launcher Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

mod common;
use common::{Behavior, MockServer};
use qomicex_downloader::{DownloadManager, DownloadOptions, DownloadTask, TaskState};
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};
use std::time::{Duration, Instant};

const MIB: u64 = 1024 * 1024;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "loopback throughput benchmark"]
async fn split_throughput() {
    let dir = std::env::temp_dir().join(format!("qomicex-split-perf-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let mut errors = 0;
    for (name, size, segment, slow, fast, tick, files) in [
        ("tail", 8, 4, 1, 6, 3000, 1),
        ("balanced", 8, 4, 4, 4, 3000, 1),
        ("late", 6, 6, 4, 4, 900, 1),
        ("ramp", 8, 8, 2, 2, 400, 1),
        ("batch", 4, 4, 4, 4, 300, 12),
    ] {
        for run in 1..=5 {
            let sent = Arc::new(AtomicU64::new(0));
            let server = MockServer::start(
                (size * MIB) as usize,
                Behavior {
                    throttle: Some((slow * MIB, fast * MIB)),
                    throttle_skip_first: true,
                    metered_ranges: Some(sent.clone()),
                    ..Default::default()
                },
            )
            .await;
            let m = DownloadManager::new(
                DownloadOptions {
                    split_threshold: 1024,
                    segment_size: segment * MIB,
                    max_segments: 4,
                    max_total_segments: 8,
                    split_sample_interval: Duration::from_millis(tick),
                    ..Default::default()
                },
                8,
            );
            let start = Instant::now();
            let jobs: Vec<_> = (0..files)
                .map(|i| {
                    let path = dir.join(format!("{name}-{run}-{i}"));
                    (
                        m.add(DownloadTask::new(server.url("file"), path.clone())),
                        path,
                    )
                })
                .collect();
            let mut samples = Vec::new();
            let mut last = (start, 0);
            let mut progress = vec![0; jobs.len()];
            let mut invalid = false;
            loop {
                let mut done = true;
                let mut bytes = 0;
                for ((id, _), prev) in jobs.iter().zip(&mut progress) {
                    let state = m.state(*id).await.unwrap();
                    assert!(!matches!(state, TaskState::Failed | TaskState::Cancelled));
                    done &= state == TaskState::Completed;
                    let actual = m.progress(*id).await.unwrap().downloaded;
                    invalid |= actual < *prev || actual > size * MIB;
                    *prev = actual;
                    bytes += actual;
                }
                let now = Instant::now();
                let dt = now.duration_since(last.0);
                if dt >= Duration::from_millis(100) {
                    samples.push(bytes.saturating_sub(last.1) as f64 / dt.as_secs_f64());
                    last = (now, bytes);
                }
                if done {
                    invalid |= bytes != files * size * MIB;
                    break;
                }
                assert!(start.elapsed() < Duration::from_secs(30));
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            if invalid {
                println!("INVALID_PROGRESS {name} {run}");
                errors += 1;
            }
            let elapsed = start.elapsed().as_secs_f64();
            let mean = samples.iter().sum::<f64>() / samples.len() as f64;
            let cv = (samples.iter().map(|v| (v - mean).powi(2)).sum::<f64>()
                / samples.len() as f64)
                .sqrt()
                / mean;
            m.shutdown().await;
            for (_, path) in jobs {
                assert!(std::fs::read(&path).unwrap() == *server.data);
                std::fs::remove_file(path).unwrap();
            }
            let worst_drop = samples
                .windows(2)
                .map(|pair| (pair[0] - pair[1]) / mean)
                .fold(0.0, f64::max);
            println!(
                "PERF {name} {run} {elapsed:.3} {:.2} {cv:.3} {} {} {worst_drop:.3}",
                (files * size) as f64 / elapsed,
                server.range_requests(),
                sent.load(Ordering::Relaxed)
                    .saturating_sub(files * size * MIB)
            );
        }
    }
    std::fs::remove_dir(dir).unwrap();
    assert_eq!(errors, 0, "invalid progress runs");
}
