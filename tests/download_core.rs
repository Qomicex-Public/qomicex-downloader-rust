// Copyright (C) 2026 Qomicex Launcher Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

mod common;

use std::collections::HashMap;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use common::{Behavior, MockServer};
use qomicex_downloader::{
    DownloadEvent, DownloadManager, DownloadOptions, DownloadTask, TaskState,
};
use tokio::sync::broadcast::{self, Receiver};

fn tmp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("qomicex-test-{tag}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn fast_opts() -> DownloadOptions {
    DownloadOptions {
        retry_base_delay: Duration::from_millis(10),
        split_sample_interval: Duration::from_millis(200),
        progress_throttle: Duration::from_millis(20),
        global_progress_interval: Duration::from_millis(50),
        ..Default::default()
    }
}

async fn wait_state(m: &DownloadManager, id: u64, want: TaskState, timeout: Duration) -> TaskState {
    let deadline = Instant::now() + timeout;
    loop {
        if let Ok(st) = m.state(id).await {
            if st == want {
                return st;
            }
        }
        if Instant::now() > deadline {
            return m.state(id).await.unwrap_or(TaskState::Failed);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// 轮询到任意终态（Completed/Failed/Cancelled）即返回，未到则返回当前状态。
/// 用于「失败→retry→再失败」的循环：不能用 `wait_state(..., Completed)`，否则
/// 每轮都会空等满超时窗口。
async fn wait_terminal(m: &DownloadManager, id: u64, timeout: Duration) -> TaskState {
    let deadline = Instant::now() + timeout;
    loop {
        if let Ok(st) = m.state(id).await {
            if matches!(
                st,
                TaskState::Completed | TaskState::Failed | TaskState::Cancelled
            ) {
                return st;
            }
        }
        if Instant::now() > deadline {
            return m.state(id).await.unwrap_or(TaskState::Failed);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn drain_events(rx: &mut Receiver<DownloadEvent>) -> Vec<DownloadEvent> {
    let mut out = Vec::new();
    loop {
        match rx.try_recv() {
            Ok(ev) => out.push(ev),
            Err(broadcast::error::TryRecvError::Lagged(_)) => continue,
            Err(_) => break,
        }
    }
    out
}

#[tokio::test]
async fn multipart_download() {
    let server = MockServer::start(2 * 1024 * 1024, Behavior::default()).await;
    let dir = tmp_dir("multipart");
    let dest = dir.join("big.bin");
    let mut opts = fast_opts();
    opts.segment_size = 256 * 1024;
    opts.split_threshold = 1024;
    let m = DownloadManager::new(opts, 2);
    let mut rx = m.subscribe();
    let id = m.add(DownloadTask::new(server.url("file"), dest.clone()));
    let st = wait_state(&m, id, TaskState::Completed, Duration::from_secs(20)).await;
    if st != TaskState::Completed {
        for ev in drain_events(&mut rx) {
            println!("EVENT: {ev:?}");
        }
    }
    assert_eq!(st, TaskState::Completed, "多段下载未完成");
    let got = std::fs::read(&dest).unwrap();
    assert_eq!(got, *server.data, "多段下载内容不一致");
    assert!(
        !dest.with_file_name("big.bin.part").exists(),
        ".part 应已被重命名"
    );
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn small_file_single_segment() {
    let server = MockServer::start(8 * 1024, Behavior::default()).await;
    let dir = tmp_dir("small");
    let dest = dir.join("small.bin");
    let m = DownloadManager::new(fast_opts(), 2);
    let id = m.add(DownloadTask::new(server.url("file"), dest.clone()));
    assert_eq!(
        wait_state(&m, id, TaskState::Completed, Duration::from_secs(10)).await,
        TaskState::Completed
    );
    assert_eq!(std::fs::read(&dest).unwrap(), *server.data);
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn norange_fallback_streamed() {
    // 慢速端点保证流式路径下载中有进度事件可观测
    // （回归防护：streamed 路径此前不上报进度，前端进度会卡 0% 直到完成）
    let server = MockServer::start(
        2 * 1024 * 1024,
        Behavior {
            no_range: true,
            throttle: Some((300_000, 5_000_000)),
            ..Default::default()
        },
    )
    .await;
    let dir = tmp_dir("norange");
    let dest = dir.join("norange.bin");
    let m = DownloadManager::new(fast_opts(), 2);
    let mut rx = m.subscribe();
    let id = m.add(DownloadTask::new(server.url("file"), dest.clone()));

    // 下载过程中应收到 downloaded > 0 且 speed_bps > 0 的进度事件
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let events = drain_events(&mut rx);
        if events.iter().any(|e| {
            matches!(e, DownloadEvent::Progress { downloaded, speed_bps, .. } if *downloaded > 0 && *speed_bps > 0)
        }) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "流式路径等待非零速度进度事件超时"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let st = wait_state(&m, id, TaskState::Completed, Duration::from_secs(30)).await;
    assert_eq!(st, TaskState::Completed, "无 Range 回退流式未完成");
    assert_eq!(
        std::fs::read(&dest).unwrap(),
        *server.data,
        "无 Range 回退流式内容不一致"
    );
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn chunked_streamed() {
    let server = MockServer::start(
        512 * 1024,
        Behavior {
            chunked: true,
            ..Default::default()
        },
    )
    .await;
    let dir = tmp_dir("chunked");
    let dest = dir.join("chunked.bin");
    let m = DownloadManager::new(fast_opts(), 2);
    let id = m.add(DownloadTask::new(server.url("file"), dest.clone()));
    assert_eq!(
        wait_state(&m, id, TaskState::Completed, Duration::from_secs(15)).await,
        TaskState::Completed
    );
    assert_eq!(
        std::fs::read(&dest).unwrap(),
        *server.data,
        "chunked 流式内容不一致"
    );
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn flaky_segment_retry() {
    let server = MockServer::start(
        1024 * 1024,
        Behavior {
            flaky: Some(3),
            ..Default::default()
        },
    )
    .await;
    let dir = tmp_dir("flaky");
    let dest = dir.join("flaky.bin");
    let m = DownloadManager::new(fast_opts(), 2);
    let mut rx = m.subscribe();
    let id = m.add(DownloadTask::new(server.url("flaky"), dest.clone()));
    assert_eq!(
        wait_state(&m, id, TaskState::Completed, Duration::from_secs(20)).await,
        TaskState::Completed
    );
    assert_eq!(
        std::fs::read(&dest).unwrap(),
        *server.data,
        "flaky 重试后内容不一致"
    );
    assert!(
        server.flaky_requests() >= 4,
        "应至少经历 3 次失败 + 1 次成功"
    );
    let events = drain_events(&mut rx);
    assert!(
        events.iter().any(|e| matches!(e, DownloadEvent::Log { level: qomicex_downloader::LogLevel::Warn, message } if message.contains("重试"))),
        "应产生重试日志"
    );
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn http_404_fails() {
    let server = MockServer::start(1024, Behavior::default()).await;
    let dir = tmp_dir("404");
    let dest = dir.join("missing.bin");
    let m = DownloadManager::new(fast_opts(), 2);
    let id = m.add(DownloadTask::new(server.url("status404"), dest.clone()));
    assert_eq!(
        wait_state(&m, id, TaskState::Failed, Duration::from_secs(10)).await,
        TaskState::Failed
    );
    assert!(!dest.exists(), "404 不应产生目标文件");
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn pause_resume_keeps_part() {
    // 慢速端点保证下载进行中有进度事件可观测
    let server = MockServer::start(
        2 * 1024 * 1024,
        Behavior {
            throttle: Some((300_000, 5_000_000)),
            ..Default::default()
        },
    )
    .await;
    let dir = tmp_dir("pause");
    let dest = dir.join("resume.bin");
    let m = DownloadManager::new(fast_opts(), 2);
    let mut rx = m.subscribe();
    let id = m.add(DownloadTask::new(server.url("throttle"), dest.clone()));

    // 等部分数据到达
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let events = drain_events(&mut rx);
        let some = events
            .iter()
            .any(|e| matches!(e, DownloadEvent::Progress { downloaded, .. } if *downloaded > 0));
        if some {
            break;
        }
        assert!(Instant::now() < deadline, "等待进度事件超时");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    m.pause(id).await.unwrap();
    assert_eq!(m.state(id).await.unwrap(), TaskState::Paused);
    let part = dest.with_file_name("resume.bin.part");
    assert!(part.exists(), "暂停后 .part 应保留");
    let part_size = std::fs::metadata(&part).unwrap().len();
    assert!(
        part_size > 0 && part_size < 2 * 1024 * 1024,
        "暂停时应已下载部分数据"
    );

    m.resume(id).await.unwrap();
    assert_eq!(
        wait_state(&m, id, TaskState::Completed, Duration::from_secs(20)).await,
        TaskState::Completed
    );
    assert_eq!(
        std::fs::read(&dest).unwrap(),
        *server.data,
        "断点续传内容不一致"
    );
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn cancel_deletes_part() {
    // 慢速端点保证下载进行中有进度事件可观测
    let server = MockServer::start(
        2 * 1024 * 1024,
        Behavior {
            throttle: Some((300_000, 5_000_000)),
            ..Default::default()
        },
    )
    .await;
    let dir = tmp_dir("cancel");
    let dest = dir.join("cancel.bin");
    let m = DownloadManager::new(fast_opts(), 2);
    let mut rx = m.subscribe();
    let id = m.add(DownloadTask::new(server.url("throttle"), dest.clone()));
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let events = drain_events(&mut rx);
        let some = events
            .iter()
            .any(|e| matches!(e, DownloadEvent::Progress { downloaded, .. } if *downloaded > 0));
        if some {
            break;
        }
        assert!(Instant::now() < deadline, "等待进度事件超时");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    m.cancel(id).await.unwrap();
    assert_eq!(m.state(id).await.unwrap(), TaskState::Cancelled);
    assert!(!dest.exists());
    assert!(
        !dest.with_file_name("cancel.bin.part").exists(),
        "取消后 .part 应删除"
    );
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn queue_concurrency_limit() {
    let server = MockServer::start(512 * 1024, Behavior::default()).await;
    let dir = tmp_dir("queue");
    let m = DownloadManager::new(fast_opts(), 2);
    let mut rx = m.subscribe();
    let ids: Vec<u64> = (0..3)
        .map(|i| {
            let dest = dir.join(format!("f{i}.bin"));
            m.add(DownloadTask::new(server.url("file"), dest))
        })
        .collect();

    // 从事件流统计同时下载中的最大任务数
    let mut running: std::collections::HashMap<u64, bool> = HashMap::new();
    let mut max_active = 0;
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        for ev in drain_events(&mut rx) {
            if let DownloadEvent::StateChanged { id, state, .. } = ev {
                match state {
                    TaskState::Downloading => {
                        running.insert(id, true);
                    }
                    TaskState::Completed | TaskState::Failed | TaskState::Cancelled => {
                        running.insert(id, false);
                    }
                    _ => {}
                }
            }
        }
        max_active = max_active.max(running.values().filter(|v| **v).count());
        let mut done = true;
        for id in &ids {
            if !matches!(m.state(*id).await, Ok(TaskState::Completed)) {
                done = false;
            }
        }
        if done {
            break;
        }
        assert!(Instant::now() < deadline, "队列任务超时未完成");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(max_active <= 2, "同时下载任务数应 ≤ 2，实际 {max_active}");
    for i in 0..3 {
        assert_eq!(
            std::fs::read(dir.join(format!("f{i}.bin"))).unwrap(),
            *server.data
        );
    }
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn watchdog_rebuilds_stalled_segment() {
    let server = MockServer::start(
        512 * 1024,
        Behavior {
            stall: Some(Duration::from_secs(3)),
            ..Default::default()
        },
    )
    .await;
    let dir = tmp_dir("watchdog");
    let dest = dir.join("stall.bin");
    let mut opts = fast_opts();
    opts.watchdog_idle_timeout = Duration::from_millis(300);
    opts.max_segments = 1; // 禁用动态拆分，让看门狗是唯一重建途径
    let m = DownloadManager::new(opts, 2);
    let mut rx = m.subscribe();
    let id = m.add(DownloadTask::new(server.url("stall-once"), dest.clone()));
    assert_eq!(
        wait_state(&m, id, TaskState::Completed, Duration::from_secs(20)).await,
        TaskState::Completed
    );
    assert_eq!(
        std::fs::read(&dest).unwrap(),
        *server.data,
        "看门狗重建后内容不一致"
    );
    let events = drain_events(&mut rx);
    assert!(
        events
            .iter()
            .any(|e| matches!(e, DownloadEvent::Log { message, .. } if message.contains("看门狗"))),
        "应产生看门狗重建日志"
    );
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn slow_segment_rebuild_does_not_consume_retry_budget() {
    // 连接 1 慢（100KB/s）、后续连接快（5MB/s）。慢段应触发 L1 软重启并换到快连接，
    // 但绝不能扣 max_retries：这里 max_retries=0、segment_rounds=1，一旦走 Retryable
    // 分支就会直接失败。Completed 即证明 L1 预算独立。
    let server = MockServer::start(
        2 * 1024 * 1024,
        Behavior {
            throttle: Some((50_000, 500_000)),
            throttle_skip_first: true,
            ..Default::default()
        },
    )
    .await;
    let dir = tmp_dir("l1-rebuild");
    let dest = dir.join("l1.bin");
    let mut opts = fast_opts();
    opts.segment_size = 1024 * 1024;
    opts.split_threshold = 0;
    opts.max_segments = 2;
    opts.max_total_segments = 4;
    opts.max_retries = 0;
    opts.segment_rounds = 1;
    opts.watchdog_idle_timeout = Duration::from_secs(10);
    opts.watchdog_first_byte_timeout = Duration::from_secs(5);
    opts.watchdog_rebuild_min_runtime = Duration::from_millis(500);
    opts.watchdog_rebuild_min_bytes = 1024;
    opts.watchdog_rebuild_slow_duration = Duration::from_secs(1);
    opts.watchdog_rebuild_ratio = 0.5;
    opts.watchdog_rebuild_limit = 2;
    opts.watchdog_rebuild_cooldown = Duration::from_millis(10);
    let m = DownloadManager::new(opts, 1);
    let mut rx = m.subscribe();
    let logs = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let logs_task = {
        let logs = logs.clone();
        tokio::spawn(async move {
            loop {
                match rx.recv().await {
                    Ok(DownloadEvent::Log { message, .. }) => {
                        logs.lock().unwrap().push(message);
                    }
                    Ok(_) => {}
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(_) => break,
                }
            }
        })
    };
    let id = m.add(DownloadTask::new(server.url("file"), dest.clone()));
    let st = wait_state(&m, id, TaskState::Completed, Duration::from_secs(60)).await;
    logs_task.abort();
    let logs = logs.lock().unwrap().clone();
    let bytes = std::fs::read(&dest).unwrap_or_default();
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(
        st,
        TaskState::Completed,
        "慢段软重启不应扣重试预算；日志: {logs:#?}"
    );
    assert_eq!(bytes, *server.data, "内容一致");
    assert!(
        logs.iter().any(|m| m.contains("type=L1_rebuild")),
        "应产生 L1 软重启日志；日志: {logs:#?}"
    );
}

#[tokio::test]
async fn failure_detail_contains_url_and_status() {
    let server = MockServer::start(
        1024,
        Behavior {
            status404: true,
            ..Default::default()
        },
    )
    .await;
    let dir = tmp_dir("fail-detail");
    let dest = dir.join("missing.bin");
    let mut opts = fast_opts();
    opts.max_retries = 0;
    opts.segment_rounds = 1;
    let m = DownloadManager::new(opts, 1);
    let url = server.url("file");
    let id = m.add(DownloadTask::new(url.clone(), dest));
    assert_eq!(
        wait_state(&m, id, TaskState::Failed, Duration::from_secs(20)).await,
        TaskState::Failed
    );
    let detail = m.last_error(id).await.unwrap_or_default();
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
    assert!(detail.contains("404"), "失败原因应含状态码: {detail}");
    assert!(detail.contains(&url), "失败原因应含 URL: {detail}");
}

#[tokio::test]
async fn tail_rescue_runs_once_and_keeps_exact_progress() {
    let server = MockServer::start(
        4 << 20,
        Behavior {
            throttle: Some((192 << 10, 3 << 20)),
            throttle_skip_first: true,
            metered_ranges: Some(Default::default()),
            ..Default::default()
        },
    )
    .await;
    let dir = tmp_dir("tail-rescue");
    let dest = dir.join("tail.bin");
    let m = DownloadManager::new(
        DownloadOptions {
            split_threshold: 1024,
            segment_size: 1 << 20,
            max_segments: 4,
            ..fast_opts()
        },
        1,
    );
    let mut rx = m.subscribe();
    let id = m.add(DownloadTask::new(server.url("file"), dest.clone()));
    assert_eq!(
        wait_terminal(&m, id, Duration::from_secs(10)).await,
        TaskState::Completed
    );
    let logs = drain_events(&mut rx);
    assert_eq!(logs.iter().filter(|e|matches!(e, DownloadEvent::Log {message,..} if message.contains("tail_rescue=true"))).count(),1);
    assert_eq!(server.range_requests(), 5);
    assert_eq!(
        m.progress(id).await.unwrap().downloaded,
        server.data.len() as u64
    );
    assert_eq!(std::fs::read(dest).unwrap(), *server.data);
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn failed_redirect_reports_landing_origin_without_path() {
    let target = MockServer::start(1024, Behavior::default()).await;
    let source = MockServer::start(
        1024,
        Behavior {
            redirect_to: Some(target.url("status404")),
            ..Default::default()
        },
    )
    .await;
    let dir = tmp_dir("stats-redirect");
    let m = DownloadManager::new(fast_opts(), 1);
    let mut rx = m.subscribe();
    let id = m.add(DownloadTask::new(source.url("redir"), dir.join("file")));
    assert_eq!(
        wait_terminal(&m, id, Duration::from_secs(5)).await,
        TaskState::Failed
    );
    let logs = drain_events(&mut rx);
    assert!(logs.iter().any(|event| matches!(event,DownloadEvent::Log{message,..}
        if message.contains("[origin_stats]") && message.contains(&target.url("")) && !message.contains("status404"))));
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn origin_summary_separates_ports_and_excludes_query_and_path() {
    let servers = [
        MockServer::start(1024, Behavior::default()).await,
        MockServer::start(1024, Behavior::default()).await,
    ];
    let dir = tmp_dir("stats-port");
    let m = DownloadManager::new(fast_opts(), 1);
    let mut rx = m.subscribe();
    for (i, port) in [0, 0, 1].into_iter().enumerate() {
        let id = m.add(DownloadTask::new(
            servers[port].url("private-file?token=sample"),
            dir.join(i.to_string()),
        ));
        assert_eq!(
            wait_terminal(&m, id, Duration::from_secs(5)).await,
            TaskState::Completed
        );
        let msg = drain_events(&mut rx)
            .into_iter()
            .find_map(|e| match e {
                DownloadEvent::Log { message, .. } if message.contains("[origin_stats]") => {
                    Some(message)
                }
                _ => None,
            })
            .unwrap();
        assert!(msg.contains(if i == 1 { "requests=2 " } else { "requests=1 " }));
        assert!(!msg.contains("private-file") && !msg.contains("token") && !msg.contains("sample"));
    }
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn dynamic_split_on_speedup() {
    let server = MockServer::start(
        4 * 1024 * 1024,
        Behavior {
            throttle: Some((500_000, 5_000_000)),
            ..Default::default()
        },
    )
    .await;
    let dir = tmp_dir("split");
    let dest = dir.join("split.bin");
    let mut opts = fast_opts();
    opts.split_threshold = 0; // 总是分片
    opts.segment_size = 4 * 1024 * 1024; // 初始单段
    opts.max_segments = 4;
    let m = DownloadManager::new(opts, 2);
    let mut rx = m.subscribe();
    let id = m.add(DownloadTask::new(server.url("throttle"), dest.clone()));
    assert_eq!(
        wait_state(&m, id, TaskState::Completed, Duration::from_secs(30)).await,
        TaskState::Completed
    );
    assert_eq!(
        std::fs::read(&dest).unwrap(),
        *server.data,
        "动态拆分后内容不一致"
    );
    let events = drain_events(&mut rx);
    let max_seg = events
        .iter()
        .filter_map(|e| match e {
            DownloadEvent::Progress {
                active_segments, ..
            } => Some(*active_segments),
            _ => None,
        })
        .max()
        .unwrap_or(0);
    assert!(max_seg >= 2, "应发生过动态拆分，最大并发段数 {max_seg} < 2");
    assert!(
        events.iter().any(|e| matches!(
            e,
            DownloadEvent::Log { message, .. }
                if message.contains(&format!("[task {id}]")) && message.contains("动态拆分")
        )),
        "动态拆分日志应带任务 id；事件: {events:?}"
    );
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn global_progress_and_log_events() {
    let server = MockServer::start(256 * 1024, Behavior::default()).await;
    let dir = tmp_dir("global");
    let dest = dir.join("g.bin");
    let m = DownloadManager::new(fast_opts(), 2);
    let mut rx = m.subscribe();
    let id = m.add(DownloadTask::new(server.url("file"), dest.clone()));
    assert_eq!(
        wait_state(&m, id, TaskState::Completed, Duration::from_secs(15)).await,
        TaskState::Completed
    );
    let events = drain_events(&mut rx);
    assert!(
        events
            .iter()
            .any(|e| matches!(e, DownloadEvent::GlobalProgress { .. })),
        "应收到全局聚合进度事件"
    );
    assert!(
        events
            .iter()
            .any(|e| matches!(e, DownloadEvent::Log { .. })),
        "应收到日志事件"
    );
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn mirror_fallback_on_primary_failure() {
    // 主 URL 指向 404，镜像指向正常文件 → 探测失败后切换镜像成功
    let server = MockServer::start(256 * 1024, Behavior::default()).await;
    let dir = tmp_dir("mirror");
    let dest = dir.join("m.bin");
    let m = DownloadManager::new(fast_opts(), 2);
    let id = m.add(
        DownloadTask::new(server.url("status404"), dest.clone()).with_mirrors([server.url("file")]),
    );
    assert_eq!(
        wait_state(&m, id, TaskState::Completed, Duration::from_secs(15)).await,
        TaskState::Completed
    );
    assert_eq!(
        std::fs::read(&dest).unwrap(),
        *server.data,
        "镜像回退后内容不一致"
    );
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn custom_headers_applied() {
    let server = MockServer::start(64 * 1024, Behavior::default()).await;
    let dir = tmp_dir("headers");
    let dest = dir.join("h.bin");
    let mut opts = fast_opts();
    opts.headers = vec![("X-Global".into(), "1".into())];
    let m = DownloadManager::new(opts, 2);
    let id =
        m.add(DownloadTask::new(server.url("file"), dest.clone()).with_header("X-Task", "yes"));
    assert_eq!(
        wait_state(&m, id, TaskState::Completed, Duration::from_secs(15)).await,
        TaskState::Completed
    );
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn streamed_retry_does_not_accumulate() {
    // 无 Range + 首次 GET 500 → 流式重试成功后文件不叠加
    let server = MockServer::start(
        512 * 1024,
        Behavior {
            no_range: true,
            flaky: Some(1),
            ..Default::default()
        },
    )
    .await;
    let dir = tmp_dir("stream-retry");
    let dest = dir.join("sr.bin");
    let m = DownloadManager::new(fast_opts(), 2);
    let id = m.add(DownloadTask::new(server.url("flaky"), dest.clone()));
    assert_eq!(
        wait_state(&m, id, TaskState::Completed, Duration::from_secs(20)).await,
        TaskState::Completed
    );
    let got = std::fs::read(&dest).unwrap();
    assert_eq!(
        got.len(),
        server.data.len(),
        "流式重试后文件不应叠加（大小必须一致）"
    );
    assert_eq!(got, *server.data, "流式重试后内容不一致");
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn lie_range_degrades_immediately_and_flips_host_cache() {
    // 回归防护（dpdns.org 镜像实测行为）：HEAD 宣称 Accept-Ranges: bytes，
    // GET+Range 却返回全文件 200。修复前：每段空转 max_retries 次重试后才降级，
    // 且同主机后续文件重复探测重复踩坑；修复后：首个 200 立即放弃分片转整文件，
    // 并把主机探测缓存翻为 false，后续文件直接走流式。
    let server = MockServer::start(
        2 * 1024 * 1024,
        Behavior {
            lie_range: true,
            ..Default::default()
        },
    )
    .await;
    let dir = tmp_dir("lie-range");
    let mut opts = fast_opts();
    opts.split_threshold = 1024;
    opts.segment_size = 256 * 1024;
    let m = DownloadManager::new(opts, 2);
    let mut rx = m.subscribe();

    // 文件 1：分片请求收到全文件 200 后必须立即降级，不允许出现 Range 重试
    let dest1 = dir.join("lr1.bin");
    let id1 = m.add(DownloadTask::new(server.url("file"), dest1.clone()));
    assert_eq!(
        wait_state(&m, id1, TaskState::Completed, Duration::from_secs(20)).await,
        TaskState::Completed,
        "lie_range 主机下载未完成"
    );
    assert_eq!(std::fs::read(&dest1).unwrap(), *server.data);
    let logs1 = drain_events(&mut rx);
    assert!(
        !logs1
            .iter()
            .any(|e| matches!(e, DownloadEvent::Log { message, .. }
            if message.contains("重试（服务器忽略 Range 请求）"))),
        "服务器忽略 Range 时不应发生段重试: {logs1:?}"
    );

    // 文件 2：同主机的「谎报 Range」结论必须复用——不再切分片，直接流式落盘。
    // 断言落在请求形态上（而不是日志文案）：文件 2 不应再产生任何 Range 请求。
    let ranges_before = server.range_requests();
    let dest2 = dir.join("lr2.bin");
    let id2 = m.add(DownloadTask::new(server.url("file"), dest2.clone()));
    assert_eq!(
        wait_state(&m, id2, TaskState::Completed, Duration::from_secs(20)).await,
        TaskState::Completed
    );
    assert_eq!(std::fs::read(&dest2).unwrap(), *server.data);
    assert_eq!(
        server.range_requests(),
        ranges_before,
        "同主机第二个文件不应再发 Range 请求（缓存应已翻转为不支持分片）"
    );
    assert_eq!(
        server.head_requests(),
        0,
        "新契约下不应为每个文件单独发 HEAD 探测"
    );

    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn retry_after_failure_recovers() {
    // 前 5 次 GET 失败 + 禁止自动重试 → 任务 Failed → retry 直到服务器恢复 → Completed
    let server = MockServer::start(
        256 * 1024,
        Behavior {
            flaky: Some(5),
            ..Default::default()
        },
    )
    .await;
    let dir = tmp_dir("retry");
    let dest = dir.join("r.bin");
    let m = DownloadManager::new(fast_opts(), 2);
    let id = m.add(DownloadTask::new(server.url("flaky"), dest.clone()).with_max_retries(0));
    assert_eq!(
        wait_state(&m, id, TaskState::Failed, Duration::from_secs(20)).await,
        TaskState::Failed
    );
    // 新契约：探测已并入下载请求，失败阶段只消耗 1 次 GET（max_retries=0 时不重试）。
    assert_eq!(
        server.flaky_requests(),
        1,
        "max_retries=0 时只应尝试 1 次 GET（不再有额外的探测请求）"
    );
    assert_eq!(server.head_requests(), 0, "不应发 HEAD 探测");

    m.retry(id).await.unwrap();
    assert_eq!(m.state(id).await.unwrap(), TaskState::Queued);
    // 服务器前 5 次 GET 失败；失败阶段已消耗 1 次，需 retry 若干次直到恢复。
    // 每次只轮询到「终态」而不是死等 Completed——否则每轮固定耗掉整个超时窗口。
    let mut recovered = false;
    let deadline = Instant::now() + Duration::from_secs(60);
    while Instant::now() < deadline {
        let st = wait_terminal(&m, id, Duration::from_secs(10)).await;
        if st == TaskState::Completed {
            recovered = true;
            break;
        }
        if st == TaskState::Failed {
            m.retry(id).await.unwrap();
        } else {
            panic!("retry 后出现意外状态 {st:?}");
        }
    }
    assert!(recovered, "retry 后应最终恢复完成");
    assert_eq!(
        std::fs::read(&dest).unwrap(),
        *server.data,
        "retry 后内容不一致"
    );
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn sha256_verifies_content() {
    use sha2::{Digest, Sha256};
    let server = MockServer::start(512 * 1024, Behavior::default()).await;
    let digest: [u8; 32] = Sha256::digest(&server.data[..]).into();
    let dir = tmp_dir("sha-ok");
    let dest = dir.join("s.bin");
    let m = DownloadManager::new(fast_opts(), 2);
    let id = m.add(DownloadTask::new(server.url("file"), dest.clone()).with_sha256(digest));
    assert_eq!(
        wait_state(&m, id, TaskState::Completed, Duration::from_secs(20)).await,
        TaskState::Completed
    );
    assert_eq!(std::fs::read(&dest).unwrap(), *server.data);
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn sha256_mismatch_fails_after_redownload() {
    let server = MockServer::start(256 * 1024, Behavior::default()).await;
    let dir = tmp_dir("sha-bad");
    let dest = dir.join("sbad.bin");
    let m = DownloadManager::new(fast_opts(), 2);
    let mut rx = m.subscribe();
    let wrong = [0xABu8; 32];
    let id = m.add(DownloadTask::new(server.url("file"), dest.clone()).with_sha256(wrong));
    assert_eq!(
        wait_state(&m, id, TaskState::Failed, Duration::from_secs(30)).await,
        TaskState::Failed
    );
    assert!(!dest.exists(), "校验失败不应留下目标文件");
    assert!(
        !dest.with_file_name("sbad.bin.part").exists(),
        "校验失败应清理 .part"
    );
    let events = drain_events(&mut rx);
    assert!(
        events.iter().any(
            |e| matches!(e, DownloadEvent::Log { message, .. } if message.contains("内容校验失败"))
        ),
        "应产生内容校验失败后的重下日志"
    );
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn sha1_verifies_content() {
    use sha1::{Digest, Sha1};
    let server = MockServer::start(512 * 1024, Behavior::default()).await;
    let digest: [u8; 20] = Sha1::digest(&server.data[..]).into();
    let dir = tmp_dir("sha1-ok");
    let dest = dir.join("s1.bin");
    let m = DownloadManager::new(fast_opts(), 2);
    let id = m.add(DownloadTask::new(server.url("file"), dest.clone()).with_sha1(digest));
    assert_eq!(
        wait_state(&m, id, TaskState::Completed, Duration::from_secs(20)).await,
        TaskState::Completed
    );
    assert_eq!(std::fs::read(&dest).unwrap(), *server.data);
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// 主源给了字节但内容不符（镜像 200 + 错误 body 的真实形态）时，必须换到下一个源重下，
/// 而不是在同一源上把重试预算烧完。修复前 SHA-1 不参与校验，坏字节会被静默落盘。
#[tokio::test]
async fn sha1_mismatch_switches_to_mirror() {
    use sha1::{Digest, Sha1};
    let bad = MockServer::start(256 * 1024, Behavior::default()).await;
    let good = MockServer::start(512 * 1024, Behavior::default()).await;
    let digest: [u8; 20] = Sha1::digest(&good.data[..]).into();
    let dir = tmp_dir("sha1-mirror");
    let dest = dir.join("mirror.bin");
    let m = DownloadManager::new(fast_opts(), 2);
    let mut rx = m.subscribe();
    let id = m.add(
        DownloadTask::new(bad.url("file"), dest.clone())
            .with_sha1(digest)
            .with_mirrors(vec![good.url("file")]),
    );
    assert_eq!(
        wait_state(&m, id, TaskState::Completed, Duration::from_secs(30)).await,
        TaskState::Completed
    );
    assert_eq!(
        std::fs::read(&dest).unwrap(),
        *good.data,
        "换源后必须落地正确内容"
    );
    let events = drain_events(&mut rx);
    assert!(
        events.iter().any(
            |e| matches!(e, DownloadEvent::Log { message, .. } if message.contains("切换镜像"))
        ),
        "校验失败应触发换源而非原地重试"
    );
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn expected_size_mismatch_fails_without_leaving_file() {
    let server = MockServer::start(256 * 1024, Behavior::default()).await;
    let dir = tmp_dir("size-bad");
    let dest = dir.join("size.bin");
    let m = DownloadManager::new(fast_opts(), 2);
    let id =
        m.add(DownloadTask::new(server.url("file"), dest.clone()).with_expected_size(512 * 1024));
    assert_eq!(
        wait_state(&m, id, TaskState::Failed, Duration::from_secs(30)).await,
        TaskState::Failed
    );
    assert!(!dest.exists(), "大小不符不应留下目标文件");
    assert!(!dest.with_file_name("size.bin.part").exists());
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// 回归：下载源是纯重定向器（无 Range → 302，带 Range → 404）时，必须在探测解析出
/// 的真实地址上分段下载。
///
/// 修复前：探测跟随重定向、看到落地主机的 `Accept-Ranges` 而判定支持分段，但传输阶段
/// 仍拿原始 URL 发 Range 请求 → 每段 404 → 重试耗尽 → 降级整文件。表现为进度长时间
/// 停在 0%，然后瞬间 100%（CurseForge edge.forgecdn.net 的真实症状）。
#[tokio::test]
async fn streamed_retry_resumes_with_range() {
    let server = MockServer::start(
        64 * 1024,
        Behavior {
            stall: Some(Duration::from_secs(3)),
            ..Default::default()
        },
    )
    .await;
    let dir = tmp_dir("stream-resume");
    let dest = dir.join("sr.bin");
    let mut opts = fast_opts();
    opts.watchdog_idle_timeout = Duration::from_millis(300);
    let m = DownloadManager::new(opts, 1);
    let id = m.add(DownloadTask::new(server.url("stall-once"), dest.clone()));
    assert_eq!(
        wait_state(&m, id, TaskState::Completed, Duration::from_secs(10)).await,
        TaskState::Completed
    );
    assert_eq!(std::fs::read(&dest).unwrap(), *server.data);
    assert!(
        server.range_requests() >= 1,
        "流式失败重试应携带 Range 续传，实测 range_requests={}",
        server.range_requests()
    );
    assert_eq!(server.plain_gets(), 1, "首请求应为无 Range 的流式嗅探/下载");
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn streamed_retry_without_range_restarts_from_zero() {
    let server = MockServer::start(
        64 * 1024,
        Behavior {
            no_range: true,
            stall: Some(Duration::from_secs(3)),
            ..Default::default()
        },
    )
    .await;
    let dir = tmp_dir("stream-no-range");
    let dest = dir.join("snr.bin");
    let mut opts = fast_opts();
    opts.watchdog_idle_timeout = Duration::from_millis(300);
    let m = DownloadManager::new(opts, 1);
    let id = m.add(DownloadTask::new(server.url("stall-once"), dest.clone()));
    assert_eq!(
        wait_state(&m, id, TaskState::Completed, Duration::from_secs(10)).await,
        TaskState::Completed
    );
    assert_eq!(std::fs::read(&dest).unwrap(), *server.data);
    assert_eq!(
        server.range_requests(),
        0,
        "服务器不支持 Range 时不应携带 Range 请求"
    );
    assert!(server.plain_gets() >= 2, "无 Range 条件应从 0 重下");
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn streamed_retry_chunked_without_length_does_not_resume() {
    let server = MockServer::start(
        64 * 1024,
        Behavior {
            chunked: true,
            stall: Some(Duration::from_secs(3)),
            ..Default::default()
        },
    )
    .await;
    let dir = tmp_dir("stream-chunked");
    let dest = dir.join("sc.bin");
    let mut opts = fast_opts();
    opts.watchdog_idle_timeout = Duration::from_millis(300);
    let m = DownloadManager::new(opts, 1);
    let id = m.add(DownloadTask::new(server.url("stall-once"), dest.clone()));
    assert_eq!(
        wait_state(&m, id, TaskState::Completed, Duration::from_secs(10)).await,
        TaskState::Completed
    );
    assert_eq!(std::fs::read(&dest).unwrap(), *server.data);
    assert_eq!(
        server.range_requests(),
        0,
        "chunked 无总长不应续传，也不能发送 Range"
    );
    assert!(server.plain_gets() >= 2, "chunked 重试应从 0 重下");
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn known_size_h1_skips_discarded_sniff_get() {
    let server = MockServer::start(2 * 1024 * 1024, Behavior::default()).await;
    let dir = tmp_dir("skip-sniff");
    let mut opts = fast_opts();
    opts.h1_parallel_hosts = vec!["127.0.0.1".to_string()];
    let m = DownloadManager::new(opts, 2);

    // 小文件先填充该主机的 Range 探测缓存。
    let prime = dir.join("prime.bin");
    let prime_id = m.add(DownloadTask::new(server.url("file"), prime.clone()));
    assert_eq!(
        wait_state(&m, prime_id, TaskState::Completed, Duration::from_secs(20)).await,
        TaskState::Completed
    );
    let plain_before = server.plain_gets();
    let range_before = server.range_requests();

    let dest = dir.join("big.bin");
    let id = m.add(
        DownloadTask::new(server.url("file"), dest.clone())
            .with_expected_size(server.data.len() as u64),
    );
    assert_eq!(
        wait_state(&m, id, TaskState::Completed, Duration::from_secs(30)).await,
        TaskState::Completed
    );
    assert_eq!(std::fs::read(&dest).unwrap(), *server.data);
    assert_eq!(
        server.plain_gets(),
        plain_before,
        "已知大小且 H1/Range 可用时应跳过嗅探 GET"
    );
    assert!(
        server.range_requests() > range_before,
        "应直接进入分片 Range 请求"
    );
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn redirect_to_h1_host_learns_source_and_avoids_resend() {
    let landing = MockServer::start_on("127.0.0.2", 8 * 1024, Behavior::default()).await;
    let landing_url = landing.url("/file");
    let source = MockServer::start(
        8 * 1024,
        Behavior {
            redirect_to: Some(landing_url),
            ..Default::default()
        },
    )
    .await;
    let dir = tmp_dir("h1-learn");
    let opts = DownloadOptions {
        h1_parallel_hosts: vec!["127.0.0.2".to_string()],
        max_retries: 0,
        segment_rounds: 1,
        ..fast_opts()
    };
    let m = DownloadManager::new(opts, 2);
    let mut rx = m.subscribe();

    let dest = dir.join("learn.bin");
    let id = m.add(DownloadTask::new(source.url("/redir"), dest.clone()));
    assert_eq!(
        wait_state(&m, id, TaskState::Completed, Duration::from_secs(20)).await,
        TaskState::Completed
    );
    assert_eq!(std::fs::read(&dest).unwrap(), *landing.data);
    let events = drain_events(&mut rx);
    assert!(
        events.iter().any(
            |e| matches!(e, DownloadEvent::Log { message, .. } if message.contains("重定向落地 H1 主机"))
        ),
        "应记录重定向落地 H1 主机的学习日志"
    );
    assert_eq!(
        source.plain_gets(),
        2,
        "未知重定向源首次应经 H2 后再用 H1 重发一次（2 次 GET /redir）"
    );
    assert_eq!(landing.plain_gets(), 2, "落地主机对应收到 2 次请求");

    // 同源后续任务应直接走 H1，不再多打一次 302。
    let dest2 = dir.join("learn2.bin");
    let id2 = m.add(DownloadTask::new(source.url("/redir"), dest2.clone()));
    assert_eq!(
        wait_state(&m, id2, TaskState::Completed, Duration::from_secs(20)).await,
        TaskState::Completed
    );
    assert_eq!(std::fs::read(&dest2).unwrap(), *landing.data);
    assert_eq!(
        source.plain_gets(),
        3,
        "学习后同源第二个任务应一次命中，不再重发"
    );
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn known_h1_redirect_source_is_not_resent() {
    let server = MockServer::start_on("127.0.0.2", 8 * 1024, Behavior::default()).await;
    let url = server.url("/redir");
    let dir = tmp_dir("h1-known");
    let dest = dir.join("known.bin");
    let opts = DownloadOptions {
        h1_parallel_hosts: vec!["127.0.0.2".to_string()],
        max_retries: 0,
        segment_rounds: 1,
        ..fast_opts()
    };
    let m = DownloadManager::new(opts, 1);
    let id = m.add(DownloadTask::new(url, dest.clone()));
    assert_eq!(
        wait_state(&m, id, TaskState::Completed, Duration::from_secs(20)).await,
        TaskState::Completed
    );
    assert_eq!(std::fs::read(&dest).unwrap(), *server.data);
    assert_eq!(
        server.plain_gets(),
        2,
        "列表内 H1 源只应发生 302 + 落地 GET，不触发 H1 重发"
    );
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn failover_from_404_primary_to_h1_mirror() {
    let primary_srv = MockServer::start(8 * 1024, Behavior::default()).await;
    let mirror = MockServer::start_on("127.0.0.2", 8 * 1024, Behavior::default()).await;
    let primary = primary_srv.url("/status404");
    let mirror_url = mirror.url("/file");
    let dir = tmp_dir("h1-mirror");
    let dest = dir.join("mirror.bin");
    let opts = DownloadOptions {
        h1_parallel_hosts: vec!["127.0.0.2".to_string()],
        max_retries: 0,
        segment_rounds: 1,
        ..fast_opts()
    };
    let m = DownloadManager::new(opts, 1);
    let task = DownloadTask::new(primary, dest.clone()).with_mirrors(vec![mirror_url]);
    let id = m.add(task);
    assert_eq!(
        wait_state(&m, id, TaskState::Completed, Duration::from_secs(20)).await,
        TaskState::Completed
    );
    assert_eq!(std::fs::read(&dest).unwrap(), *mirror.data);
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn redirector_rejecting_range_downloads_on_resolved_url() {
    // 限速 1MB/s：512KB 约需 0.5s，配合 20ms 的上报间隔可稳定产生中间进度采样。
    // 不限速时 loopback 传输可能比一个上报周期还短，断言会变成时序抽奖。
    let srv = MockServer::start(
        512 * 1024,
        Behavior {
            throttle: Some((1_000_000, 1_000_000)),
            ..Behavior::default()
        },
    )
    .await;
    let dir = tmp_dir("redirect-range");
    let dest = dir.join("redirect-out.bin");
    let _ = std::fs::remove_file(&dest);

    let opts = DownloadOptions {
        // 让 512KB 也走多段，覆盖分段路径
        split_threshold: 64 * 1024,
        segment_size: 64 * 1024,
        ..fast_opts()
    };
    let m = DownloadManager::new(opts, 4);
    let mut rx = m.subscribe();

    let id = m.add(DownloadTask::new(srv.url("/redirect"), dest.clone()));
    let st = wait_state(&m, id, TaskState::Completed, Duration::from_secs(30)).await;
    assert_eq!(st, TaskState::Completed, "重定向源应能正常下载完成");
    assert_eq!(std::fs::read(&dest).unwrap(), *srv.data, "内容应与源一致");

    let evs = drain_events(&mut rx);
    let degraded = evs.iter().any(
        |e| matches!(e, DownloadEvent::Log { message, .. } if message.contains("降级整文件重试")),
    );
    assert!(
        !degraded,
        "应直接在解析后的 URL 上分段下载，而不是重试耗尽后降级整文件"
    );

    // 进度必须在传输过程中真实推进，而不是从 0 直接跳到 total
    let mid_progress = evs.iter().any(|e| {
        matches!(e, DownloadEvent::Progress { downloaded, total, .. }
            if *downloaded > 0 && *downloaded < *total)
    });
    assert!(mid_progress, "应上报中间进度，而不是 0% 之后瞬间 100%");
}

#[tokio::test]
async fn dynamic_split_no_progress_overcount() {
    let server = MockServer::start(
        6 * 1024 * 1024,
        Behavior {
            throttle: Some((4 << 20, 4 << 20)),
            metered_ranges: Some(Default::default()),
            ..Default::default()
        },
    )
    .await;
    let dir = tmp_dir("split-overcount");
    let dest = dir.join("split-out.bin");
    let opts = DownloadOptions {
        split_threshold: 1024,
        segment_size: 6 << 20,
        max_segments: 2,
        split_sample_interval: Duration::from_millis(900),
        ..fast_opts()
    };
    let m = DownloadManager::new(opts, 1);
    let mut rx = m.subscribe();
    let id = m.add(DownloadTask::new(server.url("file"), dest.clone()));
    assert_eq!(
        wait_terminal(&m, id, Duration::from_secs(10)).await,
        TaskState::Completed
    );
    let mut previous = 0;
    let mut parallel = false;
    for event in drain_events(&mut rx) {
        if let DownloadEvent::Progress {
            downloaded,
            active_segments,
            ..
        } = event
        {
            assert!(downloaded >= previous && downloaded <= server.data.len() as u64);
            previous = downloaded;
            parallel |= active_segments == 2;
        }
    }
    assert!(parallel);
    assert_eq!(server.range_requests(), 2);
    let p = m.progress(id).await.unwrap();
    assert_eq!(p.downloaded, server.data.len() as u64);
    assert_eq!(p.downloaded, p.total);
    assert_eq!(std::fs::read(&dest).unwrap(), *server.data);
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn idle_segment_rescues_tail_before_timer_and_resume_preserves_bytes() {
    let server = MockServer::start(
        2 << 20,
        Behavior {
            throttle: Some((192 << 10, 350 << 10)),
            throttle_skip_first: true,
            metered_ranges: Some(Default::default()),
            ..Default::default()
        },
    )
    .await;
    let dir = tmp_dir("rescue-resume");
    let dest = dir.join("file");
    let opts = DownloadOptions {
        split_threshold: 1024,
        segment_size: 1 << 20,
        max_segments: 2,
        split_sample_interval: Duration::from_secs(30),
        ..fast_opts()
    };
    let m = DownloadManager::new(opts, 1);
    let mut rx = m.subscribe();
    let id = m.add(DownloadTask::new(server.url("file"), dest.clone()));
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if matches!(rx.recv().await.unwrap(), DownloadEvent::Log { message, .. }
                if message.contains("tail_rescue=true"))
            {
                break;
            }
        }
        while server.range_requests() < 3 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    m.pause(id).await.unwrap();
    assert_eq!(m.state(id).await.unwrap(), TaskState::Paused);
    m.resume(id).await.unwrap();
    assert_eq!(
        wait_terminal(&m, id, Duration::from_secs(10)).await,
        TaskState::Completed
    );
    assert_eq!(
        m.progress(id).await.unwrap().downloaded,
        server.data.len() as u64
    );
    assert_eq!(std::fs::read(&dest).unwrap(), *server.data);
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn slow_but_progressing_body_not_killed_by_timeout() {
    // 回归防护：ClientBuilder::timeout 是「整包总超时」（reqwest TotalTimeoutBody，
    // 从建连计时到 body 读完）。三个 client 曾设 60s 总超时，慢源上稍大的文件
    // 永远下不完即被杀（Failed）。修复后 body 传输只受 idle watchdog 约束，
    // 只要持续推进就应完成。
    //
    // 96KB @ 16KB/s = 6s 传输，故意把 timeout 压到 1s（修复前必 Failed）；
    // idle watchdog 保持默认 30s（有数据到达就不触发）。
    for no_range in [false, true] {
        let server = MockServer::start(
            96 * 1024,
            Behavior {
                no_range,
                throttle: Some((16 * 1024, 16 * 1024)),
                ..Default::default()
            },
        )
        .await;
        let dir = tmp_dir(if no_range {
            "slow-stream"
        } else {
            "slow-range"
        });
        let dest = dir.join("slow.bin");
        let opts = DownloadOptions {
            timeout: Duration::from_secs(1),
            ..fast_opts()
        };
        let m = DownloadManager::new(opts, 1);
        let id = m.add(DownloadTask::new(server.url("file"), dest.clone()));
        let st = wait_state(&m, id, TaskState::Completed, Duration::from_secs(30)).await;
        assert_eq!(
            st,
            TaskState::Completed,
            "no_range={no_range}: 慢速但持续推进的下载不应被总超时杀掉"
        );
        assert_eq!(std::fs::read(&dest).unwrap(), *server.data, "内容一致");
        m.shutdown().await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// 回归（issue #118 后续）：服务器回 `200 OK` + **空响应体** 必须判失败，
/// 不得生成 0 字节的「成功」文件。
///
/// 修复前：`try_streamed_once` 的 EOF 校验是 `if total > 0 && downloaded != total`。
/// 无 `Content-Length` 时 `total == 0`，整个校验被跳过 → 空体直接 `Ok(())` →
/// `finalize` 把 0 字节 `.part` rename 成正式文件。上层（整合包解析）到那时才发现，
/// 报出来的却是 "invalid Zip archive: Could not find EOCD"，把上游故障伪装成文件损坏。
///
/// 实测触发源：镜像 `modrinth.lenmei233.dpdns.org` 挂掉时回 200 + 空 body
/// （5 次取样 4 次空体），而官方 CDN 同时正常返回 176288 字节。
///
/// 两种空体形态都要覆盖：
/// - `chunked`（无 Content-Length，`total` 保持 0）→ 命中被跳过的那条分支
/// - 默认（`Content-Length: 0`）→ 明确声明 0 字节
#[tokio::test]
async fn empty_body_response_is_failure_not_zero_byte_success() {
    for (tag, behavior) in [
        (
            "empty-chunked",
            Behavior {
                chunked: true,
                ..Default::default()
            },
        ),
        ("empty-length0", Behavior::default()),
    ] {
        // data_size = 0 → mock 回合法但空的 body（chunked 模式发 `0\r\n\r\n`）
        let server = MockServer::start(0, behavior).await;
        let dir = tmp_dir(tag);
        let dest = dir.join("empty.mrpack");
        // 重试/镜像都快速耗尽，避免用例拖长；默认 max_retries=5 + 10ms 退避
        let m = DownloadManager::new(fast_opts(), 1);
        let id = m.add(DownloadTask::new(server.url("file"), dest.clone()));
        let st = wait_state(&m, id, TaskState::Failed, Duration::from_secs(20)).await;

        assert_eq!(
            st,
            TaskState::Failed,
            "{tag}: 空响应体必须判 Failed，而不是 Completed"
        );
        assert!(
            !dest.exists(),
            "{tag}: 不得把 0 字节文件 rename 成正式文件（{dest:?}）"
        );
        m.shutdown().await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// 回归对照：非空但**大小未知**（chunked，无 Content-Length）的文件仍须成功。
///
/// 防止上面的空体修复矫枉过正——把 `total == 0` 一律当失败会误杀
/// 所有 chunked 响应（CDN 常见的传输编码）。
#[tokio::test]
async fn chunked_non_empty_still_succeeds() {
    let server = MockServer::start(
        64 * 1024,
        Behavior {
            chunked: true,
            ..Default::default()
        },
    )
    .await;
    let dir = tmp_dir("chunked-ok");
    let dest = dir.join("ok.bin");
    let m = DownloadManager::new(fast_opts(), 1);
    let id = m.add(DownloadTask::new(server.url("file"), dest.clone()));
    assert_eq!(
        wait_state(&m, id, TaskState::Completed, Duration::from_secs(20)).await,
        TaskState::Completed,
        "chunked 非空响应不应被空体判定误杀"
    );
    assert_eq!(
        std::fs::read(&dest).unwrap(),
        *server.data,
        "chunked 内容应完整"
    );
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

// ================= 新契约回归测试 =================

/// 回归（本次修复）：小文件必须只发 1 个请求。
///
/// 旧实现每个文件固定「HEAD 探测 + GET」两个请求（mock 统计每文件请求数 = 2.00）。
/// 大量小文件场景下请求数翻倍，真实网络实测引擎吞吐只有裸 GET 的约 60%。
#[tokio::test]
async fn small_file_uses_single_request_no_head() {
    let server = MockServer::start(8 * 1024, Behavior::default()).await;
    let dir = tmp_dir("single-req");
    let dest = dir.join("s.bin");
    let m = DownloadManager::new(fast_opts(), 2);
    let id = m.add(DownloadTask::new(server.url("file"), dest.clone()));

    assert_eq!(
        wait_state(&m, id, TaskState::Completed, Duration::from_secs(20)).await,
        TaskState::Completed
    );
    assert_eq!(std::fs::read(&dest).unwrap(), *server.data);
    assert_eq!(server.head_requests(), 0, "不应再为小文件单独发 HEAD 探测");
    assert_eq!(server.plain_gets(), 1, "小文件应恰好 1 个 GET");
    assert_eq!(
        server.range_requests(),
        0,
        "小文件（低于 split_threshold）不应走分片"
    );
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// 只回响应头、永不发送 body 的本地服务：模拟「挂起的镜像节点」。
///
/// 实测故障形态：`mirror.lenmei233.dpdns.org` 回 200 + Content-Length 后 body
/// 一直不来（客户端 60s 超时），导致每个文件都要等一轮重试预算。
async fn spawn_stall_forever(hits: std::sync::Arc<std::sync::atomic::AtomicU32>) -> String {
    use std::sync::atomic::Ordering;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let hits = hits.clone();
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                if stream.read(&mut buf).await.is_err() {
                    return;
                }
                hits.fetch_add(1, Ordering::Relaxed);
                // 无论 HEAD/GET 都只给头，body 永不到达。
                let _ = stream
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 65536\r\nAccept-Ranges: bytes\r\nConnection: close\r\n\r\n",
                    )
                    .await;
                let _ = stream.flush().await;
                tokio::time::sleep(Duration::from_secs(300)).await;
            });
        }
    });
    format!("http://{addr}")
}

/// 回归（本次修复）：主源「挂起且一个字节都不给」时必须立即换源，
/// 而不是在它身上耗尽 `max_retries × watchdog_idle_timeout`。
///
/// 旧实现实测：`max_retries=5` + `idle=30s` 时单个文件要卡约 5 分钟才轮到
/// 可用镜像。修复后只应付出一次看门狗周期。
#[tokio::test]
async fn dead_source_without_bytes_switches_immediately() {
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::sync::Arc;

    let dead_hits = Arc::new(AtomicU32::new(0));
    let dead = spawn_stall_forever(dead_hits.clone()).await;
    let alive = MockServer::start(32 * 1024, Behavior::default()).await;

    let dir = tmp_dir("dead-src");
    let dest = dir.join("d.bin");
    let mut opts = fast_opts();
    // 默认 5 次重试、1s 看门狗：旧实现约 2×5×1=10s 才换源。
    opts.max_retries = 5;
    opts.watchdog_idle_timeout = Duration::from_secs(1);
    opts.watchdog_first_byte_timeout = Duration::from_secs(1);
    let m = DownloadManager::new(opts, 2);

    let start = Instant::now();
    let id = m.add(
        DownloadTask::new(format!("{dead}/file"), dest.clone())
            .with_mirrors(vec![alive.url("file")]),
    );
    assert_eq!(
        wait_state(&m, id, TaskState::Completed, Duration::from_secs(20)).await,
        TaskState::Completed,
        "应切换到可用镜像并完成"
    );
    let elapsed = start.elapsed();
    assert_eq!(std::fs::read(&dest).unwrap(), *alive.data);
    assert!(
        elapsed < Duration::from_secs(4),
        "死源应在一个看门狗周期内被切换，实测耗时 {elapsed:?}（旧实现约 10s）"
    );
    assert!(
        dead_hits.load(Ordering::Relaxed) <= 2,
        "死源只应被试探 1~2 次，实测 {} 次",
        dead_hits.load(Ordering::Relaxed)
    );

    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

// ================= issue #2/#3/#4 回归 =================

/// issue #3：服务器 206 谎报 Content-Range 起点时，绝不能把响应体写进相邻段。
/// 分段路径应判定为源不可信 → 降级整文件流式，最终内容仍需逐字节一致。
#[tokio::test]
async fn bad_content_range_never_corrupts_neighbor_segments() {
    let server = MockServer::start(
        2 * 1024 * 1024,
        Behavior {
            bad_content_range: true,
            ..Default::default()
        },
    )
    .await;
    let dir = tmp_dir("bad-cr");
    let dest = dir.join("b.bin");
    let mut opts = fast_opts();
    opts.split_threshold = 1024;
    opts.segment_size = 256 * 1024;
    let m = DownloadManager::new(opts, 2);
    let id = m.add(DownloadTask::new(server.url("file"), dest.clone()));

    assert_eq!(
        wait_state(&m, id, TaskState::Completed, Duration::from_secs(40)).await,
        TaskState::Completed,
        "应降级整文件完成"
    );
    assert_eq!(
        std::fs::read(&dest).unwrap(),
        *server.data,
        "Content-Range 与请求不符时不得写越界（issue #3）"
    );
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// issue #4：两个任务指向同一 dest 时，第二个必须明确失败，而不是并发写同一个 .part。
#[tokio::test]
async fn same_dest_concurrent_task_is_rejected() {
    let server = MockServer::start(
        1024 * 1024,
        Behavior {
            throttle: Some((256 * 1024, 256 * 1024)),
            ..Default::default()
        },
    )
    .await;
    let dir = tmp_dir("dest-lock");
    let dest = dir.join("same.bin");
    let m = DownloadManager::new(fast_opts(), 2);
    let id1 = m.add(DownloadTask::new(server.url("file"), dest.clone()));
    // 等第一个任务真正进入下载（占用 dest）后再加第二个。
    tokio::time::sleep(Duration::from_millis(300)).await;
    let id2 = m.add(DownloadTask::new(server.url("file"), dest.clone()));

    assert_eq!(
        wait_state(&m, id2, TaskState::Failed, Duration::from_secs(10)).await,
        TaskState::Failed,
        "同 dest 的第二个任务必须明确失败"
    );
    assert_eq!(
        wait_state(&m, id1, TaskState::Completed, Duration::from_secs(60)).await,
        TaskState::Completed
    );
    assert_eq!(
        std::fs::read(&dest).unwrap(),
        *server.data,
        "文件内容不得被交错写入"
    );
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// issue #2：多段续传时 .part 大小只是最高水位，不能据此推断各段已下载量。
/// 预置一个「满大小但内容错误」的 .part，修复后必须丢弃重下；修复前会把
/// 零字节内容当成下载完成（长度一致即通过校验）。
#[tokio::test]
async fn multisegment_resume_with_holes_is_discarded() {
    let server = MockServer::start(2 * 1024 * 1024, Behavior::default()).await;
    let dir = tmp_dir("hole-resume");
    let dest = dir.join("h.bin");
    let part = dest.with_file_name("h.bin.part");
    std::fs::write(&part, vec![0u8; 2 * 1024 * 1024]).unwrap();

    let mut opts = fast_opts();
    opts.split_threshold = 1024;
    opts.segment_size = 256 * 1024;
    let m = DownloadManager::new(opts, 2);
    let id = m.add(DownloadTask::new(server.url("file"), dest.clone()));

    assert_eq!(
        wait_state(&m, id, TaskState::Completed, Duration::from_secs(40)).await,
        TaskState::Completed
    );
    assert_eq!(
        std::fs::read(&dest).unwrap(),
        *server.data,
        "带洞 .part 不得被当成已完成（issue #2）"
    );
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// issue #2 正式方案：带块级位图时，已完成块不再重下，且完成判定以位图为准。
#[tokio::test]
async fn bitmap_resume_keeps_completed_blocks() {
    const TOTAL: usize = 3 * 1024 * 1024;
    const BLOCK: usize = 1024 * 1024;
    let server = MockServer::start(TOTAL, Behavior::default()).await;
    let dir = tmp_dir("bitmap-resume");
    let dest = dir.join("r.bin");
    let part = dest.with_file_name("r.bin.part");
    let meta_path = dest.with_file_name("r.bin.part.meta");

    // 预置正确的第 0 块内容 + 位图标记第 0 块完成。
    std::fs::write(&part, &server.data[..BLOCK]).unwrap();
    let meta = serde_json::json!({
        "version": 1,
        "url": server.url("file"),
        "total": TOTAL,
        "sha256": null,
        "block_size": BLOCK,
        "bitmap": [1u64],
        "updated_at": 0
    });
    std::fs::write(&meta_path, meta.to_string()).unwrap();

    let mut opts = fast_opts();
    opts.split_threshold = 1024;
    opts.segment_size = 256 * 1024;
    let m = DownloadManager::new(opts, 2);
    let id = m.add(DownloadTask::new(server.url("file"), dest.clone()));

    assert_eq!(
        wait_state(&m, id, TaskState::Completed, Duration::from_secs(40)).await,
        TaskState::Completed
    );
    assert_eq!(std::fs::read(&dest).unwrap(), *server.data);
    assert!(!meta_path.exists(), "完成后必须清理 sidecar 元数据");
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// issue #2：sidecar 身份不符（URL 不同）时必须连 .part 一起丢弃，不能复用。
#[tokio::test]
async fn stale_meta_is_discarded_with_part() {
    const TOTAL: usize = 2 * 1024 * 1024;
    const BLOCK: usize = 1024 * 1024;
    let server = MockServer::start(TOTAL, Behavior::default()).await;
    let dir = tmp_dir("stale-meta");
    let dest = dir.join("s.bin");
    let part = dest.with_file_name("s.bin.part");
    let meta_path = dest.with_file_name("s.bin.part.meta");

    // 满大小但全 0 的 .part + 指向另一个 URL 的旧 meta。
    std::fs::write(&part, vec![0u8; TOTAL]).unwrap();
    let meta = serde_json::json!({
        "version": 1,
        "url": "https://example.invalid/other.jar",
        "total": TOTAL,
        "sha256": null,
        "block_size": BLOCK,
        "bitmap": [3u64],
        "updated_at": 0
    });
    std::fs::write(&meta_path, meta.to_string()).unwrap();

    let mut opts = fast_opts();
    opts.split_threshold = 1024;
    opts.segment_size = 256 * 1024;
    let m = DownloadManager::new(opts, 2);
    let id = m.add(DownloadTask::new(server.url("file"), dest.clone()));
    assert_eq!(
        wait_state(&m, id, TaskState::Completed, Duration::from_secs(40)).await,
        TaskState::Completed
    );
    assert_eq!(
        std::fs::read(&dest).unwrap(),
        *server.data,
        "身份不符的 meta 必须被丢弃，不能把预置内容当成已完成"
    );
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// issue #5：全局段许可为 1 时，两个任务仍能依次推进并完成（不发生互锁）。
#[tokio::test]
async fn global_segment_limit_serializes_without_deadlock() {
    const TOTAL: usize = 3 * 1024 * 1024;
    let server = MockServer::start(TOTAL, Behavior::default()).await;
    let dir = tmp_dir("global-seg-limit");
    let mut opts = fast_opts();
    opts.split_threshold = 1024;
    opts.segment_size = 512 * 1024;
    opts.max_total_segments = 1;
    let m = DownloadManager::new(opts, 2);
    let d1 = dir.join("a.bin");
    let d2 = dir.join("b.bin");
    let id1 = m.add(DownloadTask::new(server.url("file"), d1.clone()));
    let id2 = m.add(DownloadTask::new(server.url("file"), d2.clone()));

    assert_eq!(
        wait_state(&m, id1, TaskState::Completed, Duration::from_secs(60)).await,
        TaskState::Completed
    );
    assert_eq!(
        wait_state(&m, id2, TaskState::Completed, Duration::from_secs(60)).await,
        TaskState::Completed
    );
    assert_eq!(std::fs::read(&d1).unwrap(), *server.data);
    assert_eq!(std::fs::read(&d2).unwrap(), *server.data);
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// issue #10：全局限速（令牌桶）对所有段共享，聚合速率不得超过上限。
#[tokio::test]
async fn global_rate_limit_caps_aggregate_speed() {
    const TOTAL: usize = 1024 * 1024;
    let server = MockServer::start(TOTAL, Behavior::default()).await;
    let dir = tmp_dir("global-rate");
    let dest = dir.join("r.bin");
    let mut opts = fast_opts();
    opts.split_threshold = 1024;
    opts.segment_size = 256 * 1024;
    opts.max_download_speed = Some(512 * 1024);
    let m = DownloadManager::new(opts, 1);
    let start = std::time::Instant::now();
    let id = m.add(DownloadTask::new(server.url("file"), dest.clone()));
    assert_eq!(
        wait_state(&m, id, TaskState::Completed, Duration::from_secs(40)).await,
        TaskState::Completed
    );
    let elapsed = start.elapsed();
    assert_eq!(std::fs::read(&dest).unwrap(), *server.data);
    assert!(
        elapsed >= Duration::from_millis(700),
        "512 KiB/s 下 1 MiB 不应在 {elapsed:?} 内完成"
    );
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// issue #11：已知大小 + 摘要命中本地文件时直接复制，完全不走网络。
#[tokio::test]
async fn local_reuse_hit_makes_no_network_request() {
    const TOTAL: usize = 1024 * 1024;
    let server = MockServer::start(TOTAL, Behavior::default()).await;
    let dir = tmp_dir("reuse-hit");
    let src_dir = dir.join("libraries");
    std::fs::create_dir_all(&src_dir).unwrap();
    std::fs::write(src_dir.join("same.jar"), &server.data[..]).unwrap();

    let mut hasher = <sha2::Sha256 as sha2::Digest>::new();
    sha2::Digest::update(&mut hasher, &server.data[..]);
    let digest: [u8; 32] = sha2::Digest::finalize(hasher).into();

    let dest = dir.join("out.jar");
    let task = DownloadTask::new(server.url("file"), dest.clone())
        .with_sha256(digest)
        .with_expected_size(TOTAL as u64)
        .with_reuse_dirs([src_dir.clone()]);
    let m = DownloadManager::new(fast_opts(), 1);
    let id = m.add(task);
    assert_eq!(
        wait_state(&m, id, TaskState::Completed, Duration::from_secs(20)).await,
        TaskState::Completed
    );
    assert_eq!(std::fs::read(&dest).unwrap(), *server.data);
    assert_eq!(
        server.head_requests() + server.plain_gets() + server.range_requests(),
        0,
        "本地复用命中时不得发起网络请求"
    );
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// issue #11：未声明大小时，探测拿到 total 后仍可复用（不再下载 body）。
#[tokio::test]
async fn local_reuse_without_expected_size_still_copies() {
    const TOTAL: usize = 512 * 1024;
    let server = MockServer::start(TOTAL, Behavior::default()).await;
    let dir = tmp_dir("reuse-after-probe");
    let src_dir = dir.join("mods");
    std::fs::create_dir_all(&src_dir).unwrap();
    std::fs::write(src_dir.join("same.jar"), &server.data[..]).unwrap();

    let mut hasher = <sha2::Sha256 as sha2::Digest>::new();
    sha2::Digest::update(&mut hasher, &server.data[..]);
    let digest: [u8; 32] = sha2::Digest::finalize(hasher).into();

    let dest = dir.join("out.jar");
    let task = DownloadTask::new(server.url("file"), dest.clone())
        .with_sha256(digest)
        .with_reuse_dirs([src_dir.clone()]);
    let m = DownloadManager::new(fast_opts(), 1);
    let id = m.add(task);
    assert_eq!(
        wait_state(&m, id, TaskState::Completed, Duration::from_secs(20)).await,
        TaskState::Completed
    );
    assert_eq!(std::fs::read(&dest).unwrap(), *server.data);
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

async fn wait_for_cooldown(rx: &mut Receiver<DownloadEvent>, id: u64) {
    let expected = format!("[task {id}] 等待来源限流冷却");
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            if matches!(rx.recv().await.unwrap(), DownloadEvent::Log { message, .. } if message == expected) {
                break;
            }
        }
    }).await.unwrap();
}

#[tokio::test]
async fn redirected_throttle_yields_only_worker_and_blocks_direct_requests() {
    let target = MockServer::start(
        1024,
        Behavior {
            retry_after: Some((3, 1)),
            ..Default::default()
        },
    )
    .await;
    let source = MockServer::start(
        1024,
        Behavior {
            redirect_to: Some(target.url("retry429")),
            ..Default::default()
        },
    )
    .await;
    let dir = tmp_dir("redirect-cooldown");
    let m = DownloadManager::new(fast_opts(), 1);
    let mut rx = m.subscribe();
    let first = m.add(DownloadTask::new(source.url("redir"), dir.join("first")));
    wait_for_cooldown(&mut rx, first).await;
    let direct = m.add(DownloadTask::new(target.url("file"), dir.join("direct")));
    wait_for_cooldown(&mut rx, direct).await;
    let healthy = m.add(DownloadTask::new(source.url("file"), dir.join("healthy")));
    assert_eq!(
        wait_terminal(&m, healthy, Duration::from_secs(1)).await,
        TaskState::Completed
    );
    assert_eq!(target.plain_gets(), 1);
    m.cancel(first).await.unwrap();
    m.cancel(direct).await.unwrap();
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn throttled_ranges_yield_global_slot_and_pause_same_origin() {
    let limited = MockServer::start(
        1024 * 1024,
        Behavior {
            retry_after: Some((2, 1)),
            ..Default::default()
        },
    )
    .await;
    let healthy = MockServer::start(1024 * 1024, Behavior::default()).await;
    let dir = tmp_dir("range429");
    let mut opts = fast_opts();
    opts.max_total_segments = 1;
    opts.segment_size = 256 * 1024;
    opts.split_threshold = 1024;
    let m = DownloadManager::new(opts, 3);
    let first = m.add(DownloadTask::new(
        limited.url("range429"),
        dir.join("first"),
    ));
    tokio::time::timeout(Duration::from_secs(5), async {
        while limited.flaky_requests() == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let other = m.add(DownloadTask::new(healthy.url("file"), dir.join("other")));
    let mut rx = m.subscribe();
    let same = m.add(DownloadTask::new(limited.url("file"), dir.join("same")));
    wait_for_cooldown(&mut rx, same).await;
    assert_eq!(
        wait_terminal(&m, other, Duration::from_secs(1)).await,
        TaskState::Completed
    );
    assert!(healthy.range_requests() > 0);
    assert_eq!(limited.range_requests(), 1);
    assert_eq!(limited.plain_gets(), 1);
    for (id, file) in [(first, "first"), (same, "same")] {
        assert_eq!(
            wait_terminal(&m, id, Duration::from_secs(10)).await,
            TaskState::Completed
        );
        assert_eq!(std::fs::read(dir.join(file)).unwrap(), *limited.data);
    }
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn pending_ranges_leave_recovery_capacity_for_streams() {
    let busy = MockServer::start(
        1024 * 1024,
        Behavior {
            throttle: Some((128 * 1024, 128 * 1024)),
            ..Default::default()
        },
    )
    .await;
    let recovering = MockServer::start(
        1024 * 1024,
        Behavior {
            retry_after: Some((0, 1)),
            ..Default::default()
        },
    )
    .await;
    let dir = tmp_dir("recovery-stream");
    let mut opts = fast_opts();
    opts.max_total_segments = 1;
    opts.segment_size = 128 * 1024;
    opts.split_threshold = 1024;
    let m = DownloadManager::new(opts, 4);
    let active = m.add(DownloadTask::new(busy.url("throttle"), dir.join("active")));
    tokio::time::timeout(Duration::from_secs(3), async {
        while busy.range_requests() == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let trigger = m.add(
        DownloadTask::new(recovering.url("retry429"), dir.join("trigger")).with_max_retries(0),
    );
    assert_eq!(
        wait_terminal(&m, trigger, Duration::from_secs(2)).await,
        TaskState::Failed
    );
    let mut rx = m.subscribe();
    let queued = m.add(DownloadTask::new(
        recovering.url("file"),
        dir.join("queued"),
    ));
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if matches!(rx.recv().await.unwrap(), DownloadEvent::Progress { id, total, active_segments: 0, .. } if id == queued && total > 0) { break; }
        }
    }).await.unwrap();
    let stream = m.add(DownloadTask::new(
        recovering.url("small"),
        dir.join("stream"),
    ));
    assert_eq!(
        wait_terminal(&m, stream, Duration::from_secs(2)).await,
        TaskState::Completed
    );
    assert_eq!(std::fs::read(dir.join("stream")).unwrap(), b"ok");
    assert_eq!(recovering.range_requests(), 0);
    m.cancel(queued).await.unwrap();
    m.cancel(active).await.unwrap();
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test]
async fn recovery_limits_new_requests_and_releases_on_cancel() {
    let server = MockServer::start(
        1024,
        Behavior {
            retry_after: Some((0, 1)),
            ..Default::default()
        },
    )
    .await;
    let dir = tmp_dir("recover-limit");
    let m = DownloadManager::new(fast_opts(), 6);
    let trigger =
        m.add(DownloadTask::new(server.url("retry429"), dir.join("trigger")).with_max_retries(0));
    assert_eq!(
        wait_terminal(&m, trigger, Duration::from_secs(2)).await,
        TaskState::Failed
    );
    let ids: Vec<_> = (0..4)
        .map(|i| {
            m.add(DownloadTask::new(
                server.url("hang"),
                dir.join(i.to_string()),
            ))
        })
        .collect();
    tokio::time::timeout(Duration::from_secs(2), async {
        while server.plain_gets() < 5 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let pending = m.add(DownloadTask::new(server.url("file"), dir.join("pending")));
    assert_eq!(
        wait_state(&m, pending, TaskState::Downloading, Duration::from_secs(1)).await,
        TaskState::Downloading
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(server.plain_gets(), 5);
    m.cancel(ids[0]).await.unwrap();
    assert_eq!(
        wait_terminal(&m, pending, Duration::from_secs(2)).await,
        TaskState::Completed
    );
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(dir);
}

/// issue #7 / #12：404 立即换镜像，不在坏源上耗尽重试预算。
#[tokio::test]
async fn http_404_switches_mirror_without_retry_storm() {
    const TOTAL: usize = 1024 * 1024;
    let server = MockServer::start(TOTAL, Behavior::default()).await;
    let dir = tmp_dir("404-mirror");
    let dest = dir.join("ok.bin");
    let task =
        DownloadTask::new(server.url("status404"), dest.clone()).with_mirrors([server.url("file")]);
    let m = DownloadManager::new(fast_opts(), 1);
    let id = m.add(task);
    assert_eq!(
        wait_state(&m, id, TaskState::Completed, Duration::from_secs(20)).await,
        TaskState::Completed
    );
    assert_eq!(std::fs::read(&dest).unwrap(), *server.data);
    assert!(
        server.plain_gets() <= 3,
        "404 后应立即换源，实际发出 {} 次普通 GET",
        server.plain_gets()
    );
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// issue #7 / #12：429 的 Retry-After 必须被遵守（而不是用默认退避猛打）。
#[tokio::test]
async fn http_429_honors_retry_after() {
    const TOTAL: usize = 256 * 1024;
    let server = MockServer::start(
        TOTAL,
        Behavior {
            retry_after: Some((1, 1)),
            ..Default::default()
        },
    )
    .await;
    let dir = tmp_dir("retry-after");
    let dest = dir.join("r.bin");
    let m = DownloadManager::new(fast_opts(), 1);
    let mut rx = m.subscribe();
    let start = std::time::Instant::now();
    let id = m.add(DownloadTask::new(server.url("retry429"), dest.clone()));
    assert_eq!(
        wait_state(&m, id, TaskState::Completed, Duration::from_secs(30)).await,
        TaskState::Completed
    );
    let elapsed = start.elapsed();
    assert_eq!(std::fs::read(&dest).unwrap(), *server.data);
    assert!(
        elapsed >= Duration::from_millis(900),
        "Retry-After: 1 应至少等待 0.9s，实际 {elapsed:?}"
    );
    assert!(drain_events(&mut rx).iter().any(|event| matches!(event,
        DownloadEvent::Log {message, ..} if message.contains("[origin_stats]") &&
        message.contains("http429=1") && !message.contains("retry429"))));
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// issue #366：所有镜像都持续失败时必须进入 Failed，不能无限轮换。
/// 旧实现换源即清零 attempt，≥2 个 URL 时文件永不失败，只能等上层批次看门狗
/// 把整个安装判成「下载超时」。
#[tokio::test]
async fn dead_mirrors_fail_instead_of_rotating_forever() {
    let a = MockServer::start(
        1024,
        Behavior {
            flaky: Some(u32::MAX),
            ..Default::default()
        },
    )
    .await;
    let b = MockServer::start(
        1024,
        Behavior {
            flaky: Some(u32::MAX),
            ..Default::default()
        },
    )
    .await;
    let dir = tmp_dir("dead-mirrors");
    let m = DownloadManager::new(fast_opts(), 1);
    let id = m.add(
        DownloadTask::new(a.url("flaky"), dir.join("x.bin"))
            .with_mirrors([b.url("flaky")])
            .with_max_retries(1),
    );
    let st = wait_terminal(&m, id, Duration::from_secs(30)).await;
    assert_eq!(st, TaskState::Failed, "两个源都恒 500 时必须失败");
    let err = m.last_error(id).await.unwrap_or_default();
    assert!(err.contains("500"), "失败原因应保留真实状态码: {err}");
    // 有限轮换的判据不只是「最终失败」：必须真的换到了镜像 B，
    // 且两个源的请求数都有界（不会无限轮换）。
    assert!(b.plain_gets() > 0, "镜像 B 必须被尝试过");
    let total = a.plain_gets() + b.plain_gets();
    assert!(
        total <= 6,
        "max_retries=1 + 2 个源 + 2 次零字节上限：请求总数应有界，实际 {total}"
    );
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// issue #366：死源（响应头给了、body 永远不来）且没有镜像可换时，
/// 两次零字节尝试即失败，不在同一 URL 上白等完整重试预算。
#[tokio::test]
async fn dead_single_source_fails_after_two_empty_attempts() {
    let server = MockServer::start(1024, Behavior::default()).await;
    let dir = tmp_dir("dead-single");
    let mut opts = fast_opts();
    opts.watchdog_first_byte_timeout = Duration::from_millis(300);
    let m = DownloadManager::new(opts, 1);
    let id = m.add(DownloadTask::new(server.url("hang"), dir.join("x.bin")).with_max_retries(5));
    let st = wait_terminal(&m, id, Duration::from_secs(20)).await;
    assert_eq!(st, TaskState::Failed);
    // 尝试次数是唯一判据：不断言墙钟耗时，避免高负载 CI 上调度延迟造成假失败。
    assert_eq!(
        server.plain_gets(),
        2,
        "零字节尝试两次即应放弃，而不是烧满 max_retries=5"
    );
    m.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}
