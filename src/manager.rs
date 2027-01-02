// Copyright (C) 2026 Qomicex Launcher Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, RwLock as StdRwLock};
use std::time::{Duration, Instant};

use tokio::sync::{broadcast, Mutex, Notify, Semaphore};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::dns::{IpHealth, TrackingResolver};
use crate::engine::{DownloadStats, Engine, RunContext};
use crate::error::DownloadError;
use crate::task::{DownloadEvent, DownloadOptions, DownloadTask, LogLevel, TaskId, TaskState};

/// 任务条目：状态、取消令牌、worker 句柄与进度快照。
struct Entry {
    task: DownloadTask,
    state: StdRwLock<TaskState>,
    cancel: Mutex<CancellationToken>,
    handle: StdMutex<Option<JoinHandle<()>>>,
    stats: Arc<DownloadStats>,
    /// 最近一次失败原因。`state()` 只返回状态，广播事件又可能被 Lagged 吞掉；
    /// 轮询兜底据此拿到真因，而不是退化成「下载失败」。
    last_error: StdMutex<Option<String>>,
}

/// 任务进度快照（从原子统计字段读取，供轮询/桥接层使用）。
#[derive(Clone, Copy, Debug, Default)]
pub struct DownloadProgress {
    /// 已下载字节数。
    pub downloaded: u64,
    /// 总字节数（未知为 0）。
    pub total: u64,
    /// 当前活跃段数。
    pub active_segments: u32,
}

/// 全局下载管理器：队列 + 两级并发控制 + 三级进度事件。
pub struct DownloadManager {
    inner: Arc<Inner>,
}

struct Inner {
    options: Arc<DownloadOptions>,
    events: broadcast::Sender<DownloadEvent>,
    queue: StdMutex<VecDeque<TaskId>>,
    tasks: StdRwLock<HashMap<TaskId, Arc<Entry>>>,
    next_id: AtomicU64,
    semaphore: Arc<Semaphore>,
    /// 全局段许可：聚合连接数的硬上限（issue #5）。
    segment_sem: Arc<Semaphore>,
    throttles: Arc<crate::engine::OriginThrottles>,
    /// 全局限速（None = 不限速）。
    limiter: Option<Arc<crate::rate_limit::RateLimiter>>,
    engine: Engine,
    /// HTTP/2 客户端（常备；非限速源默认走它）。
    h2: reqwest::Client,
    /// HTTP/1.1 并行连接客户端（常备；按来源路由到限速 CDN）。
    h1: reqwest::Client,
    /// HTTP/3 客户端（可选）。
    h3: Option<reqwest::Client>,
    /// 队列派发唤醒通知。
    dispatch: Arc<Notify>,
    /// 按宿主的探测结果缓存（host → 支持 Range？）。同一 CDN 主机的大量小文件
    /// 只探测一次，后续任务直接下载，避免每个文件一次 HEAD（Java 启动器同款行为）。
    host_probe: Arc<StdRwLock<HashMap<String, crate::engine::RangeHealth>>>,
    /// 已知在拉黑期内的宿主（host → 发现时刻）。任务启动时把它们的镜像排到最后，
    /// 避免同一批文件里每个都去撞同一个挂掉的源。
    host_dead: Arc<StdMutex<HashMap<String, Instant>>>,
    /// 学习到的重定向源主机（首次经 H2/H3 命中 H1 落地主机后写入，跨任务共享）：
    /// 后续同源任务直接走 H1，不再多打一次请求。
    learned_h1_hosts: Arc<StdMutex<HashSet<String>>>,
    /// 源主机 → 重定向落地 origin（同路径重定向；跨任务共享，供跳过嗅探复用）。
    resolved_origins: Arc<StdMutex<HashMap<String, String>>>,
    /// IP 级健康表 + 自定义解析器；代理生效时为 None（对端是代理，归因失真）。
    ip_health: Option<Arc<IpHealth>>,
    /// 正在写入的目标路径（规范化后）。同一 dest 的并发任务会互相覆盖同一个
    /// `.part`（issue #4），这里做进程内互斥：占用失败的任务直接失败，不交错写。
    dest_locks: Arc<StdMutex<HashSet<std::path::PathBuf>>>,
    /// 全局进度聚合任务。
    aggregator: StdMutex<Option<JoinHandle<()>>>,
    /// 队列派发任务。
    dispatcher: StdMutex<Option<JoinHandle<()>>>,
}

impl DownloadManager {
    /// 创建管理器。`max_concurrent` 为全局并发任务数上限（worker 级）。
    pub fn new(options: DownloadOptions, max_concurrent: usize) -> Self {
        let (events, _) = broadcast::channel(1024);
        let options = Arc::new(options);
        // 走代理时连接对端是代理而非源站，IP 归因会失真 → 只保留域名级拉黑。
        let ip_health =
            if options.ip_level_blocking && options.proxy.is_none() && !env_proxy_configured() {
                Some(IpHealth::new())
            } else {
                None
            };
        let (h2, h1, h3) = build_clients(&options, max_concurrent, ip_health.clone());
        let segment_permits = options.max_total_segments.max(1) as usize;
        let limiter = options
            .max_download_speed
            .map(|bps| Arc::new(crate::rate_limit::RateLimiter::new(bps)));
        let inner = Arc::new(Inner {
            options,
            events,
            queue: StdMutex::new(VecDeque::new()),
            tasks: StdRwLock::new(HashMap::new()),
            next_id: AtomicU64::new(1),
            semaphore: Arc::new(Semaphore::new(max_concurrent.max(1))),
            throttles: Arc::default(),
            segment_sem: Arc::new(Semaphore::new(segment_permits)),
            limiter,
            engine: Engine::new(),
            h2,
            h1,
            h3,
            dispatch: Arc::new(Notify::new()),
            host_probe: Arc::new(StdRwLock::new(HashMap::new())),
            host_dead: Arc::new(StdMutex::new(HashMap::new())),
            learned_h1_hosts: Arc::new(StdMutex::new(HashSet::new())),
            resolved_origins: Arc::new(StdMutex::new(HashMap::new())),
            ip_health,
            dest_locks: Arc::new(StdMutex::new(HashSet::new())),
            aggregator: StdMutex::new(None),
            dispatcher: StdMutex::new(None),
        });
        let manager = Self {
            inner: inner.clone(),
        };
        manager.start_aggregator();
        manager.start_dispatcher();
        manager
    }

    /// 订阅事件流（三级进度：任务级/全局/日志）。
    pub fn subscribe(&self) -> broadcast::Receiver<DownloadEvent> {
        self.inner.events.subscribe()
    }

    /// 加入队列并返回任务 ID（并发有空位立即启动，否则排队）。
    pub fn add(&self, mut task: DownloadTask) -> TaskId {
        let id = self.inner.next_id.fetch_add(1, Ordering::Relaxed);
        task.id = id;
        let entry = Arc::new(Entry {
            task,
            state: StdRwLock::new(TaskState::Queued),
            cancel: Mutex::new(CancellationToken::new()),
            handle: StdMutex::new(None),
            stats: Arc::new(DownloadStats {
                downloaded: AtomicU64::new(0),
                total: AtomicU64::new(0),
                active_segments: AtomicU32::new(0),
            }),
            last_error: StdMutex::new(None),
        });
        self.inner.tasks.write().unwrap().insert(id, entry);
        let _ = self.inner.events.send(DownloadEvent::StateChanged {
            id,
            state: TaskState::Queued,
            detail: None,
        });
        self.inner.queue.lock().unwrap().push_back(id);
        self.inner.dispatch.notify_one();
        id
    }

    /// 暂停下载中任务（`.part` 保留，可 `resume` 续传）。
    pub async fn pause(&self, id: TaskId) -> Result<(), DownloadError> {
        let entry = self.entry(id)?;
        let cur = *entry.state.read().unwrap();
        match cur {
            TaskState::Completed | TaskState::Cancelled => {
                return Err(DownloadError::Other(format!(
                    "任务已终结（{cur:?}），无法暂停"
                )));
            }
            TaskState::Queued => {
                // 排队中：直接出队即可（worker 未启动，无需取消）
                self.inner.queue.lock().unwrap().retain(|x| *x != id);
            }
            _ => {
                entry.cancel.lock().await.cancel();
            }
        }
        *entry.state.write().unwrap() = TaskState::Paused;
        let handle = entry.handle.lock().unwrap().take();
        if let Some(h) = handle {
            let _ = h.await;
        }
        let _ = self.inner.events.send(DownloadEvent::StateChanged {
            id,
            state: TaskState::Paused,
            detail: None,
        });
        Ok(())
    }

    /// 恢复暂停任务（若并发满则排队）。
    pub async fn resume(&self, id: TaskId) -> Result<(), DownloadError> {
        let entry = self.entry(id)?;
        {
            let mut st = entry.state.write().unwrap();
            if *st != TaskState::Paused {
                return Err(DownloadError::Other(format!(
                    "任务状态为 {:?}，不可恢复",
                    *st
                )));
            }
            *st = TaskState::Queued;
        }
        *entry.cancel.lock().await = CancellationToken::new();
        *entry.last_error.lock().unwrap() = None;
        self.inner.queue.lock().unwrap().push_back(id);
        self.inner.dispatch.notify_one();
        Ok(())
    }

    /// 重试失败/取消的任务（`.part` 保留则断点续传，否则从头下载）。
    pub async fn retry(&self, id: TaskId) -> Result<(), DownloadError> {
        let entry = self.entry(id)?;
        {
            let mut st = entry.state.write().unwrap();
            match *st {
                TaskState::Failed | TaskState::Cancelled => {}
                TaskState::Downloading | TaskState::Queued => {
                    return Err(DownloadError::Other("任务进行中，无法重试".into()));
                }
                TaskState::Completed => {
                    return Err(DownloadError::Other("任务已完成，无需重试".into()));
                }
                TaskState::Paused => {
                    return Err(DownloadError::Other("任务已暂停，请用 resume".into()));
                }
            }
            *st = TaskState::Queued;
        }
        *entry.cancel.lock().await = CancellationToken::new();
        *entry.last_error.lock().unwrap() = None;
        self.inner.queue.lock().unwrap().push_back(id);
        self.inner.dispatch.notify_one();
        Ok(())
    }

    /// 取消任务（删除 `.part`，不可恢复）。
    pub async fn cancel(&self, id: TaskId) -> Result<(), DownloadError> {
        let entry = self.entry(id)?;
        {
            let mut st = entry.state.write().unwrap();
            *st = TaskState::Cancelled;
        }
        self.inner.queue.lock().unwrap().retain(|x| *x != id);
        entry.cancel.lock().await.cancel();
        let handle = entry.handle.lock().unwrap().take();
        if let Some(h) = handle {
            let _ = h.await;
        }
        let _ = tokio::fs::remove_file(entry.task.part_path()).await;
        let _ =
            tokio::fs::remove_file(crate::part_meta::meta_path_for(&entry.task.part_path())).await;
        let _ = self.inner.events.send(DownloadEvent::StateChanged {
            id,
            state: TaskState::Cancelled,
            detail: None,
        });
        Ok(())
    }

    /// 移除任务（取消并清理）。
    pub async fn remove(&self, id: TaskId) -> Result<(), DownloadError> {
        self.cancel(id).await?;
        self.inner.tasks.write().unwrap().remove(&id);
        Ok(())
    }

    /// 查询任务状态。
    pub async fn state(&self, id: TaskId) -> Result<TaskState, DownloadError> {
        Ok(*self.entry(id)?.state.read().unwrap())
    }

    /// 查询任务最近一次失败原因（成功/进行中为 None）。
    ///
    /// 用于广播事件丢失时的轮询兜底：`state()` 只有枚举值，调用方不能据此
    /// 还原「哪个 URL、什么错误」，否则线上只剩一句无信息量的「下载失败」。
    pub async fn last_error(&self, id: TaskId) -> Option<String> {
        self.entry(id)
            .ok()
            .and_then(|e| e.last_error.lock().unwrap().clone())
    }

    /// 查询任务进度快照（已下载/总量/活跃段数）。
    pub async fn progress(&self, id: TaskId) -> Result<DownloadProgress, DownloadError> {
        let entry = self.entry(id)?;
        Ok(DownloadProgress {
            downloaded: entry.stats.downloaded.load(Ordering::Relaxed),
            total: entry.stats.total.load(Ordering::Relaxed),
            active_segments: entry.stats.active_segments.load(Ordering::Relaxed),
        })
    }

    /// 任务列表（ID + 状态）。
    pub async fn list(&self) -> Vec<(TaskId, TaskState)> {
        let tasks = self.inner.tasks.read().unwrap();
        let mut out: Vec<(TaskId, TaskState)> = tasks
            .iter()
            .map(|(id, e)| (*id, *e.state.read().unwrap()))
            .collect();
        out.sort_by_key(|(id, _)| *id);
        out
    }

    /// 关闭：取消全部任务并等待 worker 退出。
    pub async fn shutdown(&self) {
        let entries: Vec<Arc<Entry>> = self.inner.tasks.read().unwrap().values().cloned().collect();
        for e in &entries {
            e.cancel.lock().await.cancel();
        }
        let mut handles: Vec<JoinHandle<()>> = Vec::new();
        for e in &entries {
            if let Some(h) = e.handle.lock().unwrap().take() {
                handles.push(h);
            }
        }
        for h in handles {
            let _ = h.await;
        }
        if let Some(agg) = self.inner.aggregator.lock().unwrap().take() {
            agg.abort();
        }
        if let Some(disp) = self.inner.dispatcher.lock().unwrap().take() {
            disp.abort();
        }
    }

    // ---------------- 内部 ----------------

    fn entry(&self, id: TaskId) -> Result<Arc<Entry>, DownloadError> {
        self.inner
            .tasks
            .read()
            .unwrap()
            .get(&id)
            .cloned()
            .ok_or(DownloadError::TaskNotFound(id))
    }

    /// 全局进度聚合循环。
    fn start_aggregator(&self) {
        let inner = self.inner.clone();
        let interval = inner.options.global_progress_interval;
        let handle = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            loop {
                ticker.tick().await;
                let tasks = inner.tasks.read().unwrap();
                let mut downloaded = 0u64;
                let mut total = 0u64;
                let mut active = 0u32;
                for e in tasks.values() {
                    downloaded += e.stats.downloaded.load(Ordering::Relaxed);
                    total += e.stats.total.load(Ordering::Relaxed);
                    if *e.state.read().unwrap() == TaskState::Downloading {
                        active += 1;
                    }
                }
                drop(tasks);
                let _ = inner.events.send(DownloadEvent::GlobalProgress {
                    active_tasks: active,
                    downloaded,
                    total,
                });
            }
        });
        *self.inner.aggregator.lock().unwrap() = Some(handle);
    }

    /// 队列派发循环：尽量消耗队列，名额不足时挂起等待通知。
    fn start_dispatcher(&self) {
        let inner = self.inner.clone();
        let handle = tokio::spawn(dispatch_loop(inner));
        *self.inner.dispatcher.lock().unwrap() = Some(handle);
    }
}

/// 构建客户端三元组：(HTTP/2, HTTP/1.1 并行, 可选 HTTP/3)。
/// - HTTP/2 常备：非限速源（Mojang/BMCLAPI/CurseForge 等）多路复用即可跑满，更快。
/// - HTTP/1.1 并行常备：每个请求独立 TCP 连接，见 [`h1_parallel_hosts`]——对 Modrinth
///   这类「按连接限速」的 CDN，H2 多路复用会把并发压到单连接，实测 H1 并行快 3.7 倍。
/// - HTTP/3 可选：`enable_http3` 且编译期启用 `http3` feature 时构建，运行时优先。
fn build_clients(
    options: &DownloadOptions,
    max_concurrent: usize,
    ip_health: Option<Arc<IpHealth>>,
) -> (reqwest::Client, reqwest::Client, Option<reqwest::Client>) {
    // 自定义解析器：按 IP 健康表过滤地址，并让「返回的地址」与「实际连接的地址」
    // 一一对应（失败归因的前提）。
    let with_resolver = |b: reqwest::ClientBuilder| match &ip_health {
        Some(h) => b.dns_resolver(Arc::new(TrackingResolver::new(h.clone()))),
        None => b,
    };
    // ⚠️ 不设 ClientBuilder::timeout：它是「整包总超时」（reqwest TotalTimeoutBody，
    // 从建连计时到 body 读完），慢源上稍大的文件永远下不完即被杀。TTFB 由 engine
    // 每请求的 tokio::time::timeout 守卫，body 传输由 idle watchdog 守卫。
    // HTTP/1.1 并行连接客户端（每个文件独立 TCP 连接）
    let h1_builder = reqwest::Client::builder()
        .connect_timeout(options.connect_timeout)
        .pool_idle_timeout(Duration::from_secs(60))
        .pool_max_idle_per_host(max_concurrent.clamp(1, 32))
        .user_agent(&options.user_agent)
        .http1_only()
        .tcp_keepalive(Some(Duration::from_secs(30)));
    let h1 = apply_proxy_and_tls(with_resolver(h1_builder), options)
        .build()
        .expect("构建 HTTP/1.1 客户端失败");

    let h2_builder = reqwest::Client::builder()
        .connect_timeout(options.connect_timeout)
        .pool_idle_timeout(Duration::from_secs(60))
        .pool_max_idle_per_host(max_concurrent.clamp(1, 32))
        .user_agent(&options.user_agent)
        .http2_adaptive_window(true)
        // 大帧合法上限为 2^24-1，但 h2 的 LengthDelimitedCodec 必须收满**整个**
        // DATA 帧才把字节交给 body 流：16MB 帧在慢/拥塞链路上会把 body 首字节
        // 延迟拉到十几秒，触发 20s 首字节看门狗（issue #366 日志里两个不同 host
        // 同时成片首字节超时）。256KB 把最坏首字节延迟压到亚秒~数秒级，帧头
        // 开销占比仍可忽略（<0.004%）。
        .http2_max_frame_size((256 * 1024) - 1)
        .tcp_keepalive(Some(Duration::from_secs(30)));
    let h2 = apply_proxy_and_tls(with_resolver(h2_builder), options)
        .build()
        .expect("构建 HTTP 客户端失败");

    #[cfg(feature = "http3")]
    if options.enable_http3 {
        let h3_builder = reqwest::Client::builder()
            .connect_timeout(options.connect_timeout)
            .pool_idle_timeout(Duration::from_secs(60))
            .pool_max_idle_per_host(max_concurrent.clamp(1, 32))
            .user_agent(&options.user_agent)
            .http3_prior_knowledge()
            .tcp_keepalive(Some(Duration::from_secs(30)));
        if let Ok(c) = apply_proxy_and_tls(h3_builder, options).build() {
            return (h2, h1, Some(c));
        }
    }

    (h2, h1, None)
}

/// 环境变量里是否配置了代理。reqwest 默认会读取这些变量且系统代理同样生效，
/// 此时连接对端是代理，IP 级归因无意义。
fn env_proxy_configured() -> bool {
    [
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "ALL_PROXY",
        "http_proxy",
        "https_proxy",
        "all_proxy",
    ]
    .iter()
    .any(|k| {
        std::env::var(k)
            .map(|v| !v.trim().is_empty())
            .unwrap_or(false)
    })
}
/// 应用代理 / 禁用代理 / 「忽略 TLS 证书校验」选项到客户端构建器。
/// 代理 URL 无法解析为绝对地址时静默跳过（不改变行为）；其余已有设置保持不变。
fn apply_proxy_and_tls(
    mut builder: reqwest::ClientBuilder,
    options: &DownloadOptions,
) -> reqwest::ClientBuilder {
    if options.no_proxy {
        builder = builder.no_proxy();
    }
    if let Some(url) = &options.proxy {
        if let Ok(proxy) = reqwest::Proxy::all(url) {
            builder = builder.proxy(proxy);
        }
    }
    if options.ignore_ssl_certs {
        builder = builder.danger_accept_invalid_certs(true);
    }
    builder
}

/// 派发循环：耗尽队列或信号量后挂起，等待 add/resume/worker 完成通知。
async fn dispatch_loop(inner: Arc<Inner>) {
    loop {
        loop {
            let id = match inner.queue.lock().unwrap().pop_front() {
                Some(id) => id,
                None => break,
            };
            let entry = match inner.tasks.read().unwrap().get(&id).cloned() {
                Some(e) => e,
                None => continue,
            };
            let permit = match inner.semaphore.clone().try_acquire_owned() {
                Ok(p) => p,
                Err(_) => {
                    inner.queue.lock().unwrap().push_front(id);
                    break;
                }
            };
            let run_inner = inner.clone();
            let run_entry = entry.clone();
            let handle = tokio::spawn(async move {
                worker(&run_inner, &run_entry, permit).await;
            });
            *entry.handle.lock().unwrap() = Some(handle);
        }
        inner.dispatch.notified().await;
    }
}

/// 目标路径占用守卫：Drop 时释放，覆盖成功/失败/取消/panic 所有出口。
struct DestGuard {
    set: Arc<StdMutex<HashSet<std::path::PathBuf>>>,
    key: std::path::PathBuf,
}

impl DestGuard {
    fn acquire(
        set: Arc<StdMutex<HashSet<std::path::PathBuf>>>,
        key: std::path::PathBuf,
    ) -> Option<Self> {
        {
            let mut guard = set.lock().unwrap();
            if !guard.insert(key.clone()) {
                return None;
            }
        }
        Some(Self { set, key })
    }
}

impl Drop for DestGuard {
    fn drop(&mut self) {
        self.set.lock().unwrap().remove(&self.key);
    }
}
/// 单任务 worker：状态机 + engine 执行 + 收尾 + 唤醒派发。
async fn worker(inner: &Arc<Inner>, entry: &Arc<Entry>, permit: tokio::sync::OwnedSemaphorePermit) {
    let id = entry.task.id;

    // 同一 dest 只允许一个任务写入：两个任务并行写同一个 .part 会交错覆盖字节，
    // 产出内容不可信的文件（issue #4）。占用失败即失败，不排队等待——排队会让
    // 上层批次误以为任务在正常推进。
    let dest_key = crate::engine::normalize_dest(&entry.task.dest);
    let Some(_dest_guard) = DestGuard::acquire(inner.dest_locks.clone(), dest_key) else {
        let detail = format!(
            "目标文件正在被另一个下载任务写入: {}",
            entry.task.dest.display()
        );
        *entry.last_error.lock().unwrap() = Some(detail.clone());
        {
            let mut st = entry.state.write().unwrap();
            *st = TaskState::Failed;
        }
        let _ = inner.events.send(DownloadEvent::StateChanged {
            id,
            state: TaskState::Failed,
            detail: Some(detail),
        });
        drop(permit);
        inner.dispatch.notify_one();
        return;
    };

    {
        let mut st = entry.state.write().unwrap();
        *st = TaskState::Downloading;
    }
    let _ = inner.events.send(DownloadEvent::StateChanged {
        id,
        state: TaskState::Downloading,
        detail: None,
    });

    // 合并全局默认 + 任务级请求头（任务级覆盖）
    let mut headers = reqwest::header::HeaderMap::new();
    for (k, v) in &inner.options.headers {
        if let (Ok(k), Ok(v)) = (
            k.parse::<reqwest::header::HeaderName>(),
            v.parse::<reqwest::header::HeaderValue>(),
        ) {
            headers.insert(k, v);
        }
    }
    for (k, v) in &entry.task.headers {
        if let (Ok(k), Ok(v)) = (
            k.parse::<reqwest::header::HeaderName>(),
            v.parse::<reqwest::header::HeaderValue>(),
        ) {
            headers.insert(k, v);
        }
    }
    let mut urls = Vec::with_capacity(entry.task.mirror_urls.len() + 1);
    urls.push(entry.task.url.clone());
    urls.extend(entry.task.mirror_urls.clone());
    // 已知挂掉的源排到最后（稳定排序保留其余相对顺序）：同一批小文件里
    // 不必每个文件都先去撞同一个死源、等一轮看门狗。
    {
        let dead = inner.host_dead.lock().unwrap();
        urls.sort_by_key(|u| {
            dead.get(&crate::engine::host_of(u))
                .is_some_and(|at| at.elapsed() < crate::engine::DEAD_HOST_TTL)
        });
    }

    // 按来源路由传输协议：限速 CDN（Modrinth 等）走 HTTP/1.1 并行，其余走 HTTP/2/3。
    // 日志展示整批候选 URL 的有效策略，实际每个请求由 RunContext::client_for 按
    // 当前 URL（含镜像轮换与重定向学习结果）动态选择。
    let any_h1 = {
        let learned = inner.learned_h1_hosts.lock().unwrap();
        urls.iter().any(|u| {
            let host = crate::engine::host_of(u);
            inner.options.host_needs_h1(&host) || learned.contains(&host)
        })
    };
    if any_h1 {
        let host = crate::engine::host_of(&urls[0]);
        let _ = inner.events.send(DownloadEvent::Log {
            level: LogLevel::Info,
            message: format!("按来源使用 HTTP/1.1 并行连接: {host}"),
        });
    }

    let max_segments = entry
        .task
        .max_segments
        .unwrap_or(inner.options.max_segments);
    let primary_host = crate::engine::host_of(&urls[0]);
    let mut segment_policy = inner.options.segment_policy_for_host(&primary_host);
    if let Some(size) = entry.task.segment_size {
        segment_policy.segment_size = size;
    }
    let _ = inner.events.send(DownloadEvent::Log {
        level: LogLevel::Info,
        message: format!(
            "[task {id}] 开始: url={} dest={} expected_size={:?} mirrors={} max_segments={} h1={}",
            entry.task.url,
            entry.task.dest.display(),
            entry.task.expected_size,
            entry.task.mirror_urls.len(),
            max_segments,
            any_h1,
        ),
    });

    let ctx = Arc::new(RunContext {
        task: entry.task.clone(),
        cancel: entry.cancel.lock().await.clone(),
        events: inner.events.clone(),
        headers,
        urls: StdMutex::new(urls),
        resolved_url: StdMutex::new(None),
        options: inner.options.clone(),
        segment_policy,
        stats: entry.stats.clone(),
        h2: inner.h2.clone(),
        h1: inner.h1.clone(),
        h3: inner.h3.clone(),
        segment_sem: inner.segment_sem.clone(),
        throttles: inner.throttles.clone(),
        last_response: Default::default(),
        worker: crate::engine::WorkerSlot::new(permit, inner.dispatch.clone()),
        limiter: inner.limiter.clone(),
        use_h3: AtomicBool::new(inner.h3.is_some()),
        host_probe: inner.host_probe.clone(),
        dead_hosts: inner.host_dead.clone(),
        learned_h1_hosts: inner.learned_h1_hosts.clone(),
        resolved_origins: inner.resolved_origins.clone(),
        ip_health: inner.ip_health.clone(),
        ranged_attempted: AtomicBool::new(false),
        recent_errors: StdMutex::new(std::collections::VecDeque::new()),
        segment_speeds: StdMutex::new(std::collections::HashMap::new()),
    });

    let result = inner.engine.run(&ctx).await;
    ctx.log_origin_stats();
    // 任务失败：清掉该主机的探测缓存，下次重试仍会重新探测（避免缓存盖住临时故障）；
    // 成功则保留缓存，同主机的后续大量小文件直接下载、不再逐文件探测。
    if result.is_err() {
        let key = crate::engine::probe_key(&entry.task.url);
        inner.host_probe.write().unwrap().remove(&key);
    }
    let (final_state, detail) = {
        let mut st = entry.state.write().unwrap();
        match result {
            Ok(()) => {
                *st = TaskState::Completed;
                *entry.last_error.lock().unwrap() = None;
                (TaskState::Completed, None)
            }
            Err(DownloadError::Cancelled) => (*st, None),
            Err(e) => {
                *st = TaskState::Failed;
                let recent = ctx.recent_errors();
                let mut detail = format!(
                    "{}（url={}，目标={}）",
                    crate::engine::redact_urls_in_text(&e.to_string()),
                    crate::engine::redact_urls_in_text(&entry.task.url),
                    entry.task.dest.display()
                );
                if !recent.is_empty() {
                    detail.push_str("；最近错误: ");
                    detail.push_str(&recent.join(" | "));
                }
                *entry.last_error.lock().unwrap() = Some(detail.clone());
                (TaskState::Failed, Some(detail))
            }
        }
    };
    let _ = inner.events.send(DownloadEvent::StateChanged {
        id,
        state: final_state,
        detail,
    });
    ctx.worker.finish().await;
    // 唤醒派发循环接手队列中的下一个任务
    inner.dispatch.notify_one();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_options_have_no_proxy_and_tls_verify() {
        let d = DownloadOptions::default();
        assert_eq!(d.proxy, None);
        assert!(!d.ignore_ssl_certs);
    }

    #[test]
    fn default_options_struct_literal_has_no_proxy_and_tls_verify() {
        // 验证字段已加入且可赋默认值，避免遗漏导致 struct 更新编译失败。
        let d = DownloadOptions {
            proxy: None,
            ignore_ssl_certs: false,
            ..DownloadOptions::default()
        };
        assert_eq!(d.proxy, None);
        assert!(!d.ignore_ssl_certs);
    }

    #[tokio::test]
    async fn manager_constructs_with_proxy_and_ignore_ssl_certs() {
        let opts = DownloadOptions {
            proxy: Some("http://127.0.0.1:7890".to_string()),
            ignore_ssl_certs: true,
            ..DownloadOptions::default()
        };
        let manager = DownloadManager::new(opts, 4);
        // 不应 panic；收尾清理后台聚合/派发任务，避免测试挂起。
        manager.shutdown().await;
    }

    #[test]
    fn host_routing_defaults_to_h2_except_listed_cdns() {
        // 默认：未强制 h1、未配置限速源 → 全部走 HTTP/2
        let d = DownloadOptions::default();
        assert!(!d.host_needs_h1("cdn.modrinth.com"));
        assert!(!d.host_needs_h1("libraries.minecraft.net"));

        // 按来源自动路由：仅命中 h1_parallel_hosts 的（含子域）走 H1，其余走 H2
        let d = DownloadOptions {
            h1_parallel_hosts: vec![
                "cdn.modrinth.com".to_string(),
                "cdn-alt.modrinth.com".to_string(),
                "mod.mcimirror.top".to_string(),
            ],
            ..Default::default()
        };
        assert!(d.host_needs_h1("cdn.modrinth.com"), "精确命中");
        assert!(d.host_needs_h1("cdn-alt.modrinth.com"), "官方备用落地域名");
        assert!(d.host_needs_h1("mod.mcimirror.top"), "MCIM 镜像");
        assert!(d.host_needs_h1("files.cdn.modrinth.com"), "子域命中");
        assert!(d.host_needs_h1("CDN.MODRINTH.COM"), "大小写不敏感");
        assert!(!d.host_needs_h1("127.0.0.1:8080"), "端口不影响匹配判定");
        assert!(
            !d.host_needs_h1("libraries.minecraft.net"),
            "非限速源保持 H2"
        );
        assert!(!d.host_needs_h1("edge.forgecdn.net"), "未列出主机保持 H2");

        // 强制 h1：所有主机都走 H1
        let d = DownloadOptions {
            http1_parallel: true,
            ..Default::default()
        };
        assert!(d.host_needs_h1("libraries.minecraft.net"));
    }

    #[test]
    fn h1_hosts_use_smaller_segment_policy_with_optional_override() {
        let d = DownloadOptions {
            h1_parallel_hosts: vec!["cdn.modrinth.com".to_string()],
            ..Default::default()
        };
        let h1 = d.segment_policy_for_host("cdn.modrinth.com");
        assert_eq!(h1.split_threshold, 1024 * 1024);
        assert_eq!(h1.segment_size, 2 * 1024 * 1024);
        assert_eq!(h1.min_split_remaining, 512 * 1024);
        let other = d.segment_policy_for_host("libraries.minecraft.net");
        assert_eq!(other, crate::task::SegmentPolicy::default());

        let custom = crate::task::SegmentPolicy {
            split_threshold: 1234,
            segment_size: 5678,
            min_split_remaining: 90,
        };
        let d = DownloadOptions {
            h1_parallel_hosts: vec!["cdn.modrinth.com".to_string()],
            h1_segment_policy: Some(custom),
            ..Default::default()
        };
        assert_eq!(d.segment_policy_for_host("cdn.modrinth.com"), custom);
    }
}
