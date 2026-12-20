// Copyright (C) 2026 Qomicex Launcher Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

use std::path::PathBuf;
use std::time::Duration;

/// 任务 ID。
pub type TaskId = u64;

/// 任务状态。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TaskState {
    /// 已加入队列，等待并发名额。
    Queued,
    /// 下载中。
    Downloading,
    /// 已暂停（.part 保留，可续传）。
    Paused,
    /// 已完成（.part 已原子重命名为目标文件）。
    Completed,
    /// 失败（重试/镜像耗尽）。
    Failed,
    /// 已取消（.part 已删除）。
    Cancelled,
}

/// 日志级别（用于 `DownloadEvent::Log`）。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogLevel {
    Debug,
    Info,
    Warn,
    Error,
}

/// 三级进度事件之一。
#[derive(Clone, Debug)]
pub enum DownloadEvent {
    /// 任务状态变更。
    StateChanged {
        id: TaskId,
        state: TaskState,
        detail: Option<String>,
    },
    /// 任务级进度（已节流，默认 150ms 合并）。
    Progress {
        id: TaskId,
        downloaded: u64,
        total: u64,
        /// 字节/秒（节流窗口内平均）。
        speed_bps: u64,
        active_segments: u32,
    },
    /// 全局聚合进度（manager 周期性汇总所有任务）。
    GlobalProgress {
        active_tasks: u32,
        downloaded: u64,
        total: u64,
    },
    /// 日志事件（重试、看门狗重建、降级等）。
    Log { level: LogLevel, message: String },
}

/// 单任务的分片策略：按主机类型解析后存入 RunContext，一次任务内保持一致。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SegmentPolicy {
    pub split_threshold: u64,
    pub segment_size: u64,
    pub min_split_remaining: u64,
}

impl Default for SegmentPolicy {
    fn default() -> Self {
        Self {
            split_threshold: 10 * 1024 * 1024,
            segment_size: 8 * 1024 * 1024,
            min_split_remaining: 2 * 1024 * 1024,
        }
    }
}

/// H1 并行主机（按连接限速 CDN）更积极分段：中等文件也能多连接并行。
pub fn h1_segment_policy() -> SegmentPolicy {
    SegmentPolicy {
        split_threshold: 1024 * 1024,
        segment_size: 2 * 1024 * 1024,
        min_split_remaining: 512 * 1024,
    }
}

/// 全局默认配置，由 `DownloadManager::new` 传入。
#[derive(Clone, Debug)]
pub struct DownloadOptions {
    /// 全局默认 User-Agent。
    pub user_agent: String,
    /// 全局默认请求头（任务级同名头可覆盖）。
    pub headers: Vec<(String, String)>,
    /// 单次请求总超时。
    pub timeout: Duration,
    /// 连接建立超时。
    pub connect_timeout: Duration,
    /// 分片级最大重试次数（耗尽后降级整文件重试）。
    pub max_retries: u32,
    /// 重试基础退避（实际为 base × 2^n + 随机抖动）。
    pub retry_base_delay: Duration,
    /// 分片大小（总大小超过 `split_threshold` 时按此分片）。
    pub segment_size: u64,
    /// 任务内最大并发段数（动态拆分的上限）。
    pub max_segments: u32,
    /// 全局并行段上限（所有任务合计）。任务并发数 × 段数即连接数；无全局上限时
    /// 批量下载会线性增长，打满文件句柄并触发服务端限流（issue #5）。
    pub max_total_segments: u32,
    /// 全局下载速率上限（字节/秒，跨任务共享）。None = 不限速（issue #10）。
    pub max_download_speed: Option<u64>,
    /// 超过该大小才分片；小文件单请求直传。
    pub split_threshold: u64,
    /// 看门狗：段内无任何数据到达超过该时长 → 重建段。
    pub watchdog_idle_timeout: Duration,
    /// 看门狗：等待响应体**首字节**的超时。比 idle 短，用于快速识别
    /// 「回了响应头但 body 一直不来」的死节点（实测镜像挂起即此形态）。
    pub watchdog_first_byte_timeout: Duration,
    /// 看门狗：当前速度持续低于平滑速度 × 该系数 → 重建段。
    ///
    /// 已由 [`Self::watchdog_rebuild_ratio`] 取代，保留字段仅为兼容既有调用方。
    pub watchdog_slow_factor: f64,
    /// 看门狗：连续多少次低速采样触发重建。
    ///
    /// 已由 [`Self::watchdog_rebuild_slow_duration`] 取代，保留字段仅为兼容既有调用方。
    pub watchdog_slow_samples: u32,
    /// 看门狗 L1 软重启：段已运行超过该时长才允许触发（避免刚启动误杀）。
    pub watchdog_rebuild_min_runtime: Duration,
    /// 看门狗 L1 软重启：段至少已接收的字节数（避免小段被反复重启）。
    pub watchdog_rebuild_min_bytes: u64,
    /// 看门狗 L1 软重启：持续低速达到该时长才触发。
    pub watchdog_rebuild_slow_duration: Duration,
    /// 看门狗 L1 软重启：低于同批活跃段速度中位数 × 该系数视为「异常慢」。
    pub watchdog_rebuild_ratio: f64,
    /// 看门狗 L1 软重启：单段最多软重启次数；超限后容忍慢速继续传，不判失败。
    pub watchdog_rebuild_limit: u32,
    /// 看门狗 L1 软重启：两次软重启之间的冷却时间（防抖动）。
    pub watchdog_rebuild_cooldown: Duration,
    /// 末端阶段判定：剩余字节 < `segment_size × 该系数` 时启用 L1 软重启。
    pub watchdog_end_stage_factor: u64,
    /// 单个段最多经历几轮完整重试（每轮重新获得 `max_retries` 预算）。
    /// 单段耗尽不再让整个文件改走单连接流式。
    pub segment_rounds: u32,
    /// 动态拆分：速度采样周期。
    pub split_sample_interval: Duration,
    /// 进度事件节流周期。
    pub progress_throttle: Duration,
    /// 全局进度聚合周期。
    pub global_progress_interval: Duration,
    /// 启用 HTTP/3（QUIC）优先连接。仅当编译期启用了 `http3` Cargo feature 时生效；
    /// 未启用该 feature 时此开关被忽略并回退 HTTP/2。默认 false。
    pub enable_http3: bool,
    /// 是否允许 HTTP/3 在连接失败时自动回退到 HTTP/2。`true` = 运行时协议回退
    /// （服务器不支持 HTTP/3/QUIC 握手失败时切回 H2 重试）；`false` = 强制执行
    /// HTTP/3，连接失败直接报错（不降级）。仅在 `enable_http3` 且编译期启用
    /// `http3` feature 时生效。默认 true（保持既有回退行为）。
    pub http3_fallback: bool,
    /// 可选的完整代理 URL（如 `http://127.0.0.1:7890`、`socks5://127.0.0.1:1080`）。
    /// `None` = 不使用自定义代理。仅当 URL 可解析为绝对地址时才应用，否则静默忽略。
    /// 设置了非 `None` 的代理会同时禁掉系统代理（reqwest 语义）。
    pub proxy: Option<String>,
    /// 为 `true` 时禁用所有代理（含系统代理），等价于 reqwest `ClientBuilder::no_proxy()`。
    /// 默认 false（保持 reqwest 默认行为 = 使用系统代理）。与 `proxy` 同时为 true 时，
    /// `no_proxy` 先生效（结果=完全无代理）。
    pub no_proxy: bool,
    /// 为 `true` 时禁用 TLS 证书校验（等价于 reqwest
    /// `danger_accept_invalid_certs(true)`），用于自签/不受信任证书的场景。默认 false。
    pub ignore_ssl_certs: bool,
    /// 为 `true` 时强制下载一律走 HTTP/1.1 并行连接（每个文件独立 TCP 连接）。
    /// 默认 `false` = 按来源自动路由：见 [`h1_parallel_hosts`]。
    pub http1_parallel: bool,
    /// 是否按 **IP** 而不是域名记录下载源健康状态。
    ///
    /// 同一域名背后常是多家 CDN（如 BMCLAPI、ForgeCDN），部分节点几乎不可用；
    /// 按域名拉黑会连带废弃好节点。开启后失败只拉黑该次连接的 IP，并让解析器
    /// 优先返回未拉黑的地址。走 HTTP 代理时连接对端是代理，归因会失真，
    /// 因此 proxy / 系统代理生效时自动关闭（见 manager）。
    pub ip_level_blocking: bool,
    /// 「按来源自动路由」：命中这些主机的文件强制走 HTTP/1.1 并行连接，其余主机走
    /// HTTP/2 多路复用。用于规避「按连接限速」CDN 上 H2 多路复用把并发压到单连接的
    /// 吞吐瓶颈（实测 Modrinth CDN 上 H1 并行快 3.7 倍），同时保留非限速源（Mojang/
    /// BMCLAPI/CurseForge 等）在多路复用下的速度。空列表 = 全部走 HTTP/2（除非
    /// [`http1_parallel`] 强制开启）。主机匹配：精确或子域（如 `cdn.modrinth.com`）。
    pub h1_parallel_hosts: Vec<String>,
    /// 覆盖 H1 主机的分段策略；None 用 [`h1_segment_policy`] 默认值。
    pub h1_segment_policy: Option<SegmentPolicy>,
}

impl DownloadOptions {
    /// 按主机类型解析本任务有效的分段策略。
    pub fn segment_policy_for_host(&self, host: &str) -> SegmentPolicy {
        if self.host_needs_h1(host) {
            self.h1_segment_policy.unwrap_or_else(h1_segment_policy)
        } else {
            SegmentPolicy {
                split_threshold: self.split_threshold,
                segment_size: self.segment_size,
                min_split_remaining: SegmentPolicy::default().min_split_remaining,
            }
        }
    }

    /// 该主机是否需要强制走 HTTP/1.1 并行连接（精确或子域匹配，忽略端口）。
    pub fn host_needs_h1(&self, host: &str) -> bool {
        if self.http1_parallel {
            return true;
        }
        let host = normalize_host(host);
        self.h1_parallel_hosts.iter().any(|entry| {
            let entry = normalize_host(entry);
            if entry.is_empty() {
                return false;
            }
            host == entry || host.ends_with(&format!(".{entry}"))
        })
    }
}

fn normalize_host(host: &str) -> String {
    let host = host.trim().to_ascii_lowercase();
    if host.starts_with('[') {
        return host;
    }
    match host.rsplit_once(':') {
        Some((h, port)) if !port.is_empty() && port.chars().all(|c| c.is_ascii_digit()) => {
            h.to_string()
        }
        _ => host,
    }
}

impl Default for DownloadOptions {
    fn default() -> Self {
        Self {
            user_agent: "qomicex-downloader/0.1.0".to_string(),
            headers: Vec::new(),
            timeout: Duration::from_secs(60),
            connect_timeout: Duration::from_secs(15),
            max_retries: 5,
            retry_base_delay: Duration::from_millis(500),
            segment_size: 8 * 1024 * 1024,
            max_segments: 16,
            max_total_segments: 64,
            max_download_speed: None,
            split_threshold: 10 * 1024 * 1024,
            watchdog_idle_timeout: Duration::from_secs(60),
            watchdog_first_byte_timeout: Duration::from_secs(20),
            watchdog_slow_factor: 0.3,
            watchdog_slow_samples: 5,
            watchdog_rebuild_min_runtime: Duration::from_secs(10),
            watchdog_rebuild_min_bytes: 1024 * 1024,
            watchdog_rebuild_slow_duration: Duration::from_secs(15),
            watchdog_rebuild_ratio: 0.25,
            watchdog_rebuild_limit: 3,
            watchdog_rebuild_cooldown: Duration::from_secs(2),
            watchdog_end_stage_factor: 2,
            segment_rounds: 3,
            split_sample_interval: Duration::from_secs(3),
            progress_throttle: Duration::from_millis(150),
            global_progress_interval: Duration::from_millis(250),
            enable_http3: false,
            http3_fallback: true,
            proxy: None,
            no_proxy: false,
            ignore_ssl_certs: false,
            http1_parallel: false,
            h1_parallel_hosts: Vec::new(),
            h1_segment_policy: None,
            ip_level_blocking: true,
        }
    }
}

/// 单个下载任务。`url` 与 `dest` 为必填，其余字段可选覆盖全局默认。
#[derive(Clone, Debug)]
pub struct DownloadTask {
    /// 下载源 URL。
    pub url: String,
    /// 目标文件路径（最终文件名；中间态写入 `dest` 同级 `.part` 文件）。
    pub dest: PathBuf,
    /// 任务级请求头，同名覆盖全局默认。
    pub headers: Vec<(String, String)>,
    /// 镜像 URL 列表（重试耗尽后按顺序轮换；二期完整镜像测速在此扩展）。
    pub mirror_urls: Vec<String>,
    /// 覆盖 `DownloadOptions::max_segments`。
    pub max_segments: Option<u32>,
    /// 覆盖 `DownloadOptions::max_retries`。
    pub max_retries: Option<u32>,
    /// 覆盖 `DownloadOptions::segment_size`。
    pub segment_size: Option<u64>,
    /// 可选 SHA-256 校验和（下载完成后验证，不匹配自动重下一次）。
    pub sha256: Option<[u8; 32]>,
    /// 可选的 SHA-1（Minecraft 仓库多用它）。与 `sha256` 至少给一个才能本地复用。
    pub sha1: Option<[u8; 20]>,
    /// 本地复用搜索目录（issue #11）：按摘要找到同内容文件后直接复制。
    pub reuse_dirs: Vec<PathBuf>,
    /// 已知文件大小；提供时可在联网探测前完成本地复用（0 次网络请求）。
    pub expected_size: Option<u64>,
    /// 内部任务 ID（由 manager 分配）。
    pub(crate) id: TaskId,
}

impl DownloadTask {
    /// 创建任务（其余字段走全局默认）。
    pub fn new(url: impl Into<String>, dest: impl Into<PathBuf>) -> Self {
        Self {
            url: url.into(),
            dest: dest.into(),
            headers: Vec::new(),
            mirror_urls: Vec::new(),
            max_segments: None,
            max_retries: None,
            segment_size: None,
            sha256: None,
            sha1: None,
            reuse_dirs: Vec::new(),
            expected_size: None,
            id: 0,
        }
    }

    /// 追加任务级请求头。
    pub fn with_header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    /// 设置镜像 URL 列表。
    pub fn with_mirrors(mut self, urls: impl IntoIterator<Item = String>) -> Self {
        self.mirror_urls = urls.into_iter().collect();
        self
    }

    /// 覆盖最大并发段数。
    pub fn with_max_segments(mut self, n: u32) -> Self {
        self.max_segments = Some(n);
        self
    }

    /// 覆盖分片级最大重试次数。
    pub fn with_max_retries(mut self, n: u32) -> Self {
        self.max_retries = Some(n);
        self
    }

    /// 覆盖分片大小。
    pub fn with_segment_size(mut self, n: u64) -> Self {
        self.segment_size = Some(n);
        self
    }

    /// 设置 SHA-256 校验和（原始字节）。
    pub fn with_sha256(mut self, digest: [u8; 32]) -> Self {
        self.sha256 = Some(digest);
        self
    }

    /// 设置 SHA-256 校验和（64 位十六进制字符串，无效则忽略）。
    pub fn with_sha256_hex(mut self, hex: &str) -> Self {
        self.sha256 = parse_hex_sha256(hex);
        self
    }

    /// 设置 SHA-1 校验和（用于本地复用与内容识别）。
    pub fn with_sha1(mut self, sha1: [u8; 20]) -> Self {
        self.sha1 = Some(sha1);
        self
    }

    /// 设置 SHA-1 校验和（40 位十六进制字符串，无效则忽略）。
    pub fn with_sha1_hex(mut self, hex: &str) -> Self {
        self.sha1 = parse_hex_sha1(hex);
        self
    }

    /// 设置本地复用搜索目录（issue #11）。
    pub fn with_reuse_dirs(mut self, dirs: impl IntoIterator<Item = PathBuf>) -> Self {
        self.reuse_dirs = dirs.into_iter().collect();
        self
    }

    /// 声明已知文件大小：可在联网探测前直接复用本地文件。
    pub fn with_expected_size(mut self, size: u64) -> Self {
        self.expected_size = Some(size);
        self
    }

    /// `.part` 中间文件路径（与目标同目录，文件名追加 `.part`）。
    pub(crate) fn part_path(&self) -> PathBuf {
        let name = self
            .dest
            .file_name()
            .map(|s| s.to_string_lossy().into_owned())
            .unwrap_or_else(|| "download".to_string());
        self.dest.with_file_name(format!("{name}.part"))
    }
}

/// 解析 64 字符十六进制 SHA-256（无效返回 None）。
pub(crate) fn parse_hex_sha256(hex: &str) -> Option<[u8; 32]> {
    let hex = hex.trim();
    if hex.len() != 64 {
        return None;
    }
    let mut out = [0u8; 32];
    for (i, chunk) in hex.as_bytes().chunks(2).enumerate() {
        let hi = (chunk[0] as char).to_digit(16)?;
        let lo = (chunk[1] as char).to_digit(16)?;
        out[i] = ((hi << 4) | lo) as u8;
    }
    Some(out)
}

/// 解析 40 字符十六进制 SHA-1（无效返回 None）。
pub(crate) fn parse_hex_sha1(hex: &str) -> Option<[u8; 20]> {
    let hex = hex.trim();
    if hex.len() != 40 {
        return None;
    }
    let mut out = [0u8; 20];
    for (i, chunk) in hex.as_bytes().chunks(2).enumerate() {
        let hi = (chunk[0] as char).to_digit(16)?;
        let lo = (chunk[1] as char).to_digit(16)?;
        out[i] = ((hi << 4) | lo) as u8;
    }
    Some(out)
}
