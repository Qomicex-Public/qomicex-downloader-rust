# API规范

> 生成时间：2026-08-06 23:31

# qomicex-downloader API 规范

`crate-type = ["lib"]`，异步 API，全部依赖 tokio 运行时（调用方自行创建）。

## 快速上手

```rust
use qomicex_downloader::{DownloadManager, DownloadOptions, DownloadTask, TaskState};
use std::path::PathBuf;

#[tokio::main]
async fn main() {
    let manager = DownloadManager::new(DownloadOptions::default(), 4);
    let mut rx = manager.subscribe();

    let id = manager.add(
        DownloadTask::new("https://example.com/asset.jar", PathBuf::from("./asset.jar"))
            .with_header("Authorization", "Bearer xxx")
            .with_mirrors(["https://mirror.example.com/asset.jar".to_string()]),
    );

    while let Ok(ev) = rx.recv().await {
        println!("{ev:?}");
        if matches!(manager.state(id).await, Ok(TaskState::Completed | TaskState::Failed)) {
            break;
        }
    }
    manager.shutdown().await;
}
```

## 类型

### `DownloadOptions`（全局默认，`Default` 实现）
| 字段 | 默认 | 说明 |
|------|------|------|
| `user_agent` | `qomicex-downloader/0.1.0` | 全局 UA |
| `headers` | `[]` | 全局默认请求头（任务级同名覆盖） |
| `timeout` | 60s | 单请求总超时 |
| `connect_timeout` | 15s | 连接超时 |
| `max_retries` | 5 | 分片级重试次数（真错误才扣；耗尽后进入下一轮） |
| `retry_base_delay` | 500ms | 重试退避基数（×2ⁿ + 抖动） |
| `segment_size` | 8MB | 分片大小 |
| `max_segments` | 16 | 任务内最大并发段数 |
| `max_total_segments` | 64 | 全局段许可上限（跨任务） |
| `split_threshold` | 10MB | 超过才分片，小文件直传 |
| `watchdog_idle_timeout` | 60s | L2：已出字节后断流判失败 |
| `watchdog_first_byte_timeout` | 20s | L2：等待响应体首字节超时 |
| `watchdog_rebuild_min_runtime` | 10s | L1：段最短运行时间 |
| `watchdog_rebuild_min_bytes` | 1MB | L1：段最少已收字节 |
| `watchdog_rebuild_slow_duration` | 15s | L1：持续低速时长 |
| `watchdog_rebuild_ratio` | 0.25 | L1：低于同批中位数 × 该系数 |
| `watchdog_rebuild_limit` | 3 | L1：单段软重启上限 |
| `watchdog_rebuild_cooldown` | 2s | L1：软重启冷却 |
| `watchdog_end_stage_factor` | 2 | 剩余 < segment_size × 该值视为末端 |
| `segment_rounds` | 3 | 单段完整重试轮数 |
| `watchdog_slow_factor` | 0.3 | 兼容字段，已由 `watchdog_rebuild_ratio` 取代 |
| `watchdog_slow_samples` | 5 | 兼容字段，已由 `watchdog_rebuild_slow_duration` 取代 |
| `split_sample_interval` | 3s | 动态拆分检查周期 |
| `progress_throttle` | 150ms | 任务级进度事件节流 |
| `global_progress_interval` | 250ms | 全局进度聚合周期 |
| `enable_http3` | `false` | 启用 HTTP/3 优先连接（需编译期 `--features http3` + `--cfg reqwest_unstable`）；运行时连接类失败自动回退 HTTP/2 |
| `http3_fallback` | `true` | 是否允许 HTTP/3 连接失败时回退 HTTP/2。`false` = 强制只走 HTTP/3，连接失败直接报错（不降级）。仅在 `enable_http3` 且编译期启用 `http3` feature 时生效 |
| `http1_parallel` | `false` | 强制所有请求走 HTTP/1.1 并行连接 |
| `h1_parallel_hosts` | `[]` | 按来源走 H1 的主机/子域列表，按请求落地主机动态匹配 |
| `h1_segment_policy` | `None` | 覆盖 H1 主机的分段策略；None 使用 1MB/2MB/512KB 默认值 |

### `SegmentPolicy`
`split_threshold` / `segment_size` / `min_split_remaining`：普通主机默认 10MB/8MB/2MB，
H1 主机默认 1MB/2MB/512KB；任务级 `with_segment_size` 仍覆盖段大小。

`DownloadOptions::host_needs_h1(host)` 判断主机是否命中 H1 列表或强制 H1；
`DownloadOptions::segment_policy_for_host(host)` 解析对应分段策略。

### `DownloadTask`（builder）
```rust
DownloadTask::new(url, dest)
    .with_header(name, value)      // 任务级头（覆盖全局）
    .with_mirrors([urls])          // 镜像 URL（探测失败/重试耗尽时轮换）
    .with_max_segments(n)
    .with_max_retries(n)
    .with_segment_size(n)
```

### `TaskState`
`Queued → Downloading → Completed / Paused ⇄ Downloading / Failed / Cancelled`

### `DownloadEvent`（三级进度，broadcast 通道容量 1024）
```rust
StateChanged { id, state, detail: Option<String> }
Progress { id, downloaded, total, speed_bps, active_segments }   // 节流 150ms
GlobalProgress { active_tasks, downloaded, total }                 // 聚合 250ms
Log { level: LogLevel, message }                                   // Debug/Info/Warn/Error
```

## `DownloadManager` API

| 方法 | 签名 | 说明 |
|------|------|------|
| `new` | `(DownloadOptions, max_concurrent: usize)` | 全局并发任务数上限 |
| `subscribe` | `() -> broadcast::Receiver<DownloadEvent>` | 订阅三级进度事件 |
| `add` | `(DownloadTask) -> TaskId` | 入队（同步返回，有空位立即启动） |
| `pause` | `async (id) -> Result<()>` | 暂停（.part 保留） |
| `resume` | `async (id) -> Result<()>` | 恢复（并发满则排队） |
| `cancel` | `async (id) -> Result<()>` | 取消（删除 .part） |
| `remove` | `async (id) -> Result<()>` | 取消并清理条目 |
| `state` | `async (id) -> Result<TaskState>` | 查询状态 |
| `last_error` | `async (id) -> Option<String>` | 查询最近一次失败原因（广播事件丢失时轮询兜底） |
| `list` | `async () -> Vec<(TaskId, TaskState)>` | 任务列表 |
| `shutdown` | `async ()` | 取消全部任务并等待退出 |

## 错误（`DownloadError`）

`Http` / `HttpStatus{status,url}` / `Io` / `TaskNotFound` / `Cancelled` / `Incomplete{expected,actual}` / `Exhausted` / `Other`

## 约定

- `add()` 为同步 API（短临界区 std 锁），可在任意线程调用
- 任务终态事件：`Completed` / `Failed(detail)` / `Cancelled`；暂停不终态
- `.part` 文件与目标同目录，命名 `<dest>.part`
- 线程安全：`DownloadManager` 可 `Arc` 共享跨线程


## 修订记录
| 日期 | 版本 | 修改内容 | 修改人 |
| 2026-08-06 | v1.0 | 初版创建 | AI Agent |

### 2026-08-07 更新
### `DownloadTask`（builder）
```rust
DownloadTask::new(url, dest)
    .with_header(name, value)      // 任务级头（覆盖全局）
    .with_mirrors([urls])          // 镜像 URL（探测失败/重试耗尽时轮换）
    .with_max_segments(n)
    .with_max_retries(n)
    .with_segment_size(n)
    .with_sha256([u8; 32])         // SHA-256 校验和（原始字节）
    .with_sha256_hex("64位hex")    // SHA-256 校验和（hex，无效忽略）
    .with_sha1([u8; 20])           // SHA-1 校验和（原始字节）
    .with_sha1_hex("40位hex")      // SHA-1 校验和（hex，无效忽略）
    .with_expected_size(n)         // 期望字节数（无摘要时用于截断检测）
```

### 2026-10-21 更新：落盘内容校验

`finalize` 依次按 **SHA-256 → SHA-1 → 期望大小** 校验（摘要优先：大小不符必然摘要也不符）。
三者都未提供时不校验。校验不符返回 `ChecksumMismatch`，`Engine` 删除 `.part` 与 `.part.meta`
后**换到下一个镜像**重下一次（无镜像时同源重下一次）；内容不符多是源给了坏字节，
同源重试通常拿回同样的字节。

`expected_size` 只有在没有摘要时才生效；调用方有摘要时应同时提供摘要，避免仅靠大小判定。

## `DownloadManager` API

| 方法 | 签名 | 说明 |
|------|------|------|
| `new` | `(DownloadOptions, max_concurrent: usize)` | 全局并发任务数上限 |
| `subscribe` | `() -> broadcast::Receiver<DownloadEvent>` | 订阅三级进度事件 |
| `add` | `(DownloadTask) -> TaskId` | 入队（同步返回，有空位立即启动） |
| `pause` | `async (id) -> Result<()>` | 暂停（.part 保留） |
| `resume` | `async (id) -> Result<()>` | 恢复（并发满则排队） |
| `retry` | `async (id) -> Result<()>` | 重试 Failed/Cancelled 任务（.part 保留则续传） |
| `cancel` | `async (id) -> Result<()>` | 取消（删除 .part） |
| `remove` | `async (id) -> Result<()>` | 取消并清理条目 |
| `state` | `async (id) -> Result<TaskState>` | 查询状态 |
| `last_error` | `async (id) -> Option<String>` | 查询最近一次失败原因（广播事件丢失时轮询兜底） |
| `list` | `async () -> Vec<(TaskId, TaskState)>` | 任务列表 |
| `shutdown` | `async ()` | 取消全部任务并等待退出 |

## 错误（`DownloadError`）

`Http` / `HttpStatus{status,url}` / `Io` / `TaskNotFound` / `Cancelled` / `Incomplete{expected,actual}` / `ChecksumMismatch{expected,actual}` / `Exhausted` / `Other`

### 2026-12-20 更新：H1 动态路由与分段续传

- 流式请求按当前 URL 动态选 H1/H2/H3；重定向落地到 H1 主机时学习源主机并最多重发一次。
- 流式重试在总长已知、Range 可用且 `.part` 有效时携带 Range 续传（206 追加 / 200 清零重写 / 416 重启）。
- 全局段许可改为任务内公平等待；重试退避与 L1 冷却期间释放许可。
- DNS 解析返回全部候选地址，仅单候选失败时按 IP 拉黑。
- Debug 日志中的 `tail_rescue=true` 标记额外尾段救援，`[origin_stats]` 汇总同一管理器内当前来源的请求、单响应体传输速度及拆分收益。日志用于诊断，字段含义见[下载核心架构](../2-架构设计/下载核心架构.md#来源统计)。
- 动态拆分由分段完成事件和固定节拍共同触发。每轮实际拆分后等待一个采样窗口再评估收益，容许最多 5% 且不超过 20 ms 的定时偏差。默认周期为 3s。
- 已知大小且 Range 探测缓存可用时可跳过嗅探 GET 直接分片。
