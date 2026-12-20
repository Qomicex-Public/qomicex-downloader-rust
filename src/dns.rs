// Copyright (C) 2026 Qomicex Launcher Contributors
// SPDX-License-Identifier: GPL-3.0-or-later

//! 按 **IP** 而不是按域名记录下载源的健康状态。
//!
//! 同一个域名（如 `bmclapi2.bangbang93.com`、`mediafilez.forgecdn.net`）背后常是
//! 多家 CDN，解析结果随地域/时间变化：其中一部分节点很快，另一部分几乎不可用。
//! 按域名拉黑会把好节点一起废掉，因此这里：
//!
//! - 自定义 [`Resolve`] 用 `lookup_host` 取地址列表，跳过已拉黑的 IP，并把全部
//!   候选地址交给连接层，连接失败时自动回退到下一节点；
//! - 仅当上次只返回单一候选时失败才精确拉黑该 IP；多候选依赖连接层回退与
//!   成功响应的 `remote_addr()` 清除黑名单，避免错杀好节点；
//! - 某个 host 的 IP **全部**不可用时会清空该 host 的黑名单（宁可再试一次，
//!   也不要永久废掉一个域名）。
//!
//! 已知限制：走 HTTP 代理时连接对端是代理而非源站，`remote_addr()` 失去意义，
//! 调用方应关闭本机制（见 `DownloadOptions::ip_level_blocking` 的注释）。

use std::collections::HashMap;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use reqwest::dns::{Addrs, Name, Resolve, Resolving};

/// 单个 IP 的拉黑时长。短于常见 CDN 抖动恢复时间。
const IP_DEAD_TTL: Duration = Duration::from_secs(120);
/// DNS 结果缓存时长（避免每个连接都重新解析）。
const DNS_TTL: Duration = Duration::from_secs(60);

#[derive(Default)]
struct HostState {
    addrs: Vec<IpAddr>,
    resolved_at: Option<Instant>,
    /// 轮询游标：连续失败时能换到下一个 IP，而不是一直撞同一个。
    cursor: usize,
    dead: HashMap<IpAddr, Instant>,
    /// 最近一次返回给连接层的候选集合（仅单候选失败时可精确归因）。
    last_served: Vec<IpAddr>,
}

impl HostState {
    fn is_dead(&self, ip: &IpAddr) -> bool {
        self.dead
            .get(ip)
            .is_some_and(|at| at.elapsed() < IP_DEAD_TTL)
    }

    fn prune(&mut self) {
        self.dead.retain(|_, at| at.elapsed() < IP_DEAD_TTL);
    }
}

/// 跨连接共享的 IP 健康状态。
#[derive(Default)]
pub struct IpHealth {
    hosts: Mutex<HashMap<String, HostState>>,
}

impl IpHealth {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// 按游标轮转返回全部候选：存活 IP 在前、黑名单在后；全黑时清空自愈。
    /// 返回多地址让 hyper/reqwest 在连接失败时自动回退到下一节点，而不是
    /// 撞死单个 IP 直到 connect timeout。
    fn pick(&self, host: &str, addrs: Vec<IpAddr>) -> Vec<IpAddr> {
        if addrs.is_empty() {
            return Vec::new();
        }
        let mut map = self.hosts.lock().unwrap();
        let st = map.entry(host.to_string()).or_default();
        st.prune();
        st.addrs = addrs;
        st.resolved_at = Some(Instant::now());

        // 全黑：说明这个域名整体不可用，清空黑名单重新试，避免永久封禁。
        if st.addrs.iter().all(|ip| st.is_dead(ip)) {
            st.dead.clear();
        }

        let n = st.addrs.len();
        let start = st.cursor % n;
        let mut live = Vec::with_capacity(n);
        let mut dead = Vec::new();
        for off in 0..n {
            let ip = st.addrs[(start + off) % n];
            if st.is_dead(&ip) {
                dead.push(ip);
            } else {
                live.push(ip);
            }
        }
        let mut result = live;
        result.extend(dead);
        st.cursor = (st.cursor + 1) % n;
        st.last_served = result.clone();
        result
    }

    /// 仍在 TTL 内的解析结果（避免每个连接都重新查询 DNS）。
    fn cached_addrs(&self, host: &str) -> Option<Vec<IpAddr>> {
        let map = self.hosts.lock().unwrap();
        let st = map.get(host)?;
        let at = st.resolved_at?;
        if at.elapsed() < DNS_TTL && !st.addrs.is_empty() {
            Some(st.addrs.clone())
        } else {
            None
        }
    }

    /// 本次失败归因到 IP。仅当上次只返回单一候选时才能精确拉黑该 IP；
    /// 多候选时连接层会自动尝试其他地址，不盲目拉黑好节点。
    pub fn mark_failure(&self, host: &str) -> bool {
        let mut map = self.hosts.lock().unwrap();
        let Some(st) = map.get_mut(host) else {
            return false;
        };
        if st.last_served.len() != 1 {
            return false;
        }
        let Some(ip) = st.last_served.first().copied() else {
            return false;
        };
        st.dead.insert(ip, Instant::now());
        true
    }

    /// 成功：该 IP 确认可用，移出黑名单。
    pub fn mark_ok(&self, host: &str, ip: IpAddr) {
        let mut map = self.hosts.lock().unwrap();
        if let Some(st) = map.get_mut(host) {
            st.dead.remove(&ip);
        }
    }

    /// 诊断/测试用：该 host 当前被拉黑的 IP 数。
    pub fn dead_count(&self, host: &str) -> usize {
        let map = self.hosts.lock().unwrap();
        map.get(host)
            .map(|st| st.dead.keys().filter(|ip| st.is_dead(ip)).count())
            .unwrap_or(0)
    }
}

/// 包装系统解析的 resolver：解析结果经 [`IpHealth`] 过滤排序，返回全部候选地址，
/// 交给连接层在失败时自动回退到下一个 IP。
pub struct TrackingResolver {
    health: Arc<IpHealth>,
}

impl TrackingResolver {
    pub fn new(health: Arc<IpHealth>) -> Self {
        Self { health }
    }
}

impl Resolve for TrackingResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let host = name.as_str().to_string();
        let health = self.health.clone();
        Box::pin(async move {
            let ips: Vec<IpAddr> = match health.cached_addrs(&host) {
                Some(v) => v,
                None => {
                    let looked: Vec<SocketAddr> = tokio::net::lookup_host((host.as_str(), 0))
                        .await
                        .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { Box::new(e) })?
                        .collect();
                    let mut v: Vec<IpAddr> = Vec::with_capacity(looked.len());
                    for a in looked {
                        if !v.contains(&a.ip()) {
                            v.push(a.ip());
                        }
                    }
                    v
                }
            };
            let picked = health.pick(&host, ips);
            if picked.is_empty() {
                return Err(Box::new(io::Error::new(
                    io::ErrorKind::AddrNotAvailable,
                    format!("{host} 无可用的解析地址"),
                ))
                    as Box<dyn std::error::Error + Send + Sync>);
            }
            let addrs: Addrs = Box::new(picked.into_iter().map(|ip| SocketAddr::new(ip, 0)));
            Ok(addrs)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ip(s: &str) -> IpAddr {
        s.parse().unwrap()
    }

    #[test]
    fn returns_all_ips_in_cursor_rotation_order() {
        let h = IpHealth::new();
        let a = ip("1.1.1.1");
        let b = ip("2.2.2.2");
        let c = ip("3.3.3.3");
        assert_eq!(h.pick("h", vec![a, b, c]), vec![a, b, c]);
        assert_eq!(h.pick("h", vec![a, b, c]), vec![b, c, a]);
        assert_eq!(h.pick("h", vec![a, b, c]), vec![c, a, b]);
    }

    #[test]
    fn blacklisted_ips_are_ordered_after_live_ones() {
        let h = IpHealth::new();
        let a = ip("1.1.1.1");
        let b = ip("2.2.2.2");
        // 单候选时失败可精确拉黑 a
        assert_eq!(h.pick("h", vec![a]), vec![a]);
        assert!(h.mark_failure("h"));
        assert_eq!(h.dead_count("h"), 1);
        // 多候选时 a 排后，存活 b 在前
        assert_eq!(h.pick("h", vec![a, b]), vec![b, a]);
        assert_eq!(h.dead_count("h"), 1);
    }

    #[test]
    fn multi_candidate_failure_does_not_blindly_blacklist() {
        let h = IpHealth::new();
        let a = ip("1.1.1.1");
        let b = ip("2.2.2.2");
        assert_eq!(h.pick("h", vec![a, b]), vec![a, b]);
        assert!(
            !h.mark_failure("h"),
            "多候选失败无法归因到单个 IP，不应返回已按 IP 处理"
        );
        assert_eq!(h.dead_count("h"), 0);
    }

    #[test]
    fn only_single_candidate_failure_blacklists_ip() {
        let h = IpHealth::new();
        let a = ip("1.1.1.1");
        h.pick("h", vec![a]);
        assert!(h.mark_failure("h"));
        assert_eq!(h.dead_count("h"), 1);
        h.mark_ok("h", a);
        assert_eq!(h.dead_count("h"), 0);
    }

    #[test]
    fn all_ips_dead_self_heals_instead_of_blacklisting_host() {
        let h = IpHealth::new();
        let a = ip("1.1.1.1");
        let b = ip("2.2.2.2");
        h.pick("h", vec![a]);
        assert!(h.mark_failure("h"));
        h.pick("h", vec![b]);
        assert!(h.mark_failure("h"));
        assert_eq!(h.dead_count("h"), 2);
        // 全黑 → 清空并返回全部候选，不返回「域名不可用」
        let picked = h.pick("h", vec![a, b]);
        assert_eq!(picked.len(), 2);
        assert_eq!(h.dead_count("h"), 0);
    }

    #[test]
    fn unknown_host_failure_is_not_attributed() {
        let h = IpHealth::new();
        assert!(
            !h.mark_failure("never-resolved"),
            "没有解析记录时不应归因到 IP"
        );
    }
}
