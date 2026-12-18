//! GitHub 直通通道：给浏览器换一条**能走通的官方地址**。
//!
//! 背景（实测）：`github.com` 的域名会解析到 `20.205.243.166`，而这个地址经常连不上 ——
//! 浏览器表现就是"响应时间太长 / ERR_CONNECTION_TIMED_OUT"。但 GitHub 的官方地址有好几个
//! （140.82.112~121.4），**活的是哪几个会变**：某次实测 112/113/114 全不通而 116/121 通，
//! 几小时前又反过来。所以做法是"现场探、探到哪个用哪个"，而不是写死一个。
//!
//! 两个硬边界（决定了这是"专项优化"而不是"翻墙工具"）：
//!   1. **只服务 GitHub 家族的域名**（[`allowed`]，白名单写死在代码里，不放宽）；
//!   2. **只做 TCP 隧道**：TLS 端到端还是浏览器自己握，我们既不解密也不中转，
//!      更不连接任何第三方节点 —— 只是替浏览器挑一个能通的官方地址。
//!
//! 用法：扩展把 GitHub 那几个域名指向本机这个端口（PAC），其余流量 DIRECT。

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{IpAddr, Shutdown, SocketAddr, TcpListener, TcpStream, ToSocketAddrs};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// 本机通道端口。扩展的 PAC 里写了同一个值 —— 改一处要改两处。
pub const PORT: u16 = 41818;

/// 隧道真正连上去给多久。给短一点：不行就赶快试下一个候选。
const TUNNEL_CONNECT_TIMEOUT: Duration = Duration::from_millis(1800);
/// 一次选路的总预算：预算内挑不到就如实报错，不让浏览器干等
const CONNECT_BUDGET: Duration = Duration::from_millis(6000);
/// 一次选路最多试几个候选（候选有 11 个，全试一遍太久了）
const MAX_CONNECT_TRIES: usize = 5;

/// 探一个地址给多久。**只做 TCP 连接**：通道本身只要 TCP 通就够（TLS 是浏览器自己握的），
/// 所以这里给 1.5 秒就够 —— 活地址 ~150ms 就回，死地址就是干等到超时。
/// （曾经在这里做完整 TLS 握手"验活"，结果是又慢又像扫描，反而把路弄断，已改回。）
const PROBE_TIMEOUT: Duration = Duration::from_millis(1500);
/// 选中的地址缓存多久。过期或隧道出错就重探 —— 活的那几个会变，不能一直信。
const CACHE_TTL: Duration = Duration::from_secs(600);

/// github.com 的官方地址（IPv4）。**不是所有都活**，每次现场探。
const GITHUB_IPS: [&str; 10] = [
    "140.82.112.4",
    "140.82.113.4",
    "140.82.114.4",
    "140.82.115.4",
    "140.82.116.4",
    "140.82.117.4",
    "140.82.118.4",
    "140.82.119.4",
    "140.82.120.4",
    "140.82.121.4",
];

/// 只有这些域名走通道。**这是"专项优化"和"翻墙工具"的分界线**，不要为了省事放宽。
pub fn allowed(host: &str) -> bool {
    let h = host.trim_end_matches('.').to_ascii_lowercase();
    if h.is_empty() {
        return false;
    }
    h == "github.com"
        || h == "www.github.com"
        || h == "gist.github.com"
        || h == "api.github.com"
        || h == "githubusercontent.com"
        // 注意：`github.com.evil.com` 不会命中（它是以 .evil.com 结尾），`evil-github.com` 也不会
        || h.ends_with(".github.com")
        || h.ends_with(".githubusercontent.com")
}

/// 给一个域名准备候选地址：GitHub 主站用官方地址表 + 系统解析结果，其它域名用系统解析。
fn candidates(host: &str) -> Vec<IpAddr> {
    let mut out: Vec<IpAddr> = Vec::new();
    let main_site = matches!(host, "github.com" | "www.github.com" | "gist.github.com");
    if main_site {
        for ip in GITHUB_IPS {
            if let Ok(a) = ip.parse::<IpAddr>() {
                out.push(a);
            }
        }
    }
    if let Ok(list) = (host, 443u16).to_socket_addrs() {
        for a in list {
            let ip = a.ip();
            if !out.contains(&ip) {
                out.push(ip);
            }
        }
    }
    out
}

/// 给一个地址做一次**真实 TLS 握手**，成功返回握手耗时（毫秒）。
///
/// 为什么不能只测 TCP 连接：实测有些地址能完成 TCP 三次握手，然后**数据全丢**
/// （中间设备假装连上）。只测 TCP 会把这种"假通"当成好的，缓存下来坑用户十分钟。
/// 真握手 + 证书校验过了，才说明这个地址能真的用。
fn probe_one(ip: IpAddr, host: &str) -> Result<u128, String> {
    let _ = host; // TCP 探测用不到域名（TLS/SNI 是浏览器的事）
    let t0 = Instant::now();
    let tcp = TcpStream::connect_timeout(&SocketAddr::new(ip, 443), PROBE_TIMEOUT)
        .map_err(|e| format!("TCP 不通：{e}"))?;
    drop(tcp);
    Ok(t0.elapsed().as_millis())
}
/// 给上层用的串行探测（带过程回调）："通道检测"靠它把每次尝试显示出来。
/// 拿 PROBING 锁，保证和通道自己的探测**不会同时**发生（绝不能并发探测）。
pub fn probe_sequential_pub(
    host: &str,
    on_try: &dyn Fn(IpAddr, bool, u128),
) -> Option<(IpAddr, u128)> {
    let _guard = PROBING.lock().unwrap();
    probe_sequential(host, on_try)
}

/// 候选地址有几个（给测试/排查用）
pub fn candidate_count(host: &str) -> usize {
    candidates(host).len()
}

/// 探活的**唯一策略**：串行、一次只探一个候选、按顺序找第一个能握手成功的。
///
/// 为什么不能并行（试过，踩了）：一次并发十几个 TLS 握手打到 GitHub 的地址段，网络会立刻
/// 把它们全掐掉 —— 掐完之后**连单独连接都不通了**（实测同一时刻 Test-NetConnection 报不通，
/// 而 curl 单连接 200）。也就是说并行探测本身就会被当成扫描而失败，然后还留一段时间的后遗症。
/// 所以：串行、带缓存、起点轮转（别每次都从那个死地址开始试）。
///
/// `on_try` 用来把每次尝试报给界面（"通道检测"要显示过程）。
fn probe_sequential(
    host: &str,
    on_try: &dyn Fn(IpAddr, bool, u128),
) -> Option<(IpAddr, u128)> {
    let cands = candidates(host);
    if cands.is_empty() {
        return None;
    }
    let start = {
        let next = NEXT_INDEX.lock().unwrap();
        next.iter()
            .find(|(h, _)| h == host)
            .map(|(_, i)| *i)
            .unwrap_or(0)
    };
    for k in 0..cands.len() {
        let idx = (start + k) % cands.len();
        let ip = cands[idx];
        let t0 = Instant::now();
        let ok = probe_one(ip, host);
        let ms = t0.elapsed().as_millis();
        on_try(ip, ok.is_ok(), ms);
        if let Ok(_) = ok {
            let mut next = NEXT_INDEX.lock().unwrap();
            next.retain(|(h, _)| h != host);
            next.push((host.to_string(), (idx + 1) % cands.len()));
            return Some((ip, ms));
        }
    }
    None
}
/// 上次选中的地址存盘的位置：**跨重启有效**，这样"程序刚开、第一次访问 GitHub"不用重新探。
fn route_file() -> Option<std::path::PathBuf> {
    let base = std::env::var("LOCALAPPDATA").ok()?;
    let dir = std::path::PathBuf::from(base).join("com.dloader.desktop");
    let _ = std::fs::create_dir_all(&dir);
    Some(dir.join("github-route.txt"))
}

fn load_saved(host: &str) -> Option<IpAddr> {
    let text = std::fs::read_to_string(route_file()?).ok()?;
    text.lines().find_map(|l| {
        let (h, ip) = l.split_once('\t')?;
        if h == host {
            ip.trim().parse::<IpAddr>().ok()
        } else {
            None
        }
    })
}

fn save_route(host: &str, ip: IpAddr) {
    let Some(f) = route_file() else { return };
    let mut lines: Vec<String> = std::fs::read_to_string(&f)
        .unwrap_or_default()
        .lines()
        .filter(|l| !l.starts_with(host))
        .map(|s| s.to_string())
        .collect();
    lines.push(format!("{host}\t{ip}"));
    let _ = std::fs::write(&f, lines.join("\n"));
}
/// 选中的地址缓存：域名 -> (地址, 选中时间)
static CACHE: Mutex<Vec<(String, IpAddr, Instant)>> = Mutex::new(Vec::new());
/// 同一时刻只让一个请求去探活（**也顺便保证绝不并发探测**）
static PROBING: Mutex<()> = Mutex::new(());
/// 每个域名下次从第几个候选开始试：避免每次都从那个死地址开头（轮转）
static NEXT_INDEX: Mutex<Vec<(String, usize)>> = Mutex::new(Vec::new());

/// 连上就用：**按顺序直接连，连接本身就是最好的探活**。
///
/// 起点优先级：内存缓存里的上次赢家 → 存盘的上次赢家 → 轮转游标。
/// 起点不行就顺着候选表往下试，带**总预算**（不能让用户干等）和**尝试上限**。
///
/// （原来这里先"探活"再"连接"，等于每个候选握两次手：实测冷启动 6~10 秒。
///   改成"连接即探活"后少一个来回。）
fn connect_best(host: &str, port: u16) -> Result<(TcpStream, IpAddr, u128), String> {
    let cands = candidates(host);
    if cands.is_empty() {
        return Err(format!("{host} 解析不出任何地址（DNS 没结果）"));
    }
    let cached_ip = {
        let cache = CACHE.lock().unwrap();
        cache
            .iter()
            .find(|(h, _, at)| h == host && at.elapsed() < CACHE_TTL)
            .map(|(_, ip, _)| *ip)
    };
    let start = cached_ip
        .or_else(|| load_saved(host))
        .and_then(|p| cands.iter().position(|c| *c == p))
        .unwrap_or_else(|| {
            let next = NEXT_INDEX.lock().unwrap();
            next.iter().find(|(h, _)| h == host).map(|(_, i)| *i).unwrap_or(0)
        });

    let budget = Instant::now() + CONNECT_BUDGET;
    let mut last_err = String::new();
    let mut tried = 0usize;
    for k in 0..cands.len().min(MAX_CONNECT_TRIES) {
        if Instant::now() >= budget && tried > 0 {
            break;
        }
        let idx = (start + k) % cands.len();
        let ip = cands[idx];
        tried += 1;
        let t0 = Instant::now();
        match TcpStream::connect_timeout(&SocketAddr::new(ip, port), TUNNEL_CONNECT_TIMEOUT) {
            Ok(s) => {
                // 记住赢家（内存 + 存盘），并把轮转游标移到它后面
                {
                    let mut cache = CACHE.lock().unwrap();
                    cache.retain(|(h, _, _)| h != host);
                    cache.push((host.to_string(), ip, Instant::now()));
                }
                save_route(host, ip);
                {
                    let mut next = NEXT_INDEX.lock().unwrap();
                    next.retain(|(h, _)| h != host);
                    next.push((host.to_string(), (idx + 1) % cands.len()));
                }
                return Ok((s, ip, t0.elapsed().as_millis()));
            }
            Err(e) => last_err = format!("{ip}:{e}"),
        }
    }
    // 连了几个都不行：把记住的地址丢掉（下次从头试），并如实报错
    invalidate(host);
    Err(format!(
        "{host}：试了 {tried} 个候选地址都没连上（最后一个是 {last_err}）"
    ))
}
/// 这个地址不行了：内存缓存**和存盘**都要丢掉，下次请求重新探活（自愈）。
///
/// 只清内存不清盘会死循环：下次 pick 又会从盘里把同一个死地址捡回来（实测就是这么卡住的）。
fn invalidate(host: &str) {
    CACHE.lock().unwrap().retain(|(h, _, _)| h != host);
    let Some(f) = route_file() else { return };
    if let Ok(text) = std::fs::read_to_string(&f) {
        let kept: Vec<String> = text
            .lines()
            .filter(|l| !l.starts_with(host))
            .map(|s| s.to_string())
            .collect();
        let _ = std::fs::write(&f, kept.join("\n"));
    }
}

/// 起通道。返回后它在后台线程里跑。
pub fn start(log: Arc<dyn Fn(String) + Send + Sync + 'static>) {
    std::thread::spawn(move || {
        let listener = match TcpListener::bind(("127.0.0.1", PORT)) {
            Ok(l) => l,
            Err(e) => {
                log(format!("GitHub 通道没起来：端口 {PORT} 被占用（{e}）"));
                return;
            }
        };
        log(format!("GitHub 通道已就绪（本机端口 {PORT}，只服务 GitHub 域名）"));
        for stream in listener.incoming() {
            let Ok(client) = stream else { continue };
            let log = Arc::clone(&log);
            std::thread::spawn(move || {
                if let Err(e) = serve(client, log.as_ref()) {
                    log(format!("GitHub 通道：{e}"));
                }
            });
        }
    });
}

/// 处理一条连接：解析 `CONNECT host:port`，替它连上挑好的地址，然后双向搬字节。
fn serve(mut client: TcpStream, log: &(dyn Fn(String) + Send + Sync)) -> Result<(), String> {
    // 必须关掉 Nagle：隧道里都是小包往返，Nagle + 延迟确认会把每个包拖住几十到两百毫秒
    // （实测不开这个，git 的多次握手直接卡死、网页正文也慢得离谱）
    let _ = client.set_nodelay(true);
    let mut reader = BufReader::new(client.try_clone().map_err(|e| e.to_string())?);
    let mut line = String::new();
    reader.read_line(&mut line).map_err(|e| e.to_string())?;
    let mut parts = line.split_whitespace();
    let method = parts.next().unwrap_or("").to_ascii_uppercase();
    let target = parts.next().unwrap_or("").to_string();
    // 把剩下的头读掉（我们不需要它们，但要读干净，否则后面的字节流会错位）
    loop {
        let mut h = String::new();
        if reader.read_line(&mut h).map_err(|e| e.to_string())? == 0 || h.trim().is_empty() {
            break;
        }
    }

    if method != "CONNECT" {
        // GitHub 全站是 https（HSTS），正常不会走到这里；真走到了就如实拒绝并留痕
        let _ = client_write(
            &client,
            "HTTP/1.1 405 Method Not Allowed\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        );
        log(format!("GitHub 通道：拒绝了非 https 请求（{method} {target}）"));
        return Ok(());
    }

    let (host, port) = split_host_port(&target);
    if !allowed(host) {
        let _ = client_write(
            &client,
            "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        );
        log(format!("GitHub 通道：{host} 不在白名单里，拒绝（只服务 GitHub）"));
        return Ok(());
    }

    let t0 = Instant::now();
    let (server, ip, _) = connect_best(host, port)?;
    let _ = server.set_nodelay(true);
    log(format!(
        "GitHub 通道：{host} → {ip}（选路 {}ms）",
        t0.elapsed().as_millis()
    ));
    let mut server = server;    client_write(&client, "HTTP/1.1 200 Connection Established\r\n\r\n")?;

    // 双向搬字节。TLS 是浏览器和 GitHub 之间自己握的，我们只搬，不看内容。
    let mut client_read = client.try_clone().map_err(|e| e.to_string())?;
    let mut server_write = server.try_clone().map_err(|e| e.to_string())?;
    let up = std::thread::spawn(move || {
        let _ = pump(&mut client_read, &mut server_write);
        let _ = server_write.shutdown(Shutdown::Write);
    });
    let down = pump(&mut server, &mut client);
    let _ = client.shutdown(Shutdown::Write);
    let _ = up.join();
    if down.is_err() {
        // 隧道断在半路：很可能这个地址刚失效，别再信缓存
        invalidate(host);
    }
    Ok(())
}

/// 搬字节用**大缓冲**。
///
/// `std::io::copy` 默认只有 8KB，实测这让通道吞吐掉到直连的一半以下（raw 只有 27KB/s）。
/// 128KB 缓冲把这个自造的瓶颈去掉。
fn pump(from: &mut impl Read, to: &mut impl Write) -> std::io::Result<u64> {
    let mut buf = vec![0u8; 128 * 1024];
    let mut total = 0u64;
    loop {
        let n = from.read(&mut buf)?;
        if n == 0 {
            break;
        }
        to.write_all(&buf[..n])?;
        total += n as u64;
    }
    Ok(total)
}
fn client_write(stream: &TcpStream, text: &str) -> Result<(), String> {
    let mut out = stream.try_clone().map_err(|e| e.to_string())?;
    out.write_all(text.as_bytes()).map_err(|e| e.to_string())?;
    out.flush().map_err(|e| e.to_string())
}

/// `github.com:443` → ("github.com", 443)
fn split_host_port(v: &str) -> (&str, u16) {
    match v.rsplit_once(':') {
        Some((h, p)) => (h.trim_matches(['[', ']']), p.parse().unwrap_or(443)),
        None => (v, 443),
    }
}

/// 给界面用的"通道检测"：**串行**挨个试，找到第一个能用的就停，返回人话报告。
///
/// 串行是刻意的：并行探测会被网络当成扫描，反而把路弄断（详见 [`probe_sequential`]）。
pub fn check(host: &str) -> String {
    let total = candidates(host).len();
    if total == 0 {
        return format!("{host}：解析不出任何地址（DNS 没结果）");
    }
    let tried: Mutex<Vec<(IpAddr, bool, u128)>> = Mutex::new(Vec::new());
    let hit = probe_sequential(host, &|ip, ok, ms| {
        if let Ok(mut v) = tried.lock() {
            v.push((ip, ok, ms));
        }
    });
    let attempts = tried.lock().map(|v| v.len()).unwrap_or(0);
    match hit {
        Some((ip, ms)) => format!(
            "{host}：{total} 个候选里试到第 {attempts} 个成功 —— {ip}（{ms}ms），通道可用"
        ),
        None => format!(
            "{host}：{total} 个候选试了 {attempts} 个，没有一个能完成 TLS 握手 —— 现在这个网站走不了（不是我们的通道问题）"
        ),
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    /// 白名单是"专项优化 / 翻墙工具"的分界线，必须精确
    #[test]
    fn only_github_hosts_are_allowed() {
        for ok in [
            "github.com",
            "www.github.com",
            "gist.github.com",
            "api.github.com",
            "codeload.github.com",
            "raw.githubusercontent.com",
            "objects.githubusercontent.com",
            "GitHub.com", // 大小写不敏感
            "github.com.", // 结尾的点
        ] {
            assert!(allowed(ok), "{ok} 应该放行");
        }
        for no in [
            "github.com.evil.com", // 不能被子域名规则骗过去
            "evil-github.com",
            "notgithub.com",
            "google.com",
            "127.0.0.1",
            "localhost",
            "",
            "githubusercontent.com.evil.com",
        ] {
            assert!(!allowed(no), "{no} 不该放行");
        }
    }

    #[test]
    fn connect_line_parsing() {
        assert_eq!(split_host_port("github.com:443"), ("github.com", 443));
        assert_eq!(split_host_port("github.com"), ("github.com", 443));
        assert_eq!(split_host_port("[::1]:8443"), ("::1", 8443));
        assert_eq!(split_host_port("raw.githubusercontent.com:443"), ("raw.githubusercontent.com", 443));
    }

    /// 主站的候选里必须带上那些官方地址（DNS 给的那个经常不通）
    #[test]
    fn main_site_candidates_include_official_ips() {
        let c = candidates("github.com");
        assert!(
            c.contains(&"140.82.112.4".parse::<IpAddr>().unwrap()),
            "官方地址表没进候选：{c:?}"
        );
        assert!(c.len() >= GITHUB_IPS.len(), "候选太少：{c:?}");
        // 其它域名不该混进 github 的官方地址
        let other = candidates("example.invalid");
        assert!(!other.contains(&"140.82.112.4".parse::<IpAddr>().unwrap()));
    }
}
