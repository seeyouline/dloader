//! M1 端到端验收测试。
//!
//! 用 `std::net` 起一个支持 Range 的本地服务器（不引入测试框架依赖），
//! 覆盖：探测策略、多连接并发、无法分块时的降级、自适应加压、断点续传、陈旧存档、
//! UA 被拉黑时的回退、以及**候选来源挨个试**（自动选源）。

use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use dlengine::{
    no_events, Config, Engine, Event, EventFn, Outcome, Source, UA_CHROME, UA_FIREFOX, UA_HONEST,
};
use sha2::{Digest, Sha256};

#[derive(Clone, Copy, PartialEq)]
enum Mode {
    /// 正常支持 Range（206 + Content-Range）
    RangeOk,
    /// 无视 Range，永远返回 200 + 全量
    NoRange,
    /// **带 Range 就 403**（且不给 Content-Length），不带 Range 正常 200。
    /// 实测有这么一类服务器 —— 探测器必须能从中恢复（把大小问出来并退回单连接）。
    RangeBlocked,
    /// **按 UA 拉黑**：只放行 [`Obs::accepted_ua`] 里的 UA，其余一律 403。
    /// 实测清华镜像就是这类（按 Chrome 版本号拉黑），引擎必须换下一个 UA 重试。
    UaBlocked,
    /// 一律 404：模拟"这个来源没有这个文件"（第一个候选应该被跳过）
    NotFound,
    /// **一多开就拒连**：同一时刻只容忍 2 条连接，多出来的直接断开（不回应任何东西）。
    /// 复刻实测的 comfy.org：单连接能下，加压之后成批 10060/10054。
    ConnRefused,
    IgnoreRange,
    SmallerBody,
    BadRange,
    ChangedVersion,
    NoTag,
}

#[derive(Default)]
struct Obs {
    requests: Mutex<Vec<(u64, u64)>>,
    saw_1_1: AtomicUsize,
    saw_0_0: AtomicUsize,
    concurrent: AtomicUsize,
    max_concurrent: AtomicUsize,
    /// 服务器见到的所有 UA（按连接顺序），用来断言"确实按梯队换过"
    seen_ua: Mutex<Vec<String>>,
    /// `Mode::UaBlocked` 时放行的 UA 白名单
    accepted_ua: Mutex<Vec<String>>,
    /// 这段字节以内不掐速（模拟「开头很快、之后被掐」的真实服务器）
    free_bytes: AtomicUsize,
}

struct ConnGuard(Arc<Obs>);
impl Drop for ConnGuard {
    fn drop(&mut self) {
        self.0.concurrent.fetch_sub(1, Ordering::SeqCst);
    }
}

struct Srv {
    addr: String,
    obs: Arc<Obs>,
}

impl Srv {
    fn url(&self) -> String {
        format!("http://{}/big.bin", self.addr)
    }
}

fn spawn_server(payload: Vec<u8>, mode: Mode, throttle_ms: u64) -> Srv {
    spawn_server_full(payload, mode, throttle_ms, Vec::new())
}

/// `accepted` 只在 `Mode::UaBlocked` 下有意义：只有这些 UA 会被放行。
fn spawn_server_full(payload: Vec<u8>, mode: Mode, throttle_ms: u64, accepted: Vec<String>) -> Srv {
    spawn_server_burst(payload, mode, throttle_ms, accepted, 0)
}

/// `free_bytes`：这段字节以内不掐速。用来复刻「开头几秒很快、随后被掐速」的服务器
/// （实测 GitHub 的 release 文件就是这样：开头 4MB/s，十几秒后掉到 1.5MB/s）。
fn spawn_server_burst(
    payload: Vec<u8>,
    mode: Mode,
    throttle_ms: u64,
    accepted: Vec<String>,
    free_bytes: usize,
) -> Srv {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().unwrap().to_string();
    let obs = Arc::new(Obs::default());
    *obs.accepted_ua.lock().unwrap() = accepted;
    obs.free_bytes.store(free_bytes, Ordering::SeqCst);
    let o = Arc::clone(&obs);
    let data = Arc::new(payload);
    thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(stream) = stream else { continue };
            let o = Arc::clone(&o);
            let d = Arc::clone(&data);
            thread::spawn(move || handle(stream, d, mode, throttle_ms, o));
        }
    });
    Srv { addr, obs }
}

fn handle(
    mut stream: TcpStream,
    payload: Arc<Vec<u8>>,
    mode: Mode,
    throttle_ms: u64,
    obs: Arc<Obs>,
) {
    let cur = obs.concurrent.fetch_add(1, Ordering::SeqCst) + 1;
    obs.max_concurrent.fetch_max(cur, Ordering::SeqCst);
    let _g = ConnGuard(Arc::clone(&obs));

    // 复刻拒连的服务器：多出来的连接直接断掉，客户端只能看到"连不上"
    if mode == Mode::ConnRefused && cur > 2 {
        return;
    }

    let mut reader = BufReader::new(stream.try_clone().expect("clone"));
    let mut line = String::new();
    if reader.read_line(&mut line).unwrap_or(0) == 0 {
        return;
    }
    let mut range: Option<(u64, u64)> = None;
    let mut saw_range = false;
    let mut ua: Option<String> = None;
    loop {
        let mut h = String::new();
        if reader.read_line(&mut h).unwrap_or(0) == 0 {
            break;
        }
        let t = h.trim().to_string();
        if t.is_empty() {
            break;
        }
        let lower = t.to_ascii_lowercase();
        // 注意从原始行取值：UA 是大小写敏感的，用 lower 会让白名单永远对不上
        if lower.starts_with("user-agent:") {
            if let Some((_, v)) = t.split_once(':') {
                ua = Some(v.trim().to_string());
            }
        }
        if let Some(v) = lower.strip_prefix("range:") {
            if let Some(spec) = v.trim().strip_prefix("bytes=") {
                saw_range = true;
                let (a, b) = spec.split_once('-').unwrap_or(("", ""));
                let a = a.trim();
                let b = b.trim();
                if a == "1" && b == "1" {
                    obs.saw_1_1.fetch_add(1, Ordering::SeqCst);
                }
                if a == "0" && b == "0" {
                    obs.saw_0_0.fetch_add(1, Ordering::SeqCst);
                }
                let s: u64 = a.parse().unwrap_or(0);
                let total = payload.len() as u64;
                let e: u64 = if b.is_empty() {
                    total.saturating_sub(1)
                } else {
                    b.parse().unwrap_or(total.saturating_sub(1))
                };
                range = Some((s, e));
                if s != e {
                    obs.requests.lock().unwrap().push((s, e));
                }
            }
        }
    }

    obs.seen_ua
        .lock()
        .unwrap()
        .push(ua.clone().unwrap_or_default());

    // 复刻实测到的行为：带 Range 直接 403，而且不给 Content-Length
    if mode == Mode::RangeBlocked && saw_range {
        let head = "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
        let _ = stream.write_all(head.as_bytes());
        return;
    }

    // 复刻实测到的行为：按 UA 拉黑（清华镜像按 UA 版本号拦），换别的 UA 就能过
    if mode == Mode::UaBlocked {
        let ua = ua.unwrap_or_default();
        let accepted = obs.accepted_ua.lock().unwrap().clone();
        if !accepted.iter().any(|a| *a == ua) {
            let head = "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
            let _ = stream.write_all(head.as_bytes());
            return;
        }
    }

    // 这个来源没有这个文件
    if mode == Mode::NotFound {
        let head = "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
        let _ = stream.write_all(head.as_bytes());
        return;
    }

    let total = payload.len() as u64;
    let mut status = 200u16;
    let mut body: Vec<u8> = payload.to_vec();
    let mut body_start = 0usize; // 这段 body 在整份文件里的起始位置（决定它算不算「免费额度」）
    let mut content_range: Option<String> = None;
    if matches!(
        mode,
        Mode::RangeOk
            | Mode::UaBlocked
            | Mode::ConnRefused
            | Mode::BadRange
            | Mode::ChangedVersion
            | Mode::NoTag
    ) || (mode == Mode::IgnoreRange && range.is_some_and(|(a, b)| a == b))
    {
        if let Some((s, e)) = range {
            if s >= total {
                status = 416;
                body = Vec::new();
                content_range = Some(format!("bytes */{}", total));
            } else {
                let e = e.min(total - 1);
                status = 206;
                body_start = s as usize;
                body = payload[s as usize..=e as usize].to_vec();
                content_range = Some(format!("bytes {}-{}/{}", s, e, total));
            }
        }
    }

    if mode == Mode::SmallerBody && !saw_range {
        body.truncate(8192);
    }
    if mode == Mode::BadRange && range.is_some_and(|(a, b)| a != b) {
        content_range = Some(format!("bytes 0-1/{total}"));
    }
    let reason = match status {
        206 => "Partial Content",
        416 => "Range Not Satisfiable",
        _ => "OK",
    };
    let mut head = format!("HTTP/1.1 {} {}\r\n", status, reason);
    if mode != Mode::NoTag {
        let version = if mode == Mode::ChangedVersion && range.is_some_and(|(a, b)| a != b) {
            "v2"
        } else {
            "v1"
        };
        head.push_str(&format!("ETag: \"{version}\"\r\n"));
    }
    head.push_str(&format!("Content-Length: {}\r\n", body.len()));
    if let Some(cr) = &content_range {
        head.push_str(&format!("Content-Range: {}\r\n", cr));
    }
    if mode == Mode::RangeOk || mode == Mode::UaBlocked || mode == Mode::ConnRefused {
        head.push_str("Accept-Ranges: bytes\r\n");
    }
    head.push_str("Connection: close\r\n\r\n");

    if stream.write_all(head.as_bytes()).is_err() {
        return;
    }
    let free = obs.free_bytes.load(Ordering::SeqCst);
    let mut written = 0usize;
    for chunk in body.chunks(32 * 1024) {
        if stream.write_all(chunk).is_err() {
            return; // 客户端提前断开（探测阶段正常会发生）
        }
        written += chunk.len();
        // 「免费额度」之内不掐速：开头那一波快的就靠它复刻
        if throttle_ms > 0 && body_start + written > free {
            thread::sleep(Duration::from_millis(throttle_ms));
        }
    }
    let _ = stream.flush();
}

#[derive(Default)]
struct Rec {
    base: Mutex<f64>,
    max_speed: Mutex<f64>,
    max_active: AtomicUsize,
    logs: Mutex<Vec<String>>,
}

fn recorder() -> (Arc<Rec>, EventFn) {
    let rec = Arc::new(Rec::default());
    let r = Arc::clone(&rec);
    let f: EventFn = Arc::new(move |ev: Event| match ev {
        Event::Log(s) => r.logs.lock().unwrap().push(s),
        Event::Progress(st) => {
            if st.base_bps > 0.0 {
                *r.base.lock().unwrap() = st.base_bps;
            }
            let mut m = r.max_speed.lock().unwrap();
            if st.speed_bps > *m {
                *m = st.speed_bps;
            }
            r.max_active.fetch_max(st.max_active, Ordering::SeqCst);
        }
    });
    (rec, f)
}

fn patterned(len: usize) -> Vec<u8> {
    let pat: Vec<u8> = (0..251u32).map(|i| i as u8).collect();
    let mut v = Vec::with_capacity(len);
    while v.len() < len {
        let n = (len - v.len()).min(pat.len());
        v.extend_from_slice(&pat[..n]);
    }
    v
}

/// 每次跑测试先清掉**上一次**留下的临时产物。
///
/// 起因：测试失败（panic）时末尾的 `cleanup` 不会执行，而文件名带 PID，于是每失败一次就在
/// %TEMP% 里留下 24~48MB（实测攒到 240MB）。这里只在每个测试进程里扫一次，且只删本测试
/// 自己的命名前缀，避免误碰别的程序的临时文件。
fn sweep_stale_temp() {
    static ONCE: AtomicBool = AtomicBool::new(false);
    if ONCE.swap(true, Ordering::SeqCst) {
        return;
    }
    let Ok(rd) = std::fs::read_dir(std::env::temp_dir()) else {
        return;
    };
    for e in rd.flatten() {
        // 前缀放宽到 `dlengine_`：联网测试（https_live）留下的是 `dlengine_https_*`，
        // 它们平时几乎不跑，指望不上自己收尾 —— 跑一次离线测试顺手把它们也扫掉。
        if !e.file_name().to_string_lossy().starts_with("dlengine_") {
            continue;
        }
        let old = e
            .metadata()
            .and_then(|m| m.modified())
            .ok()
            .and_then(|t| t.elapsed().ok())
            .map(|d| d.as_secs() > 3600)
            .unwrap_or(false);
        if old {
            let _ = std::fs::remove_file(e.path());
        }
    }
}

fn tmp_path(name: &str) -> PathBuf {
    sweep_stale_temp();
    let mut p = std::env::temp_dir();
    p.push(format!("dlengine_test_{}_{}", std::process::id(), name));
    p
}

fn state_of(dest: &PathBuf) -> PathBuf {
    let mut p = dest.clone().into_os_string();
    p.push(".dshresume");
    PathBuf::from(p)
}

fn hash_of(p: &PathBuf) -> String {
    format!("{:x}", Sha256::digest(std::fs::read(p).expect("read file")))
}

fn sha_of(b: &[u8]) -> String {
    format!("{:x}", Sha256::digest(b))
}

fn cleanup(paths: &[PathBuf]) {
    for p in paths {
        let _ = std::fs::remove_file(p);
    }
}

fn base_cfg(url: String, dest: PathBuf) -> Config {
    let mut c = Config::new(url, dest);
    c.max_conn = 8;
    c.slow_bps = 1e12; // 一定走到加压分支
    c.probe_sec = 0.2;
    c.ramp_sample_sec = 0.5;
    c.ramp_step_sec = 2.0;
    c
}

/// 探测必须首选 `bytes=1-1`（0-0 分不清"支持 Range"与"忽略 Range 返回全量"）
#[test]
fn probe_uses_1_1_and_reports_size() {
    let payload = patterned(4096);
    let srv = spawn_server(payload.clone(), Mode::RangeOk, 0);
    let eng = Engine::new(Config::new(srv.url(), tmp_path("probe.bin")), no_events()).unwrap();
    let info = eng.probe().unwrap();

    assert_eq!(
        srv.obs.saw_1_1.load(Ordering::SeqCst),
        1,
        "没有用 bytes=1-1 探测"
    );
    assert!(info.supports_range, "应判定支持分块");
    assert_eq!(info.total, payload.len() as u64);
    assert_eq!(info.name, "big.bin");

    // run() 不该再探一次
    let before = srv.obs.saw_1_1.load(Ordering::SeqCst) + srv.obs.saw_0_0.load(Ordering::SeqCst);
    let out = eng.run().unwrap();
    let after = srv.obs.saw_1_1.load(Ordering::SeqCst) + srv.obs.saw_0_0.load(Ordering::SeqCst);
    assert_eq!(before, after, "run() 重复探测了");
    assert_eq!(out, Outcome::Completed);
    assert_eq!(hash_of(&eng.dest()), sha_of(&payload));
    cleanup(&[eng.dest()]);
}

/// 1 字节的文件：bytes=1-1 必然 416，总大小要从 `Content-Range: bytes */1` 里拿到
#[test]
fn probe_handles_416_and_downloads() {
    let payload = vec![0xABu8];
    let srv = spawn_server(payload.clone(), Mode::RangeOk, 0);
    let eng = Engine::new(Config::new(srv.url(), tmp_path("one.bin")), no_events()).unwrap();
    let info = eng.probe().unwrap();
    assert!(info.supports_range);
    assert_eq!(info.total, 1);
    assert_eq!(eng.run().unwrap(), Outcome::Completed);
    assert_eq!(std::fs::read(eng.dest()).unwrap(), payload);
    cleanup(&[eng.dest(), eng.state_path()]);
}

/// 界面层的真实调用顺序：**先探测拿真名 → 改目标路径 → 再 run**。
/// 这是 Tauri 后端唯一自己拼的逻辑，必须有测试兜住。
#[test]
fn probe_then_rename_dest_then_run() {
    let payload = patterned(2 * 1024 * 1024);
    let want = sha_of(&payload);
    let srv = spawn_server(payload.clone(), Mode::RangeOk, 1);

    let dir = tmp_path("renamed_dir");
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let placeholder = dir.join("download.bin");

    let mut cfg = base_cfg(srv.url(), placeholder.clone());
    cfg.max_conn = 4;
    let eng = Engine::new(cfg, no_events()).unwrap();

    // 1) 探测：拿到服务器给的真名
    let info = eng.probe().unwrap();
    assert_eq!(info.name, "big.bin");
    // 2) 探到真名之后换目标路径
    let real = dir.join(&info.name);
    eng.set_dest(real.clone());
    assert_eq!(eng.dest(), real);
    // 3) 跑
    assert_eq!(eng.run().unwrap(), Outcome::Completed);
    assert_eq!(hash_of(&real), want, "改名后的目标路径没拿到完整内容");
    assert!(!placeholder.exists(), "占位文件不该被创建");
    assert!(!eng.state_path().exists(), "下完了存档还留着");

    let _ = std::fs::remove_dir_all(&dir);
}

/// 服务器对带 Range 的请求直接 403（清华镜像 /ubuntu/ 的实测行为）：
/// 探测必须靠一次普通 GET 把大小问出来，然后老实单连接下载 —— 而不是报"大小未知"或失败。
#[test]
fn range_blocked_server_still_learns_size_and_downloads() {
    let payload = patterned(3 * 1024 * 1024);
    let srv = spawn_server(payload.clone(), Mode::RangeBlocked, 0);
    let eng = Engine::new(Config::new(srv.url(), tmp_path("blocked.bin")), no_events()).unwrap();

    let info = eng.probe().unwrap();
    assert!(!info.supports_range, "Range 被拒时应判定为不支持分块");
    assert_eq!(
        info.total,
        payload.len() as u64,
        "普通 GET 兜底没把文件大小问出来"
    );

    assert_eq!(eng.run().unwrap(), Outcome::Completed);
    assert_eq!(hash_of(&eng.dest()), sha_of(&payload), "降级下载的内容不对");
    cleanup(&[eng.dest(), eng.state_path()]);
}

/// 宽带上限测速：复用引擎指向本地服务器（相当于把三个"镜像"都指向同一个靶子），
/// 必须测出速率、并且把临时文件清干净。
#[test]
fn measure_line_works_and_cleans_up() {
    let payload = patterned(32 * 1024 * 1024);
    let srv = spawn_server(payload, Mode::RangeOk, 8); // 每条连接约 4MB/s

    let leftovers = || -> Vec<String> {
        std::fs::read_dir(std::env::temp_dir())
            .map(|it| {
                it.filter_map(|e| e.ok())
                    .map(|e| e.file_name().to_string_lossy().into_owned())
                    .filter(|n| n.starts_with("dsh_speedtest_"))
                    .collect()
            })
            .unwrap_or_default()
    };
    let before = leftovers();

    let urls = vec![srv.url(), srv.url(), srv.url()];
    let bps = dlengine::measure_line(&urls, 2.0, 4, 1.0, None, &|_: String| {}, &|_, _| {})
        .expect("测速失败");
    assert!(bps > 0.0, "没测出速率：{bps}");

    let after = leftovers();
    let leaked: Vec<String> = after.into_iter().filter(|n| !before.contains(n)).collect();
    assert!(leaked.is_empty(), "测速临时目录没清干净：{leaked:?}");
}

/// 服务器不给分块 → 老实单连接顺序下载，内容必须一致
#[test]
fn no_range_server_downloads_sequentially() {
    let payload = patterned(3 * 1024 * 1024);
    let srv = spawn_server(payload.clone(), Mode::NoRange, 0);
    let eng = Engine::new(Config::new(srv.url(), tmp_path("norange.bin")), no_events()).unwrap();
    let info = eng.probe().unwrap();
    assert!(!info.supports_range, "不该判定为支持分块");
    assert_eq!(eng.run().unwrap(), Outcome::Completed);
    assert_eq!(hash_of(&eng.dest()), sha_of(&payload));
    assert!(!eng.state_path().exists(), "不支持分块就不该留存档");
    cleanup(&[eng.dest()]);
}

/// 核心验收：多连接并发 + 内容一致 + 自适应加压确实提升了吞吐
#[test]
fn e2e_multi_connection_and_ramp() {
    let payload = patterned(48 * 1024 * 1024);
    let want = sha_of(&payload);
    let srv = spawn_server(payload, Mode::RangeOk, 10); // 32KB/10ms ≈ 3.2MB/s 每条连接

    let dest = tmp_path("multi.bin");
    let mut cfg = base_cfg(srv.url(), dest.clone());
    cfg.chunk_bytes = 3 << 20;

    let (rec, ev) = recorder();
    let eng = Engine::new(cfg, ev).unwrap();
    assert_eq!(eng.run().unwrap(), Outcome::Completed);

    assert_eq!(hash_of(&dest), want, "多连接并发写入错位");
    let max_active = rec.max_active.load(Ordering::SeqCst);
    assert!(
        max_active > 1,
        "并发没起来（峰值 {max_active}）；日志：{:#?}",
        rec.logs.lock().unwrap()
    );
    assert!(
        srv.obs.max_concurrent.load(Ordering::SeqCst) > 1,
        "服务端没看到并发连接"
    );

    let base = *rec.base.lock().unwrap();
    let best = *rec.max_speed.lock().unwrap();
    assert!(base > 0.0, "没测到单连接基线");
    assert!(
        best > base * 1.2,
        "加压没体现出来：基线 {base:.0} B/s，峰值 {best:.0} B/s；日志：{:#?}",
        rec.logs.lock().unwrap()
    );
    assert!(!eng.state_path().exists(), "下完了存档还留着");
    cleanup(&[dest]);
}

/// 断点续传：下到一半取消 → 存档在 → 续传后内容一致 → 存档被删
#[test]
fn e2e_resume_after_cancel() {
    let payload = patterned(24 * 1024 * 1024);
    let want = sha_of(&payload);
    let srv = spawn_server(payload, Mode::RangeOk, 4);

    let dest = tmp_path("resume.bin");
    let state = state_of(&dest);
    cleanup(&[dest.clone(), state.clone()]);

    let mut cfg = base_cfg(srv.url(), dest.clone());
    cfg.chunk_bytes = 2 << 20;
    let eng = Arc::new(Engine::new(cfg, no_events()).unwrap());
    let runner = {
        let e = Arc::clone(&eng);
        thread::spawn(move || e.run())
    };

    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        assert!(Instant::now() < deadline, "等不到下载进度");
        if eng.stats().done > 2 * 1024 * 1024 {
            break;
        }
        thread::sleep(Duration::from_millis(50));
    }
    eng.cancel();
    assert_eq!(runner.join().unwrap().unwrap(), Outcome::Cancelled);

    let mid = eng.stats().done;
    let total = eng.probe_info().total;
    assert!(
        mid > 0 && mid < total,
        "取消时的进度不像下到一半：{mid}/{total}"
    );
    assert!(state.exists(), "取消后没留下存档");
    let saved: serde_json::Value = serde_json::from_slice(&std::fs::read(&state).unwrap()).unwrap();
    let kept: u64 = saved["done"]
        .as_array()
        .unwrap()
        .iter()
        .map(|id| {
            let r = &saved["ranges"][id.as_u64().unwrap() as usize];
            r[1].as_u64().unwrap() - r[0].as_u64().unwrap() + 1
        })
        .sum();
    assert_eq!(kept, mid, "取消时已写入的前缀也应持久化");
    assert_eq!(
        std::fs::metadata(&dest).unwrap().len(),
        total,
        "预分配的大小不对"
    );

    let mut cfg2 = base_cfg(srv.url(), dest.clone());
    cfg2.chunk_bytes = 2 << 20;
    cfg2.resume = true;
    let (rec2, ev2) = recorder();
    let eng2 = Engine::new(cfg2, ev2).unwrap();
    assert_eq!(eng2.run().unwrap(), Outcome::Completed);
    assert!(
        rec2.logs
            .lock()
            .unwrap()
            .iter()
            .any(|s| s.contains("接上次继续")),
        "续传分支没走到：{:?}",
        rec2.logs.lock().unwrap()
    );
    assert_eq!(hash_of(&dest), want, "续传后内容不一致");
    assert!(!state.exists(), "下完了存档还留着");
    cleanup(&[dest, state]);
}

/// 取消之后，已经下好的部分**必须删得掉**（"取消并删除"按钮就靠这个）。
///
/// 这是 Windows 上最容易翻车的一点：只要还有一个线程/句柄占着文件，`remove_file` 就会报
/// "另一个程序正在使用此文件"。所以这条测试专测"取消并 join 之后，文件是不是真的能删"，
/// 而不是只测删除函数本身（那个在界面层另有单测）。
#[test]
fn cancelled_download_can_be_deleted() {
    let payload = patterned(8 * 1024 * 1024);
    let srv = spawn_server(payload, Mode::RangeOk, 4);

    let dest = tmp_path("cancel_del.bin");
    let state = state_of(&dest);
    cleanup(&[dest.clone(), state.clone()]);

    let mut cfg = base_cfg(srv.url(), dest.clone());
    cfg.chunk_bytes = 2 << 20;
    let eng = Arc::new(Engine::new(cfg, no_events()).unwrap());
    let runner = {
        let e = Arc::clone(&eng);
        thread::spawn(move || e.run())
    };

    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        assert!(Instant::now() < deadline, "等不到下载进度");
        if eng.stats().done > 1024 * 1024 {
            break;
        }
        thread::sleep(Duration::from_millis(50));
    }
    eng.cancel();
    assert_eq!(runner.join().unwrap().unwrap(), Outcome::Cancelled);
    assert!(
        state.exists(),
        "取消后应该有存档（这是「取消＝保留」的基础）"
    );

    // 到这里工作线程都已 join、run() 已返回 —— 界面层的"取消并删除"就是在这个时刻删的
    std::fs::remove_file(&dest).expect("已下载的部分删不掉：还有句柄占着文件？");
    std::fs::remove_file(&state).expect("续传存档删不掉");
    assert!(!dest.exists() && !state.exists());
}

/// 服务器「先给一波快的、随后掐速」时，必须**继续盯着并最终加压**。
///
/// 这条盯的是一个真实故障（用户实测抓到的）：GitHub 的 release 文件开头几秒 4MB/s，
/// 十几秒后被掐到 1.5MB/s。而引擎原来拿开头那一瞬做终审判决（达标就 return，永不加压），
/// 结果整次下载只有 1 条连接、界面显示「加速 0.4×」——产品的核心卖点直接失效。
///
/// 注意：**光有别的加压测试挡不住这个 bug**，因为它们都把阈值设成无穷大（必然加压）。
#[test]
fn throttled_after_burst_still_gets_ramped() {
    let payload = patterned(12 * 1024 * 1024);
    // 前 3MB 不掐速（模拟突发），之后每 32KB 睡 100ms ≈ 320KB/s，远低于阈值
    let srv = spawn_server_burst(
        payload.clone(),
        Mode::RangeOk,
        100,
        Vec::new(),
        3 * 1024 * 1024,
    );
    let mut cfg = base_cfg(srv.url(), tmp_path("burst.bin"));
    cfg.chunk_bytes = 2 << 20;
    cfg.slow_bps = 1.0 * 1024.0 * 1024.0; // 卡在「突发」与「掐速后」之间
    cfg.probe_sec = 0.2;
    cfg.ramp_sample_sec = 0.5;
    cfg.ramp_step_sec = 1.0;
    let (rec, ev) = recorder();
    let eng = Engine::new(cfg, ev).unwrap();

    assert_eq!(eng.run().unwrap(), Outcome::Completed);
    assert_eq!(
        hash_of(&eng.dest()),
        sha_of(&payload),
        "加压前后内容必须一致"
    );

    let logs = rec.logs.lock().unwrap().clone();
    assert!(
        logs.iter().any(|l| l.contains("继续盯着")),
        "开头达标时应该说清「会继续盯」，而不是一锤定音：{logs:?}"
    );
    assert!(
        logs.iter().any(|l| l.contains("开始加压")),
        "掉速之后必须开始加压（这就是原来失效的那一步）：{logs:?}"
    );
    assert!(
        srv.obs.max_concurrent.load(Ordering::SeqCst) > 1,
        "最终必须真的开了多条连接，否则等于没加速"
    );
    cleanup(&[eng.dest()]);
}

/// 复刻 comfy.org 的拒连（单连接能下，一多开就把多出来的连接断掉）。
///
/// 这条钉的是 v0.5.3 那次实测暴露的三件事：
/// 1. **要刹车**：失败攒够就打出"并发降为 1"，而不是继续加压再撞一轮；
/// 2. **不能判死**：并发高时连不上是服务器在拒新连接，不是这个源死了；
/// 3. **不能拖死整任务**：一块失败只重新排队，文件照样下完、哈希一致
///    （旧代码是"连续失败 6 次 → 取消整个下载"，210MB 下到 100% 也会被丢掉）。
#[test]
fn refused_extra_connections_brake_instead_of_killing_the_task() {
    // 64MB + 每 32KB 睡 3ms（≈10MB/s）：加压那几秒里必须还有大量分块没下，
    // 否则单连接会在放行更多连接之前就把文件吃完了（第一版就是这么测不出刹车的）。
    let payload = patterned(64 * 1024 * 1024);
    let srv = spawn_server(payload.clone(), Mode::ConnRefused, 3);
    let mut cfg = base_cfg(srv.url(), tmp_path("refuse.bin"));
    cfg.max_conn = 8;
    cfg.chunk_bytes = 1 << 20;
    // 本地服务器也永远"达不到阈值"，这样加压一定会启动（我们要测的就是加压之后的事）
    cfg.slow_bps = 100.0 * 1024.0 * 1024.0;
    cfg.probe_sec = 0.2;
    cfg.ramp_sample_sec = 0.3;
    cfg.ramp_step_sec = 0.6;
    let (rec, ev) = recorder();
    let eng = Engine::new(cfg, ev).unwrap();

    assert_eq!(eng.run().unwrap(), Outcome::Completed);
    assert_eq!(
        hash_of(&eng.dest()),
        sha_of(&payload),
        "拒连之后的内容必须仍然是对的"
    );

    let logs = rec.logs.lock().unwrap().clone();
    let brake_at = logs.iter().position(|l| l.contains("并发降为 1"));
    assert!(
        brake_at.is_some(),
        "服务器拒连时必须刹车，日志里没有：{logs:?}"
    );
    // 刹车之后**不许再放行连接** —— 这才是"不再加压"的可观察证据。
    // （不能断言"停止加压"那条日志：刹车时加压循环可能已经自己退出了。）
    let after = &logs[brake_at.unwrap()..];
    assert!(
        !after.iter().any(|l| l.contains("放行")),
        "刹车之后又放行了连接：{logs:?}"
    );
    // 降噪：失败只在每块的第一次报一条，不该刷成瀑布
    let retry_lines = logs.iter().filter(|l| l.contains("连不上，重试中")).count();
    assert!(
        retry_lines <= 8,
        "重试日志刷屏了（{retry_lines} 条）：{logs:?}"
    );

    cleanup(&[eng.dest()]);
}
/// A stale record must never authorize overwriting existing data.
#[test]
fn stale_state_is_rejected() {
    let payload = patterned(4 * 1024 * 1024);
    let want = sha_of(&payload);
    let srv = spawn_server(payload.clone(), Mode::RangeOk, 1);
    let dest = tmp_path("stale.bin");
    let state = state_of(&dest);
    cleanup(&[dest.clone(), state.clone()]);

    // 伪造一个对不上的存档：url 与 total 都不是这次的
    std::fs::write(&dest, vec![0u8; payload.len()]).unwrap();
    std::fs::write(
        &state,
        r#"{"url":"http://example.com/other","total":999,"ranges":[[0,998]],"done":[0]}"#,
    )
    .unwrap();

    let mut cfg = base_cfg(srv.url(), dest.clone());
    cfg.resume = true;
    cfg.max_conn = 4;
    let before = std::fs::read(&state).unwrap();
    let eng = Engine::new(cfg, no_events()).unwrap();
    assert!(eng.run().unwrap_err().contains("存档无法验证"));
    assert_eq!(std::fs::read(&state).unwrap(), before);
    assert_ne!(hash_of(&dest), want);
    assert_eq!(std::fs::read(&dest).unwrap(), vec![0u8; payload.len()]);
    assert!(state.exists());
    cleanup(&[dest, state]);
}

/// 站点按 UA 拉黑时，必须自动换下一个 UA 并照样把文件下完。
///
/// 这是真事：清华镜像按 UA 版本号拉黑（我们原来写死的 `Chrome/122` 就在名单里），
/// 表现是探测和下载全都 403 —— 用户只会看到"服务器拒绝"，却不知道该改什么。
#[test]
fn ua_ladder_recovers_from_ua_blacklist() {
    let payload = patterned(512 * 1024);
    let srv = spawn_server_full(
        payload.clone(),
        Mode::UaBlocked,
        0,
        vec![UA_FIREFOX.to_string()],
    );
    let cfg = base_cfg(srv.url(), tmp_path("ualadder.bin"));
    let (rec, ev) = recorder();
    let eng = Engine::new(cfg, ev).unwrap();

    let info = eng.probe().expect("换 UA 之后应该探测成功");
    assert!(info.supports_range, "换 UA 后应恢复正常的分块能力");
    assert_eq!(info.total, payload.len() as u64);
    assert_eq!(eng.run().unwrap(), Outcome::Completed);
    assert_eq!(
        hash_of(&eng.dest()),
        sha_of(&payload),
        "换 UA 后内容仍须一致"
    );

    let seen = srv.obs.seen_ua.lock().unwrap().clone();
    assert_eq!(
        seen.first().map(String::as_str),
        Some(UA_CHROME),
        "必须先试首选 UA：{seen:?}"
    );
    assert!(
        seen.iter().any(|u| u == UA_FIREFOX),
        "被拒后应该换到第二候选：{seen:?}"
    );
    assert!(
        !seen.iter().any(|u| u == UA_HONEST),
        "第二候选就通了，不该再试第三个：{seen:?}"
    );
    let logs = rec.logs.lock().unwrap().clone();
    assert!(
        logs.iter().any(|l| l.contains("换下一个 User-Agent")),
        "换 UA 这件事必须告诉用户，不能悄悄发生：{logs:?}"
    );
    cleanup(&[eng.dest()]);
}

/// 用户显式指定了 UA 就只用它：被拒要如实报错，不能偷偷换成别的（否则用户会以为设置生效了）
#[test]
fn explicit_ua_is_not_silently_replaced() {
    let srv = spawn_server_full(
        patterned(4096),
        Mode::UaBlocked,
        0,
        vec![UA_FIREFOX.to_string()],
    );
    let mut cfg = base_cfg(srv.url(), tmp_path("uapin.bin"));
    cfg.ua = Some(UA_CHROME.to_string());
    let eng = Engine::new(cfg, no_events()).unwrap();

    let err = eng.probe().expect_err("用户指定的 UA 被拒，就该失败");
    assert!(err.contains("User-Agent"), "错误信息要指向 UA：{err}");
    let seen = srv.obs.seen_ua.lock().unwrap().clone();
    assert!(!seen.is_empty(), "至少发过一次请求");
    assert!(
        seen.iter().all(|u| u == UA_CHROME),
        "指定了 UA 还去试别的：{seen:?}"
    );
}

/// 所有候选都被拒时，错误信息要能让用户知道下一步做什么
#[test]
fn all_ua_rejected_gives_actionable_error() {
    let srv = spawn_server_full(patterned(4096), Mode::UaBlocked, 0, Vec::new());
    let eng = Engine::new(base_cfg(srv.url(), tmp_path("uafail.bin")), no_events()).unwrap();
    let err = eng.probe().expect_err("全被拒就该失败");
    assert!(err.contains("所有候选"), "错误信息不够具体：{err}");
    assert!(err.contains("手动指定"), "要告诉用户下一步怎么做：{err}");
    let seen = srv.obs.seen_ua.lock().unwrap().clone();
    for cand in [UA_CHROME, UA_FIREFOX, UA_HONEST] {
        assert!(
            seen.iter().any(|u| u == cand),
            "梯队里的每个候选都该被试过（缺 {cand}）：{seen:?}"
        );
    }
}

/// 自动选源：第一个来源连不上（死端口）→ 自动换到第二个，照样把文件下完。
///
/// 这就是 `github.com` 时通时不通时我们要的行为：不赌运气，死了就换下一个。
#[test]
fn dead_source_falls_back_to_the_next_one() {
    let payload = patterned(256 * 1024);
    let srv = spawn_server(payload.clone(), Mode::RangeOk, 0);
    let dead = "http://127.0.0.1:1/nope.bin"; // 端口 1 必然连不上（即刻失败，不会等超时）
    let mut cfg = base_cfg(dead.to_string(), tmp_path("fallback.bin"));
    cfg.sources = vec![
        Source {
            label: "死掉的来源".into(),
            url: dead.to_string(),
        },
        Source {
            label: "本地可用来源".into(),
            url: srv.url(),
        },
    ];
    let (rec, ev) = recorder();
    let eng = Engine::new(cfg, ev).unwrap();

    let info = eng.probe().expect("应该自动换源后成功");
    assert_eq!(info.total, payload.len() as u64);
    assert_eq!(eng.run().unwrap(), Outcome::Completed);
    assert_eq!(hash_of(&eng.dest()), sha_of(&payload), "换源后内容须一致");

    let logs = rec.logs.lock().unwrap().clone();
    assert!(
        logs.iter().any(|l| l.contains("已自动换源")),
        "换源这件事必须告诉用户：{logs:?}"
    );
    assert!(
        logs.iter().any(|l| l.contains("连不上")),
        "被跳过的来源也要留痕：{logs:?}"
    );
    // 这次下载"不顺利"（有来源被判死），所以下完必须自动校验一遍，
    // 并把算出来的 SHA-256 打出来 —— 用户能拿去和官网比对。
    let want = sha_of(&payload);
    assert!(
        logs.iter().any(|l| l.contains("开始校验")),
        "出现过异常的下载，下完应该自动校验：{logs:?}"
    );
    assert!(
        logs.iter()
            .any(|l| l.contains("校验完成") && l.contains(&want)),
        "校验结果里要给出和内容一致的 SHA-256（期望 {want}）：{logs:?}"
    );
    cleanup(&[eng.dest()]);
}

/// 顺顺利利下完（没有任何重试/换源）**不该**再读一遍文件做校验 —— 那是白耗一次磁盘 IO。
#[test]
fn clean_download_is_not_re_verified() {
    let payload = patterned(256 * 1024);
    let srv = spawn_server(payload.clone(), Mode::RangeOk, 0);
    let cfg = base_cfg(srv.url(), tmp_path("clean.bin"));
    let (rec, ev) = recorder();
    let eng = Engine::new(cfg, ev).unwrap();

    assert_eq!(eng.run().unwrap(), Outcome::Completed);
    assert_eq!(hash_of(&eng.dest()), sha_of(&payload));
    let logs = rec.logs.lock().unwrap().clone();
    assert!(
        !logs.iter().any(|l| l.contains("开始校验")),
        "顺利下完不该再校验：{logs:?}"
    );
    cleanup(&[eng.dest()]);
}

/// 第一个来源返回 404（文件不在那儿）→ 也要换下一个，而不是直接判死
#[test]
fn source_returning_404_falls_back() {
    let payload = patterned(128 * 1024);
    let srv = spawn_server(payload.clone(), Mode::RangeOk, 0);
    let srv404 = spawn_server(payload.clone(), Mode::NotFound, 0);
    let mut cfg = base_cfg(srv404.url(), tmp_path("fallback404.bin"));
    cfg.sources = vec![
        Source {
            label: "缺文件的来源".into(),
            url: srv404.url(),
        },
        Source {
            label: "有文件的来源".into(),
            url: srv.url(),
        },
    ];
    let (rec, ev) = recorder();
    let eng = Engine::new(cfg, ev).unwrap();
    assert_eq!(eng.probe().unwrap().total, payload.len() as u64);
    assert_eq!(eng.run().unwrap(), Outcome::Completed);
    assert_eq!(hash_of(&eng.dest()), sha_of(&payload));
    let logs = rec.logs.lock().unwrap().clone();
    assert!(
        logs.iter().any(|l| l.contains("拿不到这个文件")),
        "404 的来源要说明原因：{logs:?}"
    );
    cleanup(&[eng.dest()]);
}

/// 全部来源都死：错误信息要说清"所有来源都试过了"，而不是含糊的连不上
#[test]
fn all_sources_dead_gives_clear_error() {
    let mut cfg = base_cfg(
        "http://127.0.0.1:1/a.bin".to_string(),
        tmp_path("alldead.bin"),
    );
    cfg.sources = vec![
        Source {
            label: "来源一".into(),
            url: "http://127.0.0.1:1/a.bin".into(),
        },
        Source {
            label: "来源二".into(),
            url: "http://127.0.0.1:2/b.bin".into(),
        },
    ];
    let (rec, ev) = recorder();
    let eng = Engine::new(cfg, ev).unwrap();
    let err = eng.probe().expect_err("全死就该失败");
    assert!(err.contains("所有来源都试过了"), "错误信息不够清楚：{err}");
    let logs = rec.logs.lock().unwrap().clone();
    assert!(
        logs.iter().filter(|l| l.contains("连不上")).count() >= 2,
        "每个被跳过的来源都该留痕：{logs:?}"
    );
}
fn case_engine(mode: Mode, label: &str) -> (Engine, PathBuf) {
    let srv = spawn_server(patterned(1048576), mode, 0);
    let dir = std::env::temp_dir().join(format!("{}-{label}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let mut cfg = base_cfg(srv.url(), dir.join("unused"));
    cfg.resume = true;
    let e = Engine::new(cfg, no_events()).unwrap();
    e.probe().unwrap();
    let dest = e.prepare_output(&dir, "result.bin").unwrap();
    (e, dest)
}
#[test]
fn invalid_responses_do_not_publish() {
    for (mode, label) in [
        (Mode::IgnoreRange, "ignore"),
        (Mode::SmallerBody, "short"),
        (Mode::BadRange, "wrong"),
        (Mode::ChangedVersion, "changed"),
    ] {
        let (e, d) = case_engine(mode, label);
        assert!(e.run_to(&d).is_err(), "{label}");
        assert!(!d.exists());
    }
}
#[test]
fn cancellation_preserves_prior_state() {
    let (e, d) = case_engine(Mode::RangeOk, "cancelbefore");
    std::fs::write(e.dest(), b"keep").unwrap();
    std::fs::write(e.state_path(), b"saved").unwrap();
    e.cancel();
    assert_eq!(e.run_to(&d).unwrap(), Outcome::Cancelled);
    assert_eq!(std::fs::read(e.state_path()).unwrap(), b"saved");
    assert_eq!(std::fs::read(e.dest()).unwrap(), b"keep");
    assert!(!e.owns_partial());
}
#[test]
fn publication_never_replaces_existing_file() {
    let (e, d) = case_engine(Mode::RangeOk, "late");
    std::fs::write(&d, b"keep").unwrap();
    assert!(e.run_to(&d).is_err());
    assert_eq!(std::fs::read(d).unwrap(), b"keep");
    assert_eq!(std::fs::read(e.dest()).unwrap(), patterned(1048576));
}
#[test]
fn completed_staging_becomes_final() {
    let (e, d) = case_engine(Mode::NoTag, "publish");
    assert_eq!(e.run_to(&d).unwrap(), Outcome::Completed);
    assert!(!e.dest().exists() && !e.state_path().exists());
    assert_eq!(std::fs::read(d).unwrap(), patterned(1048576));
}
#[test]
fn rejects_unverified_local_blocks() {
    let srv = spawn_server(patterned(1048576), Mode::RangeOk, 0);
    let d = tmp_path("local-change.bin");
    let mut cfg = base_cfg(srv.url(), d.clone());
    cfg.resume = true;
    let e = Engine::new(cfg, no_events()).unwrap();
    let old = vec![255u8; 1048576];
    std::fs::write(&d, &old).unwrap();
    let state = serde_json::json!({"url":srv.url(),"total":1048576,"ranges":[[0,524287],[524288,1048575]],"done":[0],"etag":"\"v1\"","hashes":{"0":sha_of(&patterned(524288))}});
    std::fs::write(e.state_path(), state.to_string()).unwrap();
    assert!(e.run().is_err());
    assert!(!e.can_resume(), "校验失败的分块不能提示可续传");
    assert_eq!(std::fs::read(d).unwrap(), old);
    assert!(e.state_path().exists());
}
#[test]
fn small_default_does_not_wait_for_probe_window() {
    let srv = spawn_server(patterned(65536), Mode::RangeOk, 0);
    let d = tmp_path("fast.bin");
    let e = Engine::new(Config::new(srv.url(), d.clone()), no_events()).unwrap();
    e.probe().unwrap();
    let t = Instant::now();
    assert_eq!(e.run().unwrap(), Outcome::Completed);
    println!("small download {:?}", t.elapsed());
    assert!(t.elapsed() < Duration::from_secs(3));
    assert_eq!(std::fs::read(d).unwrap(), patterned(65536));
}

#[test]
fn verified_staging_resume_publishes_without_touching_legacy() {
    let data = patterned(1048576);
    let srv = spawn_server(data.clone(), Mode::RangeOk, 0);
    let dir = std::env::temp_dir().join(format!("staged-resume-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let old = dir.join("a.bin");
    std::fs::write(&old, b"legacy").unwrap();
    std::fs::write(state_of(&old), b"old").unwrap();
    let part = dir.join("a(1).bin.dshpart");
    let mut half = data.clone();
    half[524288..].fill(0);
    std::fs::write(&part, half).unwrap();
    let saved = serde_json::json!({"url":srv.url(),"total":1048576,"ranges":[[0,524287],[524288,1048575]],"done":[0],"etag":"\"v1\"","hashes":{"0":sha_of(&data[..524288])}});
    std::fs::write(state_of(&part), saved.to_string()).unwrap();
    let mut cfg = base_cfg(srv.url(), dir.join("unused"));
    cfg.resume = true;
    let (rec, ev) = recorder();
    let e = Engine::new(cfg, ev).unwrap();
    e.probe().unwrap();
    let dest = e.prepare_output(&dir, "a.bin").unwrap();
    assert_eq!(e.dest(), part);
    assert_eq!(e.run_to(&dest).unwrap(), Outcome::Completed);
    assert!(rec
        .logs
        .lock()
        .unwrap()
        .iter()
        .any(|s| s.contains("接上次继续")));
    assert_eq!(std::fs::read(dest).unwrap(), data);
    assert_eq!(std::fs::read(&old).unwrap(), b"legacy");
    assert_eq!(std::fs::read(state_of(&old)).unwrap(), b"old");
    assert!(!part.exists() && !state_of(&part).exists());
}

#[test]
fn default_ramp_uses_parallel_ranges_before_a_medium_download_finishes() {
    let payload = patterned(6 * 1024 * 1024);
    let srv = spawn_server(payload.clone(), Mode::RangeOk, 25);
    let dest = tmp_path("default-ramp.bin");
    let eng = Engine::new(Config::new(srv.url(), dest.clone()), no_events()).unwrap();
    assert_eq!(eng.run().unwrap(), Outcome::Completed);
    assert_eq!(hash_of(&dest), sha_of(&payload));
    assert!(eng.stats().max_active > 1);
    cleanup(&[dest]);
}

#[test]
fn repair_preserves_original_and_only_requests_bad_ranges() {
    let data = patterned(1048576);
    let srv = spawn_server(data.clone(), Mode::RangeOk, 0);
    for mode in ["corrupt", "short", "interrupted"] {
        let dir = tmp_path(mode);
        std::fs::create_dir(&dir).unwrap();
        let part = dir.join("a.bin.dshpart");
        let mut broken = data.clone();
        if mode == "short" {
            broken.truncate(650000);
        } else {
            broken[600000] ^= 1;
        }
        let saved=serde_json::json!({"url":srv.url(),"total":1048576,"ranges":[[0,524287],[524288,1048575]],"done":[0,1],"etag":"\"v1\"","hashes":{"0":sha_of(&data[..524288]),"1":sha_of(&data[524288..])}}).to_string();
        std::fs::write(&part, &broken).unwrap();
        std::fs::write(state_of(&part), &saved).unwrap();
        if mode == "interrupted" {
            let repair = dir.join("a.bin.dshpart.repair");
            std::fs::write(&repair, &data).unwrap();
            std::fs::write(state_of(&repair), &saved).unwrap();
        }
        let mut cfg = Config::new(srv.url(), dir.join("unused"));
        cfg.resume = true;
        let e = Engine::new(cfg, no_events()).unwrap();
        e.probe().unwrap();
        let dest = e.prepare_output(&dir, "a.bin").unwrap();
        srv.obs.requests.lock().unwrap().clear();
        assert_eq!(e.run_to(&dest).unwrap(), Outcome::Completed);
        let expected = if mode == "interrupted" {
            vec![]
        } else {
            vec![(524288, 1048575)]
        };
        assert_eq!(*srv.obs.requests.lock().unwrap(), expected);
        assert!(e.checked_bytes() >= 1048576);
        assert_eq!(std::fs::read(dest).unwrap(), data);
        assert_eq!(std::fs::read(part.clone()).unwrap(), broken);
        assert_eq!(std::fs::read_to_string(state_of(&part)).unwrap(), saved);
    }
}
