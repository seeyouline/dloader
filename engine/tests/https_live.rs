//! 联网测试：验证 **HTTPS 真的能用**（TLS 后端配好了）。
//!
//! 默认被 `#[ignore]` 跳过（离线/CI 不该依赖外网）。显式跑：
//!   cargo test --test https_live -- --ignored --nocapture
//! 或在项目根用：`下载器\build.cmd livetest`
//!
//! 为什么必须有这个文件：
//!   ureq 2.x 的 `native-tls` feature 只是一个适配器，**不会自动成为默认后端**。
//!   只在 Cargo.toml 里开 feature、却忘了在 `AgentBuilder` 上传连接器时，任何 https
//!   请求都会在**运行时**失败（`no TLS backend is configured`）。而其它测试全走本地
//!   HTTP，永远碰不到这条路径 —— 这个坑就是这么漏出去的（用户点了一次才暴露）。

use dlengine::{no_events, Config, Engine, Outcome};

/// 删掉产物**和续传存档**。
///
/// 只删产物是不够的：测试被中断（超时/手动掐）时 `run()` 还没走到收尾，存档会留在
/// %TEMP% 里。离线测试那边有统一的清扫，这里自己收干净。
fn rm_outputs(dest: &std::path::Path) {
    let _ = std::fs::remove_file(dest);
    let mut s = dest.as_os_str().to_os_string();
    s.push(".dshresume");
    let _ = std::fs::remove_file(std::path::PathBuf::from(s));
}

/// npmmirror 的 CDN 上一个 2MB 左右的静态文件：HTTPS、支持 Range、不挑 UA。
const URL: &str = "https://registry.npmmirror.com/vue";

/// 清华镜像上的小文件（约 300KB）。**这个靶子必不可少**：它按 UA 版本号拉黑名单，
/// 我们原来写死的 `Chrome/122` 就在名单里 —— 也就是说不带 UA 梯队时，这条测试会失败。
/// 它盯的正是"真实用户下 Ubuntu 镜像会 403"这个故障。
const TUNA_URL: &str = "https://mirrors.tuna.tsinghua.edu.cn/ubuntu/dists/noble/Release";

/// 联网测试跑在一条**时通时不通**的链路上（实测 github.com / raw 会随机超时）。
///
/// 所以允许重试：真功能坏了会连着失败，而链路抖动只影响一两次。没有这层重试，测试就会
/// 随机变红，让人分不清"代码坏了"还是"网抖了"——那比没有测试更糟。
fn retry<T>(times: usize, label: &str, mut f: impl FnMut() -> Result<T, String>) -> T {
    let mut last = String::new();
    for i in 1..=times {
        match f() {
            Ok(v) => return v,
            Err(e) => {
                println!("   {label}: 第 {i}/{times} 次没成 —— {e}");
                last = e;
                std::thread::sleep(std::time::Duration::from_secs(2));
            }
        }
    }
    panic!("{label}: 连续 {times} 次失败（像是真坏了，不是网络抖动）：{last}");
}

/// 走一遍完整流程：探测 → 下载 → 返回产物字节数。失败用 `Err` 带出来，便于重试。
fn try_download(url: &str, dest: &std::path::Path, auto_source: bool) -> Result<u64, String> {
    let mut cfg = Config::new(url, dest.to_path_buf());
    if auto_source {
        cfg.sources = dlengine::candidates(url);
    }
    let eng = Engine::new(cfg, no_events())?;
    let info = eng.probe()?;
    if info.total == 0 {
        return Err("没拿到文件大小".to_string());
    }
    eng.run()?;
    std::fs::metadata(dest)
        .map(|m| m.len())
        .map_err(|e| format!("产物不存在：{e}"))
}

#[test]
#[ignore = "需要联网；用 --ignored 显式运行"]
fn https_probe_and_download() {
    let mut dest = std::env::temp_dir();
    dest.push(format!("dlengine_https_{}.txt", std::process::id()));
    rm_outputs(&dest);

    let eng = Engine::new(Config::new(URL, dest.clone()), no_events()).expect("建引擎失败");

    // 探测就足以证明 TLS 通了（这是一次真实的 HTTPS 请求）
    let info = eng
        .probe()
        .expect("HTTPS 探测失败 —— TLS 后端没配好？（engine.rs 里的 tls_connector）");
    assert!(info.total > 0, "没拿到大小：{info:?}");
    assert!(info.supports_range, "镜像应支持 Range");
    println!("HTTPS 探测通过：{} 字节，支持 Range", info.total);

    let out = eng.run().expect("HTTPS 下载失败");
    assert_eq!(out, Outcome::Completed);

    let n = std::fs::metadata(&dest).expect("下载产物不存在").len();
    assert_eq!(n, info.total, "下下来的大小和探测到的不一致");
    assert!(!eng.state_path().exists(), "下完存档应被删除");
    println!("HTTPS 下载通过：{n} 字节");

    rm_outputs(&dest);
}

/// 按 UA 版本号拉黑的真实站点：自动模式下必须自己换 UA 把文件下完。
///
/// 这条测试的价值在于**它会因为"UA 版本号写死且被拉黑"而失败**（实测清华只放行
/// 137~141 / 150 / 153）。不是理论风险：我们发过的 v0.2.0 就是拿被拉黑的 Chrome/122 当默认 UA，
/// 用户下 Ubuntu 镜像只会看到"服务器拒绝"。
#[test]
#[ignore = "需要联网；用 --ignored 显式运行"]
fn tuna_recovers_from_ua_blacklist() {
    let mut dest = std::env::temp_dir();
    dest.push(format!("dlengine_tuna_{}.txt", std::process::id()));
    rm_outputs(&dest);

    let eng = Engine::new(Config::new(TUNA_URL, dest.clone()), no_events()).expect("建引擎失败");
    let info = eng
        .probe()
        .expect("清华镜像探测失败 —— UA 梯队没起作用？（engine.rs 里的 UA_LADDER）");
    assert!(info.total > 0, "没拿到大小：{info:?}");
    println!("清华镜像探测通过：{} 字节（自动模式下由梯队选定的 UA）", info.total);

    let out = eng.run().expect("清华镜像下载失败");
    assert_eq!(out, Outcome::Completed);
    let n = std::fs::metadata(&dest).expect("下载产物不存在").len();
    assert_eq!(n, info.total);
    println!("清华镜像下载通过：{n} 字节");

    rm_outputs(&dest);
}

/// GitHub 网页上"复制链接"得到的 blob 地址：自动选源要把它换成官方 raw 后端的**真文件**，
/// 而不是把网页本身当文件下回来。
#[test]
#[ignore = "需要联网；用 --ignored 显式运行"]
fn github_blob_link_becomes_the_real_file() {
    let url = "https://github.com/vuejs/core/blob/main/package.json";
    let mut dest = std::env::temp_dir();
    dest.push(format!("dlengine_ghblob_{}.json", std::process::id()));
    rm_outputs(&dest);
    assert!(
        dlengine::candidates(url).len() > 1,
        "GitHub 链接应该展开出多个候选"
    );

    let n = retry(3, "GitHub blob 链接", || {
        try_download(url, &dest, true)?
            .gt(&0)
            .then_some(())
            .ok_or_else(|| "下回来 0 字节".to_string())?;
        // 关键断言：拿到的必须是**真文件**，不是那个网页
        let text = std::fs::read_to_string(&dest).map_err(|e| e.to_string())?;
        if !text.trim_start().starts_with('{') {
            return Err(format!(
                "下回来的不是 JSON 文件，而是网页？前 80 字：{}",
                text.chars().take(80).collect::<String>()
            ));
        }
        Ok(text.len())
    });
    println!("GitHub blob 链接 → 真文件 通过：{n} 字节");
    rm_outputs(&dest);
}

/// GitHub Release 文件：原站（github.com）实测经常连不上，自动选源必须自己换到镜像把文件拿下。
///
/// 这是"提速"里最关键的一条 —— 它证明用户粘一个 GitHub Release 链接**不再靠运气**。
#[test]
#[ignore = "需要联网；用 --ignored 显式运行"]
fn github_release_asset_survives_dead_origin() {
    // 小的真实资产（校验和文本，几百字节），避免测试里拉几十 MB
    let url = "https://github.com/cli/cli/releases/download/v2.40.0/gh_2.40.0_checksums.txt";
    let mut dest = std::env::temp_dir();
    dest.push(format!("dlengine_ghrel_{}.txt", std::process::id()));
    rm_outputs(&dest);

    assert_eq!(dlengine::candidates(url).len(), 4, "应该是 原站 + 三个镜像");

    // 把日志抓出来打印：必须**看得见**它这次走的是哪条路，否则"恰好原站通了"也能蒙混过关
    let logs = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let n = retry(3, "GitHub Release 文件", || {
        logs.lock().map(|mut v| v.clear()).ok();
        let sink = std::sync::Arc::clone(&logs);
        let events: dlengine::EventFn = std::sync::Arc::new(move |e| {
            if let dlengine::Event::Log(s) = e {
                if let Ok(mut v) = sink.lock() {
                    v.push(s);
                }
            }
        });
        let mut cfg = Config::new(url, dest.clone());
        cfg.sources = dlengine::candidates(url);
        let eng = Engine::new(cfg, events)?;
        let info = eng.probe()?;
        if info.total == 0 {
            return Err("没拿到文件大小".to_string());
        }
        eng.run()?;
        std::fs::metadata(&dest)
            .map(|m| m.len())
            .map_err(|e| format!("产物不存在：{e}"))
    });

    let lines = logs.lock().map(|v| v.clone()).unwrap_or_default();
    for l in &lines {
        println!("   {l}");
    }
    assert!(
        lines.iter().any(|l| l.contains("来源")),
        "日志里必须能看出这次用的哪个来源：{lines:?}"
    );
    println!("GitHub Release 文件（原站可能不通）通过：{n} 字节");
    rm_outputs(&dest);
}

/// 联网测速：真的去三个镜像跑几秒，验证整条链路（HTTPS + 多连接 + 取最高窗口 + 清理）。
///
/// 会消耗几十 MB 到几百 MB 流量，所以默认不跑。
#[test]
#[ignore = "需要联网且会消耗流量；用 --ignored 显式运行"]
fn measure_line_live() {
    // measure_line 收的是 &dyn Fn（可能被多个线程调），所以日志容器要能用 &self 改
    let logs = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let sink = std::sync::Arc::clone(&logs);
    let nop = |_: u64, _: f64| {};
    let bps = dlengine::measure_line(
        &[],
        4.0,
        8,
        1.0,
        None,
        &move |s: String| {
            if let Ok(mut v) = sink.lock() {
                v.push(s);
            }
        },
        &nop,
    )
    .expect("联网测速失败");

    let lines: Vec<String> = logs.lock().map(|v| v.clone()).unwrap_or_default();
    assert!(bps > 0.0, "测出 0 速率");
    println!(
        "联网测速通过：宽带上限 ≈ {}/s（{:.0} Mbps）",
        dlengine::human_f(bps),
        bps * 8.0 / 1e6
    );
    for l in &lines {
        println!("   {l}");
    }
}
