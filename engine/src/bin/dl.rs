//! `dl`：下载器的命令行入口 —— **给 AI / 脚本用的那个接口**。
//!
//! 与桌面程序共用同一个引擎（多连接、自动选源、断点续传、掉速重加压），只是没有界面。
//! 目标不是"能下"，而是**能被观察、能被诊断**：调完要知道"发生了什么、下一步该改哪里"。
//!
//! ## 输出
//! - stdout 是终端 → 人类可读的单行进度；stdout 被重定向（AI / 管道）→ **JSON Lines**，
//!   一行一个事件。`--json` / `--text` 可强制。
//! - 事件：`probe`（大小 / 是否支持分块）、`log`（引擎日志，带 level + kind）、
//!   `progress`（每秒一条）、`done`（成功）、`error`（失败，带 code + hint + 日志尾巴）。
//!
//! ## 失败怎么让 AI 有的放矢
//! 退出码分大类，`error` 事件里再给 `code` / `hint`：
//!   0 成功 / 1 一般失败 / 2 用法错误 / 3 网络（源全不通）/ 4 UA 被拦或 HTTP 拒绝 /
//!   5 磁盘或路径 / 6 续传存档异常
//!
//! ## 例
//! ```text
//! dl https://github.com/o/r/releases/download/v1/x.zip
//! dl https://.../x.zip -o D:\下载 --json
//! dl https://.../x.zip --probe-only --json      # 只看能不能下、走哪条源，不下文件
//! ```

use std::io::{IsTerminal, Write};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use dlengine::{
    best_variant, candidates, human, human_f, normalize_url, parse_m3u8, total_duration, Config,
    Engine, Event, EventFn, Outcome, ProbeInfo, Stats,
};

/// 失败报告里带上最近这么多行引擎日志 —— AI 靠它判断到底哪一步坏了
const LOG_TAIL_MAX: usize = 40;

fn main() {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    let args = match parse_args(&argv) {
        Ok(a) => a,
        Err(e) => {
            eprintln!("参数错误：{e}\n");
            print_help();
            std::process::exit(2);
        }
    };
    if args.help {
        print_help();
        return;
    }

    let ctx = Ctx::new(
        args.json
            .unwrap_or_else(|| !std::io::stdout().is_terminal()),
        args.quiet,
    );
    match run(&args, &ctx) {
        Ok(()) => {}
        Err(f) => {
            ctx.report_failure(&f);
            std::process::exit(f.exit_code());
        }
    }
}

// ---------------------------------------------------------------- 参数

#[derive(Debug, PartialEq)]
struct Args {
    url: String,
    dir: Option<PathBuf>,
    name: Option<String>,
    cookie: Option<String>,
    ua: Option<String>,
    proxy: Option<String>,
    /// Some(true)=强制 JSON；Some(false)=强制人类可读；None=按 stdout 是不是终端自动决定
    json: Option<bool>,
    quiet: bool,
    resume: bool,
    probe_only: bool,
    /// 只解析 HLS（m3u8）清单并打印结构，不下载
    hls_info: bool,
    help: bool,
}

fn parse_args(argv: &[String]) -> Result<Args, String> {
    let mut a = Args {
        url: String::new(),
        dir: None,
        name: None,
        cookie: None,
        ua: None,
        proxy: None,
        json: None,
        quiet: false,
        resume: true,
        probe_only: false,
        hls_info: false,
        help: false,
    };
    let mut url: Option<String> = None;
    let mut i = 0usize;
    while i < argv.len() {
        let arg = argv[i].as_str();
        match arg {
            "-h" | "--help" => {
                a.help = true;
                return Ok(a);
            }
            "-V" | "--version" => {
                println!("dl {}", env!("CARGO_PKG_VERSION"));
                std::process::exit(0);
            }
            "--json" => a.json = Some(true),
            "--text" => a.json = Some(false),
            "-q" | "--quiet" => a.quiet = true,
            "--no-resume" => a.resume = false,
            "--probe-only" => a.probe_only = true,
            "--hls-info" => a.hls_info = true,
            "-o" | "--out" | "--dir" => a.dir = Some(PathBuf::from(take_value(argv, &mut i, arg)?)),
            "--name" => a.name = Some(take_value(argv, &mut i, arg)?.to_string()),
            "--cookie" => a.cookie = Some(take_value(argv, &mut i, arg)?.to_string()),
            "--ua" => a.ua = Some(take_value(argv, &mut i, arg)?.to_string()),
            "--proxy" => a.proxy = Some(take_value(argv, &mut i, arg)?.to_string()),
            _ if arg.starts_with('-') && arg != "-" => return Err(format!("不认识的选项：{arg}")),
            _ => {
                if url.is_some() {
                    return Err(format!("只支持一个下载地址（多出来的是：{arg}）"));
                }
                url = Some(argv[i].clone());
            }
        }
        i += 1;
    }
    a.url = match url {
        Some(u) => u,
        None => return Err("缺少下载地址".to_string()),
    };
    Ok(a)
}

fn take_value<'a>(argv: &'a [String], i: &mut usize, flag: &str) -> Result<&'a str, String> {
    *i += 1;
    argv.get(*i)
        .map(|s| s.as_str())
        .ok_or_else(|| format!("{flag} 后面缺参数值"))
}

fn print_help() {
    println!(
        "dl {ver} — 下载器命令行（AI / 脚本用）

用法:
  dl <地址> [选项]

选项:
  -o, --out <目录>     保存到哪个目录（默认 %USERPROFILE%\\Downloads）
      --name <文件名>  自己指定文件名（默认用服务器给的名字 / 链接里的）
      --cookie <值>    需要登录才给下的链接
      --ua <值>        指定 User-Agent（默认按引擎的梯队自动换）
      --proxy <地址>   代理，如 127.0.0.1:7890 或 socks5://127.0.0.1:7890
      --json           强制输出 JSON Lines（stdout 被重定向时默认就是）
      --text           强制人类可读输出
      --no-resume      不读上次的续传存档，从头下
      --probe-only     只探测（能不能下 / 走哪条源 / 多大），不下文件
      --hls-info       把地址当 m3u8 解析：列出清晰度 / 分片数 / 时长 / 加密
  -q, --quiet          不出进度，只出结果
  -V, --version        只打印版本号
  -h, --help           这份帮助

退出码: 0 成功 / 1 一般失败 / 2 用法错误 / 3 网络（所有源都不通） /
        4 UA 被拦或 HTTP 拒绝 / 5 磁盘或路径 / 6 续传存档异常",
        ver = env!("CARGO_PKG_VERSION")
    );
}

// ---------------------------------------------------------------- 失败与诊断

/// 一次失败：带上"给机器看的码"和"给人看的下一步"。
#[derive(Debug, Clone)]
struct Fail {
    message: String,
    code: &'static str,
    hint: String,
}

impl Fail {
    fn new(message: impl Into<String>, code: &'static str, hint: impl Into<String>) -> Fail {
        Fail {
            message: message.into(),
            code,
            hint: hint.into(),
        }
    }

    fn exit_code(&self) -> i32 {
        match self.code {
            "network" => 3,
            "http" | "ua" => 4,
            "disk" => 5,
            "state" => 6,
            _ => 1,
        }
    }

    /// 把引擎给的错误串归类，并给出**可执行的**下一步（AI 拿到就能动手）。
    ///
    /// 关键字对应引擎里那几句固定文案（改文案要同步这里）。归类错了不会更糟：`unknown`
    /// 也会把原始错误和日志尾巴带出去。
    fn from_engine(raw: String) -> Fail {
        let m = raw.as_str();
        if m.contains("所有来源都试过了") || m.contains("连不上") || m.contains("超时")
        {
            return Fail::new(
                raw,
                "network",
                "所有候选来源都连不上。可以先跑 `--probe-only` 看各源死活；换网络/代理（--proxy 127.0.0.1:7890）\
                 或换一个更近的镜像再试。GitHub 链接会自动带镜像候选，镜像本身也可能临时不可用。",
            );
        }
        if m.contains("User-Agent") || m.contains("HTTP 403") || m.contains("HTTP 451") {
            return Fail::new(
                raw,
                "ua",
                "站点按 UA 拦了。把 --ua 换成浏览器串再试，例如 \
                 --ua \"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 \
                 (KHTML, like Gecko) Chrome/153.0.0.0 Safari/537.36\"；若仍 403，多半要 --cookie。",
            );
        }
        if m.contains("HTTP 404") || m.contains("HTTP 410") {
            return Fail::new(
                raw,
                "http",
                "地址本身不存在（404/410）：核对链接、版本号和文件名。",
            );
        }
        if m.contains("可用空间")
            || m.contains("预分配失败")
            || m.contains("建目录失败")
            || m.contains("写入失败")
            || m.contains("打开文件失败")
            || m.contains("seek 失败")
        {
            return Fail::new(
                raw,
                "disk",
                "磁盘/路径问题：换一个写得到的目录（-o D:\\下载），或清理目标盘空间再试。",
            );
        }
        if m.contains("存档") {
            return Fail::new(
                raw,
                "state",
                "续传存档异常。加 --no-resume 从头下（已下文件不会被覆盖，会存成 名字(1).ext）。",
            );
        }
        Fail::new(
            raw,
            "unknown",
            "未归类的失败。先看下面的日志尾巴；也可以 --probe-only 单独验证链接是否可达。",
        )
    }
}

// ---------------------------------------------------------------- 输出上下文

#[derive(Default, Clone, Debug)]
struct Counts {
    retries: usize,
    chunk_failures: usize,
    source_dead: usize,
    rearms: usize,
    range_trouble: usize,
    ua_switches: usize,
}

/// 事件闭包与主流程共享的可观测状态。
struct Shared {
    json: bool,
    quiet: bool,
    started: Instant,
    last_emit: Instant,
    tail: Vec<String>,
    counts: Counts,
}

impl Shared {
    fn record(&mut self, kind: &str) {
        match kind {
            "retry" => self.counts.retries += 1,
            "chunk_failed" => self.counts.chunk_failures += 1,
            "source_dead" => self.counts.source_dead += 1,
            "rearm" => self.counts.rearms += 1,
            "range" => self.counts.range_trouble += 1,
            "ua" => self.counts.ua_switches += 1,
            _ => {}
        }
    }

    fn push_log(&mut self, line: &str) {
        if self.tail.len() >= LOG_TAIL_MAX {
            self.tail.remove(0);
        }
        self.tail.push(line.to_string());
    }
}

struct Ctx {
    s: Arc<Mutex<Shared>>,
}

impl Ctx {
    fn new(json: bool, quiet: bool) -> Ctx {
        Ctx {
            s: Arc::new(Mutex::new(Shared {
                json,
                quiet,
                started: Instant::now(),
                last_emit: Instant::now() - Duration::from_secs(5),
                tail: Vec::new(),
                counts: Counts::default(),
            })),
        }
    }

    fn json(&self) -> bool {
        self.s.lock().unwrap().json
    }

    fn elapsed_ms(&self) -> u128 {
        self.s.lock().unwrap().started.elapsed().as_millis()
    }

    fn emit(&self, v: serde_json::Value) {
        if self.json() {
            println!("{v}");
            let _ = std::io::stdout().flush();
        }
    }

    /// 人类可读的一行提示（JSON 模式下由 emit 负责，不进这里）
    fn say(&self, line: &str) {
        let s = self.s.lock().unwrap();
        if s.json || s.quiet {
            return;
        }
        println!("{line}");
    }

    fn event_fn(&self) -> EventFn {
        let s = Arc::clone(&self.s);
        Arc::new(move |e: Event| {
            let mut g = s.lock().unwrap();
            match e {
                Event::Log(line) => {
                    let (level, kind) = classify(&line);
                    g.record(kind);
                    g.push_log(&line);
                    if g.json {
                        let ts = g.started.elapsed().as_millis();
                        println!(
                            "{}",
                            serde_json::json!({"ts":ts,"event":"log","level":level,
                                "kind":kind,"message":line})
                        );
                        let _ = std::io::stdout().flush();
                    } else if !g.quiet && level != "info" {
                        println!("· [{level}] {line}");
                    }
                }
                Event::Progress(st) => {
                    // 引擎 250ms 一条，这里压到 1 秒一条，够 AI 观察又不刷屏
                    if g.last_emit.elapsed() < Duration::from_secs(1) {
                        return;
                    }
                    g.last_emit = Instant::now();
                    if g.quiet {
                        return;
                    }
                    if g.json {
                        let ts = g.started.elapsed().as_millis();
                        println!("{}", progress_json(&st, ts));
                    } else {
                        print!("\r{}", progress_line(&st));
                    }
                    let _ = std::io::stdout().flush();
                }
            }
        })
    }

    /// 把引擎的错误 **连同本次日志尾巴** 一起归类。
    ///
    /// 只看错误串会误判：各镜像都回 404 时，最终错误里带的是"最后一个错误：连接超时"，
    /// 于是会被当成网络问题 —— 而真正该做的事是核对链接。日志尾巴里"拿不到这个文件"
    /// 出现几次，才是"地址存不存在"的证据。
    fn fail(&self, raw: String) -> Fail {
        let mut base = Fail::from_engine(raw.clone());
        let tail = self.s.lock().unwrap().tail.clone();
        let n404 = tail.iter().filter(|l| l.contains("拿不到这个文件")).count();
        let nconn = tail.iter().filter(|l| l.contains("连不上")).count();
        if n404 > 0 && nconn == 0 {
            return Fail::new(
                raw,
                "http",
                "所有镜像都返回 404/410：这个地址本身不存在。核对仓库名、版本号、文件名，\
                 或去 release 页面复制正确的下载链接。",
            );
        }
        if n404 > 0 && nconn > 0 {
            base.code = "network";
            base.hint = format!(
                "{nconn} 个来源连不上、{n404} 个来源说没这个文件。先确认链接对不对（404 那种），\
                 再考虑换网络/代理 —— 两件事别混在一起。"
            );
        }
        base
    }

    fn report_failure(&self, f: &Fail) {
        let (json, tail, counts) = {
            let g = self.s.lock().unwrap();
            (g.json, g.tail.clone(), g.counts.clone())
        };
        let ts = self.elapsed_ms();
        if json {
            println!(
                "{}",
                serde_json::json!({"ts":ts,"event":"error","code":f.code,
                    "message":f.message,"hint":f.hint,"log_tail":tail,"counts":counts_json(&counts)})
            );
            let _ = std::io::stdout().flush();
        } else {
            println!("\n✗ 下载失败 [{}]", f.code);
            println!("  原因：{}", f.message);
            println!("  建议：{}", f.hint);
            if !tail.is_empty() {
                println!("  最近日志：");
                for l in tail.iter().rev().take(8).collect::<Vec<_>>().iter().rev() {
                    println!("    {l}");
                }
            }
            let c = &counts;
            if c.retries + c.chunk_failures + c.source_dead + c.rearms > 0 {
                println!(
                    "  本次统计：重试 {} / 分块失败 {} / 死源 {} / 重新加压 {}",
                    c.retries, c.chunk_failures, c.source_dead, c.rearms
                );
            }
        }
    }
}

fn counts_json(c: &Counts) -> serde_json::Value {
    serde_json::json!({
        "retries": c.retries,
        "chunk_failures": c.chunk_failures,
        "source_dead": c.source_dead,
        "rearms": c.rearms,
        "range_trouble": c.range_trouble,
        "ua_switches": c.ua_switches,
    })
}

/// 引擎日志 → (level, kind)。关键字来自引擎里那几句固定文案。
fn classify(line: &str) -> (&'static str, &'static str) {
    let hit = |s: &str| line.contains(s);
    if hit("连续") && hit("次失败") {
        return ("error", "chunk_failed");
    }
    if hit("次重试") {
        return ("warn", "retry");
    }
    if hit("重新开一轮加压") {
        return ("info", "rearm");
    }
    if hit("速度掉到") {
        return ("warn", "speed_drop");
    }
    if hit("已达连接数上限") || hit("增益") || hit("放行") || hit("单连接") || hit("开始加压")
    {
        return ("info", "ramp");
    }
    if hit("已自动换源") || hit("下载来源") || hit("换下一个实例") || hit("换源") {
        return ("info", "source");
    }
    if hit("连不上") || hit("拿不到这个文件") {
        return ("warn", "source_dead");
    }
    if hit("Range") {
        return ("warn", "range");
    }
    if hit("接上次继续") || hit("存档") {
        return ("info", "resume");
    }
    if hit("改用") || hit("User-Agent") {
        return ("warn", "ua");
    }
    ("info", "log")
}

fn progress_json(st: &Stats, ts: u128) -> serde_json::Value {
    let pct = if st.total > 0 {
        (st.done as f64 / st.total as f64 * 100.0 * 10.0).round() / 10.0
    } else {
        0.0
    };
    serde_json::json!({"ts":ts,"event":"progress","done":st.done,"total":st.total,
        "pct":pct,"speed":st.speed_bps.round(),"active":st.active,
        "max_active":st.max_active,"base":st.base_bps.round()})
}

fn progress_line(st: &Stats) -> String {
    let pct = if st.total > 0 {
        st.done as f64 / st.total as f64 * 100.0
    } else {
        0.0
    };
    let eta = if st.speed_bps > 1.0 && st.total > st.done {
        let sec = ((st.total - st.done) as f64 / st.speed_bps) as u64;
        format!("{:02}:{:02}", sec / 60, sec % 60)
    } else {
        "--:--".to_string()
    };
    format!(
        "[{:5.1}%] {:>10} / {:<10} {:>10}/s  连接 {:<2} 剩 {}",
        pct,
        human(st.done),
        human(st.total),
        human_f(st.speed_bps),
        st.active,
        eta
    )
}

// ---------------------------------------------------------------- 主流程

fn default_dir() -> PathBuf {
    let home = std::env::var("USERPROFILE").unwrap_or_else(|_| ".".to_string());
    PathBuf::from(home).join("Downloads")
}

fn run(a: &Args, ctx: &Ctx) -> Result<(), Fail> {
    let url = normalize_url(&a.url).map_err(|e| Fail::new(e, "usage", "检查一下下载地址。"))?;
    let dir = a.dir.clone().unwrap_or_else(default_dir);

    if a.hls_info {
        return run_hls_info(&url, a, ctx);
    }

    let mut cfg = Config::new(url.clone(), dir.join(".dl-pending"));
    cfg.sources = candidates(&url);
    cfg.resume = a.resume;
    cfg.cookie = a.cookie.clone();
    cfg.ua = a.ua.clone();
    cfg.proxy = a.proxy.clone();

    let eng = Engine::new(cfg, ctx.event_fn()).map_err(|e| ctx.fail(e))?;

    ctx.emit(
        serde_json::json!({"ts":ctx.elapsed_ms(),"event":"start","url":url,
        "dir":dir.to_string_lossy()}),
    );
    ctx.say(&format!("地址 {url}"));
    ctx.say(&format!("保存到 {}", dir.to_string_lossy()));

    let info = eng.probe().map_err(|e| ctx.fail(e))?;
    let health: Vec<serde_json::Value> = eng
        .source_health()
        .into_iter()
        .map(|(label, ok)| serde_json::json!({"label": label, "ok": ok}))
        .collect();
    ctx.emit(
        serde_json::json!({"ts":ctx.elapsed_ms(),"event":"probe","name":info.name,
        "total":info.total,"range":info.supports_range,"sources":health}),
    );
    if !ctx.json() && !a.quiet {
        println!(
            "目标 {}（{}，{}分块）",
            info.name,
            if info.total > 0 {
                human(info.total)
            } else {
                "大小未知".into()
            },
            if info.supports_range { "" } else { "不" }
        );
        for (label, ok) in eng.source_health() {
            println!("  来源 {label}  {}", if ok { "可用" } else { "不通" });
        }
    }

    if a.probe_only {
        ok_probe_only(ctx, &url, &info);
        return Ok(());
    }

    std::fs::create_dir_all(&dir).map_err(|e| {
        Fail::new(
            format!("建目录失败：{e}"),
            "disk",
            "换一个能写的目录（-o ...）。",
        )
    })?;

    let wanted = a.name.clone().unwrap_or_else(|| info.name.clone());
    let dest = eng.prepare_output(&dir, &wanted).map_err(|e| ctx.fail(e))?;
    ctx.emit(serde_json::json!({"ts":ctx.elapsed_ms(),"event":"dest",
        "path":dest.to_string_lossy()}));

    let t0 = Instant::now();
    match eng.run_to(&dest).map_err(|e| ctx.fail(e))? {
        Outcome::Completed => {}
        Outcome::Cancelled => {
            return Err(Fail::new(
                "已取消".to_string(),
                "cancelled",
                "已下部分会保留，重跑同一地址可续传。",
            ))
        }
    }
    let secs = t0.elapsed().as_secs_f64();
    let bytes = std::fs::metadata(&dest).map(|m| m.len()).unwrap_or(0);
    let avg = if secs > 0.0 { bytes as f64 / secs } else { 0.0 };
    let counts = ctx.s.lock().unwrap().counts.clone();

    ctx.emit(serde_json::json!({"ts":ctx.elapsed_ms(),"event":"done",
        "path":dest.to_string_lossy(),"bytes":bytes,"seconds":(secs*10.0).round()/10.0,
        "avg_speed":avg.round(),"counts":counts_json(&counts)}));
    if !ctx.json() {
        println!(
            "\r完成  {}  （{}，用时 {:.1}s，平均 {}/s）",
            dest.to_string_lossy(),
            human(bytes),
            secs,
            human_f(avg)
        );
    }
    Ok(())
}

/// `--hls-info`：把地址当 m3u8 清单取回来解析，只打印结构。
fn run_hls_info(url: &str, a: &Args, ctx: &Ctx) -> Result<(), Fail> {
    let text = http_get_text(url, a).map_err(|e| {
        Fail::new(
            e,
            "network",
            "清单都拿不到：检查链接是否可访问、是否需要 Cookie/代理（--cookie / --proxy）。",
        )
    })?;
    let pl = parse_m3u8(&text, url).map_err(|e| {
        Fail::new(
            e,
            "usage",
            "确认这个地址返回的是 m3u8 清单（不是网页 / 不是直链视频）。",
        )
    })?;
    let best = best_variant(&pl);
    ctx.emit(serde_json::json!({
        "event": "hls",
        "master": pl.is_master,
        "variants": pl.variants.iter().map(|v| serde_json::json!({
            "bandwidth": v.bandwidth,
            "resolution": v.resolution.map(|(w, h)| format!("{w}x{h}")),
            "codecs": v.codecs,
            "url": v.url,
        })).collect::<Vec<_>>(),
        "segments": pl.segments.len(),
        "duration": (total_duration(&pl) * 10.0).round() / 10.0,
        "endlist": pl.endlist,
        "encrypted": pl.segments.first().and_then(|s| s.key.as_ref()).map(|k| k.method.clone()),
        "map": pl.map,
        "best": best.map(|v| v.url.clone()),
    }));
    if !ctx.json() {
        if pl.is_master {
            println!("HLS master 清单：{} 个清晰度", pl.variants.len());
            for (i, v) in pl.variants.iter().enumerate() {
                println!(
                    "  {}. {}  {:.2} Mbps  {}",
                    i + 1,
                    v.resolution
                        .map(|(w, h)| format!("{w}x{h}"))
                        .unwrap_or_else(|| "?".into()),
                    v.bandwidth as f64 / 1e6,
                    v.codecs.clone().unwrap_or_default()
                );
            }
            if let Some(b) = best {
                println!("最高清晰度：{}", b.url);
            }
        } else {
            println!(
                "HLS 媒体清单：{} 个分片，总时长 {:.1} 分钟{}",
                pl.segments.len(),
                total_duration(&pl) as f64 / 60.0,
                if pl.endlist {
                    "（点播）"
                } else {
                    "（直播：清单会一直追加）"
                }
            );
            match pl.segments.first().and_then(|s| s.key.as_ref()) {
                Some(k) => println!("加密：{}  密钥 {}", k.method, k.uri),
                None => println!("加密：无"),
            }
            if let Some(m) = &pl.map {
                println!("fMP4 初始化段：{m}");
            }
        }
    }
    Ok(())
}

/// 拉一份文本（m3u8 清单 / 密钥）。带代理 / Cookie / UA，和引擎同样的 TLS 配置。
fn http_get_text(url: &str, a: &Args) -> Result<String, String> {
    let mut builder = ureq::AgentBuilder::new()
        .timeout_connect(std::time::Duration::from_secs(8))
        .timeout(std::time::Duration::from_secs(30));
    #[cfg(feature = "tls")]
    {
        let connector =
            ureq::native_tls::TlsConnector::new().map_err(|e| format!("初始化 TLS 失败：{e}"))?;
        builder = builder.tls_connector(Arc::new(connector));
    }
    if let Some(p) = a.proxy.as_ref().filter(|p| !p.is_empty()) {
        let proxy = ureq::Proxy::new(p.clone()).map_err(|e| format!("代理地址无效：{e}"))?;
        builder = builder.proxy(proxy);
    }
    let agent = builder.build();
    let mut req = agent.get(url);
    if let Some(c) = a.cookie.as_ref() {
        req = req.set("Cookie", c);
    }
    if let Some(u) = a.ua.as_ref() {
        req = req.set("User-Agent", u);
    }
    let resp = req.call().map_err(|e| format!("请求清单失败：{e}"))?;
    resp.into_string().map_err(|e| format!("读清单失败：{e}"))
}

fn ok_probe_only(ctx: &Ctx, url: &str, info: &ProbeInfo) {
    ctx.emit(serde_json::json!({"ts":ctx.elapsed_ms(),"event":"done",
        "probe_only":true,"name":info.name,"total":info.total,"range":info.supports_range}));
    if !ctx.json() {
        println!("探测通过：可以下载。地址 {url}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sv(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn url_is_required_and_unique() {
        assert!(parse_args(&sv(&[])).is_err());
        assert!(parse_args(&sv(&["--json"])).is_err());
        assert!(parse_args(&sv(&["a.com/x", "b.com/y"])).is_err());
    }

    #[test]
    fn flags_parse_and_defaults_hold() {
        let a = parse_args(&sv(&["https://a/b.zip"])).unwrap();
        assert_eq!(a.url, "https://a/b.zip");
        assert!(a.resume, "默认要能续传");
        assert!(!a.quiet && !a.probe_only && a.json.is_none());

        let b = parse_args(&sv(&[
            "-o",
            "D:\\下载",
            "--json",
            "--no-resume",
            "--probe-only",
            "a.com/x",
        ]))
        .unwrap();
        assert_eq!(b.url, "a.com/x");
        assert_eq!(b.dir.unwrap().to_string_lossy(), "D:\\下载");
        assert_eq!(b.json, Some(true));
        assert!(!b.resume);
        assert!(b.probe_only);
    }

    #[test]
    fn unknown_flag_and_missing_value_are_rejected() {
        assert!(parse_args(&sv(&["--nope", "a.com/x"])).is_err());
        let e = parse_args(&sv(&["a.com/x", "-o"])).unwrap_err();
        assert!(e.contains("缺参数值"), "{e}");
    }

    /// 归类必须把"网络死了"和"UA 被拒"分开 —— 两者要采取的动作完全不同
    #[test]
    fn failure_classification_points_at_the_right_fix() {
        let n = Fail::from_engine("所有来源都试过了，还是拿不到这个文件".into());
        assert_eq!(n.code, "network");
        assert_eq!(n.exit_code(), 3);
        assert!(n.hint.contains("--proxy"));

        let u = Fail::from_engine("服务器拒绝了所有候选 User-Agent（HTTP 403）".into());
        assert_eq!(u.code, "ua");
        assert_eq!(u.exit_code(), 4);
        assert!(u.hint.contains("--ua"));

        let d = Fail::from_engine("预分配失败：磁盘空间不足".into());
        assert_eq!(d.code, "disk");
        assert_eq!(d.exit_code(), 5);

        let s = Fail::from_engine("存档对不上（地址/大小/文件已变），从头下载".into());
        assert_eq!(s.code, "state");
        assert!(s.hint.contains("--no-resume"));
    }

    /// 日志分类：重试/换源/重新加压要能被认出来，否则 AI 看不出"它在自救"
    #[test]
    fn engine_logs_are_classified() {
        assert_eq!(classify("分块11 第1次重试：HTTP 500").1, "retry");
        assert_eq!(classify("原来源不通，已自动换源：gh-proxy.org").1, "source");
        assert_eq!(
            classify("速度掉到 900KB/s（峰值 3.5MB/s），重新开一轮加压").1,
            "rearm"
        );
        assert_eq!(classify("分块3 连续 6 次失败：连接超时").0, "error");
        assert_eq!(classify("接了上次的进度").1, "log");
    }
}
