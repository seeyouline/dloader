//! 宽带上限测速。
//!
//! 思路照搬原型：**不另写一套下载器**，而是把已有的引擎指向几个不限速的大文件，跑几秒
//! 就掐掉，取"任意窗口内的最高速率"当作这条线的上限。三个镜像一起跑是为了排除
//! "单个镜像自己慢"的干扰 —— 只开一个的话，测出来的是镜像的上限而不是你的上限。
//!
//! 取**最高窗口**而不是末尾值：开头在逐步加压、结尾可能已经把文件拉完了，两头的数字
//! 都不代表这条线真正能跑多少。

use std::path::PathBuf;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use crate::engine::{no_events, Config, Engine, Res};

/// 三个都实测过（2026-09-26）：支持 Range、不限速、不挑 UA。
///
/// 之前把清华和中科大排除在外，理由是"它们对带 Chrome UA 的请求返回 403"—— **那个结论是错的**
/// （中科大是测了个不存在的路径；清华是按 UA 版本号拉黑名单，见 `engine::UA_CHROME` 的注释）。
/// 现在引擎有 UA 梯队，任何一站都不会因为版本号被拉黑而测不出速度；这里继续用这三家只是因为
/// 它们对国内线路足够近、且都提供不限速的大文件，没必要再改。
pub const SPEEDTEST_URLS: [&str; 3] = [
    "https://mirrors.aliyun.com/ubuntu/ls-lR.gz",
    "https://mirrors.cloud.tencent.com/ubuntu/ls-lR.gz",
    "https://mirrors.huaweicloud.com/ubuntu/ls-lR.gz",
];

/// `samples = [(相对秒, 累计字节)]`，返回任意 >= `window` 秒窗口内的最高速率（B/s）。
pub fn best_rate(samples: &[(f64, u64)], window: f64) -> f64 {
    let mut best = 0.0f64;
    // O(n²) 双循环：n 只有几十个采样点，比写滑动窗口最大值清楚得多（原型的选择，保留）
    for i in 0..samples.len() {
        for j in 0..i {
            let dt = samples[i].0 - samples[j].0;
            if dt >= window {
                let v = samples[i].1.saturating_sub(samples[j].1) as f64 / dt;
                if v > best {
                    best = v;
                }
            }
        }
    }
    best
}

fn speedtest_dir() -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    std::env::temp_dir().join(format!("dsh_speedtest_{}_{}", std::process::id(), nanos))
}

/// 测出这条线的实际上限（B/s）；测不出来返回 `Err`。
///
/// `urls` 传空则用 [`SPEEDTEST_URLS`]（测试里会注入本地服务器）。
#[allow(clippy::too_many_arguments)]
pub fn measure_line(
    urls: &[String],
    seconds: f64,
    conns: usize,
    window: f64,
    proxy: Option<String>,
    log: &dyn Fn(String),
    on_progress: &dyn Fn(u64, f64),
) -> Res<f64> {
    let urls: Vec<String> = if urls.is_empty() {
        SPEEDTEST_URLS.iter().map(|s| s.to_string()).collect()
    } else {
        urls.to_vec()
    };

    let dir = speedtest_dir();
    std::fs::create_dir_all(&dir).map_err(|e| format!("建测速临时目录失败：{e}"))?;

    let mut engines: Vec<Arc<Engine>> = Vec::with_capacity(urls.len());
    for (i, u) in urls.iter().enumerate() {
        let mut cfg = Config::new(u.clone(), dir.join(format!("st{i}.bin")));
        cfg.max_conn = conns;
        // 阈值给无穷大：引擎的加压逻辑是"低于阈值才加压"，这样一定会走到加压分支
        cfg.slow_bps = f64::INFINITY;
        cfg.probe_sec = 0.2;
        cfg.ramp_step_sec = 0.7;
        cfg.proxy = proxy.clone();
        engines.push(Arc::new(Engine::new(cfg, no_events())?));
    }

    let mut handles = Vec::with_capacity(engines.len());
    for e in &engines {
        let e = Arc::clone(e);
        handles.push(thread::spawn(move || e.run()));
    }

    let t0 = Instant::now();
    let mut samples: Vec<(f64, u64)> = Vec::new();
    while t0.elapsed().as_secs_f64() < seconds {
        thread::sleep(Duration::from_millis(250));
        let total: u64 = engines.iter().map(|e| e.stats().done).sum();
        samples.push((t0.elapsed().as_secs_f64(), total));
        on_progress(total, best_rate(&samples, window));
    }

    for e in &engines {
        e.cancel();
    }
    // 取消和 join 必须在清理之前：否则线程还在往临时文件里写，Windows 上根本删不掉
    let mut failures: Vec<String> = Vec::new();
    for h in handles {
        if let Ok(Err(e)) = h.join() {
            failures.push(e);
        }
    }

    // Windows 上文件可能还被别的线程抓着，重试几次；真删不掉就明说，别悄悄留垃圾
    for _ in 0..6 {
        if !dir.is_dir() {
            break;
        }
        let _ = std::fs::remove_dir_all(&dir);
        thread::sleep(Duration::from_millis(250));
    }
    if dir.is_dir() {
        log(format!(
            "警告：测速临时文件没能自动删除，请手动清理 {}",
            dir.display()
        ));
    } else {
        log("测速数据已删除".to_string());
    }

    if failures.len() == engines.len() {
        return Err(format!(
            "测速失败：{} 个镜像都连不上（{}）",
            engines.len(),
            failures.first().cloned().unwrap_or_else(|| "未知原因".into())
        ));
    }
    let got = samples.last().map(|s| s.1).unwrap_or(0);
    if got < (1 << 20) {
        return Err("测速失败：几乎没拉到数据".into());
    }
    Ok(best_rate(&samples, window))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn best_window_rate_picks_the_fastest_stretch() {
        // 前段 1MB/s、后段 7MB/s：应取后段，而不是末尾的平均值
        let fake = [
            (0.0, 0u64),
            (1.0, 1_000_000),
            (2.0, 2_000_000),
            (3.0, 3_000_000),
            (4.0, 10_000_000),
            (5.0, 17_000_000),
            (6.0, 24_000_000),
        ];
        let got = best_rate(&fake, 3.0);
        assert!((got - 7_000_000.0).abs() < 1.0, "应为 7e6，实得 {got}");
    }

    #[test]
    fn best_window_rate_is_zero_when_window_too_long() {
        let fake = [(0.0, 0u64), (1.0, 1_000_000), (2.0, 2_000_000)];
        assert_eq!(best_rate(&fake, 99.0), 0.0);
    }
}
