//! M1 下载引擎：自研 HTTP/FTP 多连接 + 自适应加压 + 断点续传。
//!
//! 相对 `download_accel.py` 的三处升级（见 `实施计划.md` M1）：
//!   1. Range 探测先用 `bytes=1-1`（`0-0` 分不清"支持 Range"和"忽略 Range 返回全量"），
//!      失败回落 `bytes=0-0`，并支持从 416 响应的 `Content-Range` 取总大小；
//!   2. 自适应加压加**稳定性门控**（攒够 5 个采样点、最大偏差 < 15% 才判定），
//!      增益闸门 **10%**（原来是 80%，实测吃不满连接）；**判定后不再永久停止**，
//!      掉速会重新开一轮（见 [`Engine::watch_after_ramp`]）；
//!   3. 完工的分块会去**接管"剩余最多"的分块的后半段**，从根上压掉尾块；
//!   4. 每个分块**自己挑镜像**（`rotate_pick`）：并发的块同时跑不同实例，单实例限速不再拖垮整批
//!      （公共镜像实例按 IP/流量限速，实测一个实例跑到 700MB 后从 3.5MB/s 掉到 0.9MB/s 且不恢复）。
//!
//! 加锁顺序约定：`st` -> `meta`、`state` -> `st`。任何地方都不得反向获取。

use std::collections::{BTreeMap, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::source::Source;
use crate::util::{
    clean_header_value, guess_name, human, human_f, ranges_cover, split_ranges,
    total_from_content_range,
};

pub const BUF: usize = 64 * 1024;
/// 伪装成浏览器时的 Chrome 版本。
///
/// ⚠️ **把版本号写死是一定会腐烂的**：有些站点按版本号拉黑名单。实测清华镜像只放行
/// 137~141 / 150 / 153，而 122 / 136 / 142~145 一律 403（补上 `Accept`、`Sec-Fetch-*`、
/// `Referer` 都救不回来 —— 就是版本号本身在名单里）。所以不赌单个串，见 [`UA_LADDER`]。
pub const UA_CHROME: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 \
     (KHTML, like Gecko) Chrome/153.0.0.0 Safari/537.36";

/// 第二候选：Firefox。版本号不像 Chrome 那样被反伪装名单盯（实测各镜像全过）。
pub const UA_FIREFOX: &str =
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:123.0) Gecko/20100101 Firefox/123.0";

/// 最后一个候选：不伪装，自报身份。实测五个国内镜像站全部放行（但少数"只给浏览器"的
/// 站点会拒它，所以排在最后）。注意 **不能发空 UA**，也不能发 `aria2/x` 这类下载器自述串
/// —— 实测阿里云镜像对这两种直接 403。
///
/// 故意不带版本号：带了就得跟版本号同步（本项目已经有 `tauri.conf.json` 一处版本号，
/// 多一处就多一个会忘的地方），而不带版本并不影响镜像站辨认是谁在请求。
pub const UA_HONEST: &str = "dloader";

/// 自动模式的候选顺序。用户显式填了 UA 就只用他的，不做回退（别偷偷改用户的选择）。
pub const UA_LADDER: [&str; 3] = [UA_CHROME, UA_FIREFOX, UA_HONEST];

/// 只有这几个状态码才值得换 UA 重试：403 Forbidden、406 Not Acceptable、
/// 451 Unavailable For Legal Reasons（这类拦截经常跟 UA/地区挂钩）。
/// 其余状态（404/416/429/5xx）换 UA 没用，别浪费请求。
fn ua_rejected(status: u16) -> bool {
    matches!(status, 403 | 406 | 451)
}

/// 允许同时开到几条连接。
///
/// 原来 16。2026-10-24 实测公共镜像前缀：同一条宽带下 12 连接 833 KB/s、32 连接 3.5 MB/s ——
/// 单条连接被压到 100 KB/s 上下，带宽上限远没摸到，卡住的正是连接数，所以提到 32。
/// 加连接仍要过 [`RAMP_GAIN`] 那道增益闸门，但闸门已降到 10%：宁可多开几条空转的连接，
/// 也不要在离上限还远的时候就认命（这是作者 2026-10-26 拍板的取舍）。
pub const DEFAULT_MAX_CONN: usize = 32;
pub const DEFAULT_CHUNK: u64 = 4 << 20;
pub const DEFAULT_MIN_SPLIT: u64 = 1 << 20;
/// 单连接速度低于这个值才值得加压。
///
/// 原来定 2MB/s，实测太保守：一条 50MB/s 的线路，单连接跑 2MB/s 只占 4%，而用户装提速器
/// 就是为了不将就这个数。提到 8MB/s，让「还能更快」的情况都去试一把 —— 试了没变快会被
/// [`RAMP_GAIN`] 拦住。
pub const DEFAULT_SLOW_BPS: f64 = 8.0 * 1024.0 * 1024.0;
pub const DEFAULT_PROBE_SEC: f64 = 0.45;
pub const RAMP_STEP_SEC: f64 = 1.5;
pub const RAMP_SAMPLE_SEC: f64 = 1.0;
/// 加压每轮要多少增益才继续加连接。
///
/// 原来是 **80%**。实测（10.25 MB 的 GitHub Release 文件）爬到 13 条连接时，单轮增益不足
/// 80% 就被判成"接近带宽上限"停手 —— 而那时离 32 条还差得远，峰值只有 0.68 MB/s。
/// 作者拍板：**多开几条没用的连接无所谓，用这个工具就是为了速度**。所以闸门降到 10%：
/// 只有"加了完全没变快"才停，剩下交给连接上限（[`DEFAULT_MAX_CONN`]）兜底。
pub const RAMP_GAIN: f64 = 0.10;
pub const RAMP_STABILITY: f64 = 0.15;
/// 每轮加压对几个块做二分、同时放行几条连接。
///
/// 原来 4 条/轮、每轮 5 秒 —— 从 1 条爬到 32 条要 40 秒，中等文件（十几 MB）根本等不到。
/// 每轮最多增加 8 条，后续按实际增益判断。
const RAMP_SPLITS: usize = 8;
/// 判断「单连接够不够快」用的窗口（秒）。取长一点，避开开头那一瞬的突发。
const RAMP_WATCH_WINDOW: f64 = 6.0;

/// 每轮稳定性判定用几个采样点
const RAMP_SAMPLES: usize = 5;

/// 加压"定型"之后仍然继续盯着：速度掉到**峰值**的这个比例以下，就重新开一轮加压。
///
/// 原来的算法（GD3）在增益不足时直接 `return`，等于"本次下载的并发量就此固定"。
/// 但实测速度是会往下走的：同一个镜像前 700MB 有 3.5MB/s，之后掉到 0.9MB/s 并再不恢复
/// （公共实例按 IP/流量限速）。固定下来就等于后半程只能干看着 —— 所以改成闭环：
/// 只要还在下、还有连接额度、速度又明显掉了，就再加一轮。
const REARM_DROP: f64 = 0.60;
/// 掉速要连续几个采样点才算数（单点抖动不值得重新加压）
const REARM_SAMPLES: usize = 2;
/// 定型后每隔几秒看一次
const REARM_WATCH_SEC: f64 = 5.0;
/// 稳定性判定最多重来几轮。
///
/// 必须有上限：采样一直"不稳"时如果无限等下去，单连接会在等待期间把文件下完，
/// 结果是**整个加速白等一场**（实测就是这么挂的：等到待办块只剩 1 个才放行 1 条连接）。
/// 宁可带着略脏的基线多试一轮——增益阈值才是真正的闸门。
const RAMP_STABILITY_ROUNDS: usize = 2;

const STATE_THROTTLE: Duration = Duration::from_secs(2);
const PREFIX_INTERVAL: Duration = Duration::from_millis(250);

/// 连接超时（原来写死 20 秒）。
///
/// 20 秒的代价实测很贵：服务器拒绝并发时，每次连不上都要等满 20 秒才开始重试 ——
/// 一块失败 6 次就是 3 分钟纯等待，而该拒的还是会拒。8 秒足够完成握手（国内外都过），
/// 连续失败之后还会切到 [`CONNECT_TIMEOUT_FAST`]。
const CONNECT_TIMEOUT: Duration = Duration::from_secs(8);

/// 连续连不上之后改用这个更短的连接超时。
const CONNECT_TIMEOUT_FAST: Duration = Duration::from_secs(4);

/// 连续"连不上"达到几次之后换成短超时。
const FAST_CONNECT_AFTER: usize = 2;

/// 连续"连不上"达到几次之后判定「这个源在拒绝并发」：并发压到 1，本任务不再加压。
///
/// 判据是**一段时间内**的失败密度，不是"连续" —— 实测服务器拒连时，其它分块还在成功，
/// 严格"成功就清零"会让计数永远攒不起来（那等于这个刹车从不生效）。
const BRAKE_AFTER: usize = 4;

/// 多久没有新的连接失败，就把"密集失败"的计数清零。
///
/// 60 秒内攒到 [`BRAKE_AFTER`] 次才算"这个源在拒绝并发"；偶尔几分钟来一次抖动不算。
const CONN_FAIL_WINDOW: Duration = Duration::from_secs(60);

/// 单个分块最多连续失败几次。到了就**放回队列**，而不是让整个任务失败。
///
/// 原来的做法是 `fails > 5 → Err`，而 `worker_loop` 收到错误就取消整个下载 ——
/// 一块卡住会让已经下好的几百 MB 作废。真正的终局判据见 [`NO_PROGRESS_SECS`]。
const MAX_FAILS_PER_CHUNK: u32 = 6;

/// 整任务连续多少秒"一个字节都没写进去"才算真失败。
///
/// 单块失败现在只会重新排队，所以中止的唯一理由是"整个任务彻底没进展"。
const NO_PROGRESS_SECS: u64 = 60;

/// 尾段（剩余不超过 [`TAIL_BYTES`]）的"零进展"宽容时间。
///
/// 尾段只剩一两块时，服务器偶尔拒连一会儿是常态（实测卡在 99.8% 时连续拒了 60 秒以上）。
/// 这时候中止、再让用户手动点「继续下载」，体验很差；而尾段本来就只剩几 MB，
/// 多等几分钟的代价远小于让用户以为"下了半天白费"。
const NO_PROGRESS_SECS_TAIL: u64 = 300;

/// 剩余多少字节以内算"尾段"。
const TAIL_BYTES: u64 = 8 * 1024 * 1024;
// 超时仍按 8 MiB 进入尾段，健康连接只在最后 1 MiB 收紧并发。
const DRAIN_BYTES: u64 = 1024 * 1024;

/// 尾段"换节点/换连接"的剩余字节门槛（比"降到单连接"的 8MB 宽）。
///
/// 实测卡在 99% 时往往还剩十几到几十 MB，这时候就该允许换节点，
/// 而不是等只剩 8MB 才动手。
const SWITCH_TAIL_BYTES: u64 = 32 * 1024 * 1024;

/// 尾段连接算不算"太慢"：低于本次峰值的这个比例（基准至少 256KB/s）。
const TAIL_SLOW_RATIO: f64 = 0.10;

/// 判断"太慢"的观察窗口（秒）。太短会被抖动误伤。
const TAIL_SLOW_WINDOW_SECS: u64 = 8;

/// 一个分块最多因为"太慢"重连几次（防止对着一个慢源无限重连）。
const TAIL_SLOW_RECONNECTS: u32 = 6;

/// 尾段"换节点 + 冷静期"的耐心预算。
///
/// 实测依据：服务器封禁期间每 30 秒撞一次会一直续期；而停止请求约 2 分钟后，
/// 同样的 Range 请求一次就过。所以尾段连不上时：先换同族 CDN 节点，换完还不行就停一会儿。
const COOLDOWN_SECS: u64 = 120;

/// 一个任务最多进几次冷静期（防止对着一个永久不可用的源死等）。
const MAX_COOLDOWNS: usize = 3;

/// 同族 CDN 节点最多换几个（按编号 1..=4 生成，去掉当前那个）。
const MAX_HOST_CANDIDATES: usize = 3;

/// 试候选来源时的单次超时。github.com 不通时是靠**连接超时**暴露的（不是状态码），
/// 所以这里必须给得短：死地址要尽快跳过，不能让用户干等 20 秒。
const SOURCE_TRIAGE_TIMEOUT: Duration = Duration::from_secs(6);

pub type Res<T> = Result<T, String>;

#[derive(Clone, Debug)]
pub struct Config {
    pub url: String,
    pub dest: PathBuf,
    pub max_conn: usize,
    pub chunk_bytes: u64,
    pub min_split: u64,
    pub slow_bps: f64,
    pub probe_sec: f64,
    pub ramp_step_sec: f64,
    pub ramp_sample_sec: f64,
    pub cookie: Option<String>,
    pub proxy: Option<String>,
    /// 用户显式指定的 `User-Agent`。`None`（默认）= 自动：按 [`UA_LADDER`] 试到能过为止。
    pub ua: Option<String>,
    /// 来源页（`Referer`）。浏览器接管时由扩展提供 —— 有些站点防盗链就认这一项，
    /// 手填链接的用户给不出这个值，所以以前这类文件只能靠浏览器自己下。
    pub referrer: Option<String>,
    /// 是否允许读取既有的 `.dshresume` 存档续传
    pub resume: bool,
    /// 候选来源（按优先级）。留空 = 只用 `url` 自己（与加这个功能之前**完全一致**）。
    ///
    /// 由调用方用 [`crate::source::candidates`] 生成：引擎只管"按顺序试、死了换下一个"，
    /// 而"该有哪些候选"是策略，放在纯函数里更好测。
    pub sources: Vec<Source>,
}

impl Config {
    pub fn new(url: impl Into<String>, dest: impl Into<PathBuf>) -> Self {
        Config {
            url: url.into(),
            dest: dest.into(),
            max_conn: DEFAULT_MAX_CONN,
            chunk_bytes: DEFAULT_CHUNK,
            min_split: DEFAULT_MIN_SPLIT,
            slow_bps: DEFAULT_SLOW_BPS,
            probe_sec: DEFAULT_PROBE_SEC,
            ramp_step_sec: RAMP_STEP_SEC,
            ramp_sample_sec: RAMP_SAMPLE_SEC,
            cookie: None,
            proxy: None,
            ua: None,
            referrer: None,
            resume: false,
            sources: Vec::new(),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Stats {
    pub recovered: u64,
    pub done: u64,
    pub total: u64,
    pub speed_bps: f64,
    pub active: usize,
    pub max_active: usize,
    pub base_bps: f64,
    /// 是否正在"冷静期"（等封禁过期）。两个看门狗看到 true 时都不许判死。
    pub cooling: bool,
}

#[derive(Clone, Debug)]
pub enum Event {
    Log(String),
    Progress(Stats),
}

pub type EventFn = Arc<dyn Fn(Event) + Send + Sync + 'static>;

pub fn no_events() -> EventFn {
    Arc::new(|_| {})
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Completed,
    Cancelled,
}

#[derive(Clone, Debug)]
pub struct ProbeInfo {
    pub name: String,
    pub total: u64,
    pub supports_range: bool,
}

/// 信号量：许可数 = 允许同时活跃的连接数。
///
/// 除了"发许可"，还多一个**上限** [`Gate::shrink`]：服务器拒绝并发时要把并发压下去，
/// 而单纯不再发许可没用（跑完的线程会立刻拿走刚还回来的许可，并发原样保持）。
/// 上限一压，已经在跑的连接跑完就停，之后最多只放行 `cap` 条。
struct Gate {
    m: Mutex<GateState>,
    cv: Condvar,
}

struct GateState {
    /// 还空着的许可
    free: usize,
    /// 正被工作线程持有的许可（= 真正在跑的连接数）
    in_use: usize,
    /// 允许同时在跑的连接数上限
    cap: usize,
}

impl Gate {
    fn new(permits: usize) -> Self {
        Gate {
            m: Mutex::new(GateState {
                free: permits,
                in_use: 0,
                cap: usize::MAX,
            }),
            cv: Condvar::new(),
        }
    }

    fn acquire(&self) {
        let mut g = self.m.lock().unwrap();
        while g.free == 0 || g.in_use >= g.cap {
            g = self.cv.wait(g).unwrap();
        }
        g.free -= 1;
        g.in_use += 1;
    }

    // 扩容没有工作线程归还许可，不能扣减在用数量。
    fn expand(&self, n: usize) {
        let mut g = self.m.lock().unwrap();
        g.free = g.free.saturating_add(n);
        self.cv.notify_all();
    }

    fn release(&self, n: usize) {
        let mut g = self.m.lock().unwrap();
        g.free = g.free.saturating_add(n);
        g.in_use = g.in_use.saturating_sub(n);
        self.cv.notify_all();
    }

    /// 把并发上限压到 `cap`：正在跑的连接跑完就停，之后最多放行 `cap` 条。
    fn shrink(&self, cap: usize) {
        let mut g = self.m.lock().unwrap();
        g.cap = cap;
        if g.in_use >= cap {
            g.free = 0;
        }
        self.cv.notify_all();
    }

    /// 取消/收尾时把所有人放出来（不再受上限约束），否则 join 会等死。
    fn unblock_all(&self) {
        let mut g = self.m.lock().unwrap();
        g.cap = usize::MAX;
        g.free = g.free.max(64);
        self.cv.notify_all();
    }
}

#[derive(Serialize, Deserialize)]
struct ResumeState {
    url: String,
    total: u64,
    ranges: Vec<(u64, u64)>,
    done: Vec<usize>,
    #[serde(default)]
    etag: Option<String>,
    #[serde(default)]
    hashes: BTreeMap<usize, String>,
}

#[derive(Default)]
struct Meta {
    name: String,
    total: u64,
    supports_range: bool,
}

#[derive(Default)]
struct Shared {
    ranges: Vec<(u64, u64)>,
    pending: VecDeque<usize>,
    done_idx: Vec<bool>,
    hashes: BTreeMap<usize, String>,
    // 当前请求已成功写入的前缀。快照时切分区间，内存中的请求边界保持原样。
    prefixes: BTreeMap<usize, (u64, String)>,
    checkpoint_revision: u64,
    recovered: u64,
    done_bytes: u64,
    active: usize,
    max_active: usize,
    err: Option<String>,
    hist: VecDeque<(Instant, u64)>,
}

struct Inner {
    cfg: Config,
    agent: ureq::Agent,
    gate: Gate,
    /// 累计放行过的连接数（许可总量）。`Gate` 里剩下的可用许可数会随工作线程领取而减少，
    /// 所以要单独记一个"总共允许了几条"，才能判断是否到上限。
    allowed: AtomicUsize,
    st: Mutex<Shared>,
    meta: Mutex<Meta>,
    cancel: AtomicBool,
    stop: AtomicBool,
    on_event: EventFn,
    state: Mutex<Option<ResumeState>>,
    etag: Mutex<Option<String>>,
    // 最近一次尝试时间和最近一次成功保存的修订号。
    saving: Mutex<(Instant, Option<u64>)>,
    owned: AtomicBool,
    checked_bytes: AtomicU64,
    base_bps: Mutex<f64>,
    dest: Mutex<PathBuf>,
    /// 当前这次下载实际在用的 `User-Agent`（自动模式下由探测阶段的梯队决定）。
    ua: Mutex<String>,
    /// 当前实际在用的下载地址。
    ///
    /// 与 `cfg.url` 分开是刻意的：`cfg.url` 保持"用户最初粘的那个"，用作续传存档的身份标识
    /// （比对 url 一致才认存档），而这里会因为"自动选源"变成 codeload / raw / 镜像等地址。
    /// 两者混用会导致换个源就认不出自己的存档。
    url: Mutex<String>,
    /// 本次下载见过的最高速率（3 秒窗口）。加压看门狗用它判断"掉速掉了多少"。
    peak_bps: Mutex<f64>,
    /// 候选来源里已被判定"不可用"的下标（开工筛活 [`Inner::pick_source`] 时标记）。
    ///
    /// 分块挑镜像时跳过它们：公开实例死掉一个是很常见的（实测 `ghproxy.net` 从第一名烂到
    /// 3 KB/s），不跳过就等于让整批分块白白撞一轮超时。
    dead_src: Mutex<Vec<bool>>,
    /// 开工时选中的候选下标。分块从这里开始错开，第一块不会去撞已知的死源。
    pick: Mutex<usize>,
    /// 短超时用的 agent（连续连不上之后切换，见 [`Inner::note_connect_fail`]）。
    /// 两套 agent 只有连接超时不同，其余配置完全一样。
    agent_fast: ureq::Agent,
    /// 连续"连不上"的次数（`[CONN_FAIL_WINDOW]` 内没有新失败就清零）。
    conn_fails: AtomicUsize,
    /// 上一次连接失败的时刻。用来判断"这些失败是不是还在同一段密集期里"。
    last_conn_fail: Mutex<Instant>,
    /// true = 之后的请求都用短超时那一档。
    fast_connect: AtomicBool,
    /// true = 已判定「这个源在拒绝并发」：并发压到 1，本任务不再加压。
    ramp_disabled: AtomicBool,
    /// 本次下载出现的"不顺利"次数（连不上 / 重试 / 换源 / 换 UA）。
    ///
    /// 只用于决定**下完之后要不要校验**（见 `Engine::verify_after_trouble`），
    /// 不参与任何策略判断 —— 策略那边有自己的阈值，别把两件事混在一起。
    anomalies: AtomicUsize,
    /// 最近一次成功请求的**最终地址**（跟完跳转后的，带签名/鉴权参数）。
    ///
    /// 尾段换节点时要用它的路径和查询串，只把主机名换掉 —— 重新拼一个地址是不行的，
    /// 签名参数在查询串里。
    final_url: Mutex<Option<String>>,
    /// `final_url` 是从哪个**来源地址**解析出来的。
    ///
    /// 自动选源时不同候选会解析出不同地址，用来源做匹配键，避免把 A 来源的
    /// CDN 地址套到 B 来源的请求上。
    final_source: Mutex<Option<String>>,
    /// 当前强制使用的主机（None = 走原地址，让服务器自己跳转）。
    forced_host: Mutex<Option<String>>,
    /// 已经换过几个节点（0 = 还在原节点）。
    host_idx: AtomicUsize,
    /// 正在冷静期：两个看门狗在冷静期内都不许判"没进展"。
    cooling: AtomicBool,
    /// 冷静期还剩几次预算。
    cooldowns_left: AtomicUsize,
    /// 本次下载见过的最高速率（3 秒窗口，monitor 每跳更新）。
    ///
    /// 和 `peak_bps` 分开：那个是加压看门狗的"峰值"，掉速后会长期不动；
    /// 这个是纯粹的"历史最高"，尾段判断"这条连接是不是太慢"时当参照。
    peak_seen: Mutex<f64>,
    /// 本次任务里已被判定"连不上"的备用节点。判死之后不再反复去撞
    /// （实测 cn-3/cn-4 根本不存在，反复试只会把日志刷爆、还拖慢真正能用的节点）。
    dead_hosts: Mutex<Vec<String>>,
    /// 上次因"尾段太慢"换连接的时间戳（毫秒）。
    ///
    /// 全任务共享：多个分块各有各的观察窗口，不限流的话会同时触发 ——
    /// 实测在一条 1MB/s 的慢代理上，11 条连接一起刷"换条新连接"，纯属内耗。
    slow_reconnect_at: AtomicU64,
    /// 429 限流的全任务等待窗口（毫秒时间戳）。窗口内所有分块一起等，只打一行日志。
    throttled_until: AtomicU64,
    /// 已经进入过几次限流窗口（用来决定要不要把并发降下来）。
    throttle_rounds: AtomicUsize,
}

impl Inner {
    fn rest(&self, d: Duration) {
        let start = Instant::now();
        while !self.halt() && start.elapsed() < d {
            thread::sleep(
                d.saturating_sub(start.elapsed())
                    .min(Duration::from_millis(50)),
            );
        }
    }
    fn log(&self, s: impl Into<String>) {
        (self.on_event)(Event::Log(s.into()));
    }

    fn halt(&self) -> bool {
        self.cancel.load(Ordering::SeqCst) || self.stop.load(Ordering::SeqCst)
    }

    /// 当前真正在跑的连接数（`st.active` 由 `worker_loop` 维护）。
    fn active(&self) -> usize {
        self.st.lock().unwrap().active
    }

    /// 这次该用哪个 agent：正常一档，或者连续连不上之后的短超时一档。
    fn agent_for_request(&self) -> &ureq::Agent {
        if self.fast_connect.load(Ordering::SeqCst) {
            &self.agent_fast
        } else {
            &self.agent
        }
    }

    /// 记一次"连不上"，并按**失败密度**做两件事：换短超时、并发刹车。
    ///
    /// 为什么要有刹车：不少站按 IP 限**并发连接数**（不是带宽）。这时候继续加压收益是负的
    /// —— 实测 `comfy.org` 的 210MB 安装包：单连接 130.7KB/s，加到 8 条连接后增益 **-15%**
    /// （127.9KB/s），再往上就成批 `10060`（连接方无应答）和 `10054`（被强行断开）。
    /// 降回单连接反而稳，也不慢。
    ///
    /// 为什么按"时间窗口"而不是"连续"：服务器拒连时其它分块还在成功，严格要求连续
    /// 会让计数永远攒不起来 —— 这个刹车就形同虚设（实测第一版就是这样）。
    fn note_connect_fail(&self) {
        self.note_anomaly();
        let now = Instant::now();
        {
            let mut last = self.last_conn_fail.lock().unwrap();
            if reset_fail_streak(now.duration_since(*last)) {
                self.conn_fails.store(0, Ordering::SeqCst);
            }
            *last = now;
        }
        let n = self.conn_fails.fetch_add(1, Ordering::SeqCst) + 1;
        if n >= FAST_CONNECT_AFTER {
            self.fast_connect.store(true, Ordering::SeqCst);
        }
        if n >= BRAKE_AFTER && !self.ramp_disabled.swap(true, Ordering::SeqCst) {
            // 许可额度收到 1：手上这块下完的连接自然退出，之后只放行一条。
            self.allowed.store(1, Ordering::SeqCst);
            self.gate.shrink(1);
            self.log(format!(
                "60 秒内连不上 {n} 次（服务器在拒绝新连接）：并发降为 1，本任务不再加压，继续下"
            ));
        }
    }

    /// 把一块还回队列（不是判死）。`worker_loop` 收到 `Ok(false)` 既不标记完成、也不取消任务。

    /// 记一次"这次下载不顺利"（连不上、重试、换源、换 UA 都算）。
    ///
    /// 只给"下完之后要不要校验"用，不参与任何策略判断。
    fn note_anomaly(&self) {
        self.anomalies.fetch_add(1, Ordering::SeqCst);
    }

    /// (总大小, 还剩多少字节)。用"已完成分块"算，而不是 `done_bytes` ——
    /// 后者会被重下重复计数，提前把尾段误判出来。
    fn progress_bytes(&self) -> (u64, u64) {
        let st = self.st.lock().unwrap();
        let total = self.meta.lock().unwrap().total;
        let done: u64 = if st.ranges.is_empty() {
            st.done_bytes
        } else {
            st.ranges
                .iter()
                .enumerate()
                .filter(|(i, _)| st.done_idx.get(*i).copied().unwrap_or(false))
                .map(|(_, r)| r.1 - r.0 + 1)
                .sum()
        };
        (total, total.saturating_sub(done))
    }

    /// 并发收紧后才判断单条连接是否需要重连。
    fn in_tail(&self) -> bool {
        let (total, left) = self.progress_bytes();
        total > 0 && left <= DRAIN_BYTES && self.active() <= 1
    }

    /// 是否进入"可以换节点/换连接"的尾段（比 [`TAIL_BYTES`] 宽）。
    fn in_switch_tail(&self) -> bool {
        let (total, left) = self.progress_bytes();
        total > 0 && left <= SWITCH_TAIL_BYTES
    }

    /// 这次重试该退避多久。尾段要更慢：这时候反复撞服务器只会把限流拖得更久。
    fn retry_backoff(&self, fails: u32) -> Duration {
        // 2/4/8/10 秒，尾段也一样：尾段靠"换节点 + 冷静期"来避免惹毛服务器，
        // 而不是靠每次失败干等 30 秒 —— 实测那会把 99% 拖成好几分钟。
        Duration::from_secs((1u64 << fails).min(10))
    }

    /// 这次请求该打哪个地址：默认用调用方给的；换过节点就换成备用主机。
    fn request_target(&self, url: &str) -> String {
        let forced = self.forced_host.lock().unwrap().clone();
        let final_url = self.final_url.lock().unwrap().clone();
        let final_source = self.final_source.lock().unwrap().clone();
        choose_target(
            url,
            final_source.as_deref(),
            final_url.as_deref(),
            forced.as_deref(),
        )
    }

    /// 换到下一个同族 CDN 节点。`true` = 换上了（下次请求走新主机）。
    ///
    /// 前提是手里有"跟完跳转后的最终地址"（带签名参数）—— 只换主机名，路径和查询串原样保留。
    fn rotate_host(&self) -> bool {
        let Some(u) = self.final_url.lock().unwrap().clone() else {
            return false;
        };
        let Some(host) = host_of(&u) else {
            return false;
        };
        let cands = host_variants(&host);
        if cands.is_empty() {
            return false;
        }
        let dead = self.dead_hosts.lock().unwrap();
        let cur = self.host_idx.load(Ordering::SeqCst);
        // 从当前进度往后找第一个"还没判死"的候选
        match cands.iter().skip(cur).find(|c| !dead.contains(c)) {
            Some(c) => {
                let idx = cands.iter().position(|x| x == c).unwrap_or(cur) + 1;
                *self.forced_host.lock().unwrap() = Some(c.clone());
                self.host_idx.store(idx, Ordering::SeqCst);
                drop(dead);
                self.log(format!("换到备用节点 {c} 试一轮"));
                true
            }
            None => {
                drop(dead);
                // 候选要么都试过了、要么已经判死：回原地址，交给冷静期
                *self.forced_host.lock().unwrap() = None;
                false
            }
        }
    }

    /// 把一个连不上的备用节点判死（本次任务内不再试它）。
    fn mark_host_dead(&self, host: &str) {
        let mut d = self.dead_hosts.lock().unwrap();
        if !d.iter().any(|h| h == host) {
            d.push(host.to_string());
        }
    }

    /// 放弃换节点、回到原地址（签名过期 / 节点也拒连时用）。
    fn clear_host_switch(&self) {
        *self.forced_host.lock().unwrap() = None;
        self.host_idx.store(0, Ordering::SeqCst);
    }

    /// 忘掉缓存的"跳转后真实地址"：签名过期或被拒时用，下次请求重新跟一次跳转拿新签名。
    fn clear_resolved(&self) {
        *self.final_url.lock().unwrap() = None;
        *self.final_source.lock().unwrap() = None;
    }

    /// 这个源有没有同族节点可换。
    ///
    /// 冷静期只对"本来就有备用节点、但全都被拒"的情况有意义；
    /// 普通站点（没有 `cdn-数字` 这类主机名）进冷静期只会白等两分钟。
    fn has_host_candidates(&self) -> bool {
        self.final_url
            .lock()
            .unwrap()
            .as_ref()
            .and_then(|u| host_of(u))
            .map(|h| !host_variants(&h).is_empty())
            .unwrap_or(false)
    }

    /// 取一次冷静期预算。`false` = 预算用完了。
    fn take_cooldown(&self) -> bool {
        loop {
            let left = self.cooldowns_left.load(Ordering::SeqCst);
            if left == 0 {
                return false;
            }
            if self
                .cooldowns_left
                .compare_exchange(left, left - 1, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                return true;
            }
        }
    }

    /// 尾段"太慢换连接"的全任务限流：30 秒最多一次。
    ///
    /// 多个分块各自有自己的观察窗口，不限流会同时触发 —— 实测在一条
    /// 1MB/s 的慢代理上，11 条连接一起"换条新连接"，日志刷屏且互相踩。
    fn take_slow_reconnect_slot(&self) -> bool {
        const MIN_GAP_MS: u64 = 30_000;
        let now = now_millis();
        let last = self.slow_reconnect_at.load(Ordering::SeqCst);
        if now.saturating_sub(last) < MIN_GAP_MS {
            return false;
        }
        self.slow_reconnect_at.store(now, Ordering::SeqCst);
        true
    }

    /// 429 的全任务协调：开一个 30 秒的"所有连接暂停"窗口，只打一行日志。
    ///
    /// 实测 ghfile 这样的代理会把"并发过高"回成 429：每个分块各自 429、各自打印、
    /// 各自睡 30 秒 —— 日志刷屏，而且看门狗把这 30 秒当成"零进展"直接中止任务。
    fn throttle_wait(&self) {
        self.throttle_wait_for(30_000);
    }

    fn throttle_wait_for(&self, window_ms: u64) {
        let now = now_millis();
        let until = self.throttled_until.load(Ordering::SeqCst);
        if until > now {
            // 窗口已经开着：只等剩下的时间，不刷屏、不重复开窗
            self.rest(Duration::from_millis(until - now));
            return;
        }
        if self
            .throttled_until
            .compare_exchange(until, now + window_ms, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            // 输给了别的线程：等它开的窗口
            let until = self.throttled_until.load(Ordering::SeqCst);
            if until > now {
                self.rest(Duration::from_millis(until - now));
            }
            return;
        }
        let n = self.throttle_rounds.fetch_add(1, Ordering::SeqCst) + 1;
        if n > 3 {
            self.fail("持续收到 HTTP 429，已结束本轮重试");
            return;
        }
        // 让看门狗把这段时间当成"冷静期"，别把任务当成卡死杀掉
        self.cooling.store(true, Ordering::SeqCst);
        if n == 1 {
            self.log(format!(
                "被限流（429）：所有连接暂停 {} 秒再试",
                window_ms / 1000
            ));
        } else {
            self.log(format!(
                "还在被限流（429）：再停 {} 秒（第 {n} 轮）",
                window_ms / 1000
            ));
        }
        // 连续被限流 = 服务器不接受这么多并发：降为单连接，慢慢下
        if n >= 2 && !self.ramp_disabled.swap(true, Ordering::SeqCst) {
            self.allowed.store(1, Ordering::SeqCst);
            self.gate.shrink(1);
            self.log("连续被限流：并发降为 1，本任务不再加压".to_string());
        }
        self.rest(Duration::from_millis(window_ms));
        self.cooling.store(false, Ordering::SeqCst);
        // 窗口结束，允许下一轮重新开窗
        let _ = self.throttled_until.compare_exchange(
            now + window_ms,
            0,
            Ordering::SeqCst,
            Ordering::SeqCst,
        );
    }

    /// 整任务级别的失败：置错误 + 唤醒并结束所有工作线程。留给「零进展」看门狗用。
    fn fail(&self, msg: impl Into<String>) {
        let msg = msg.into();
        {
            let mut st = self.st.lock().unwrap();
            if st.err.is_none() {
                st.err = Some(msg.clone());
            }
        }
        self.cancel.store(true, Ordering::SeqCst);
        self.gate.unblock_all();
        self.log(msg);
    }

    fn snapshot(&self) -> Stats {
        let st = self.st.lock().unwrap();
        let total = self.meta.lock().unwrap().total;
        // 进度按"**已完成的分块**"算，而不是"写过的字节"。
        //
        // 分块失败被还回队列重下时，会从块头重新写一遍，`done_bytes` 就把同一段字节
        // 统计了两遍 —— 结果是进度能凑到 100% 而实际还有洞（实测 9.3GB 的文件差 14MB
        // 却显示 100.0%）。单连接顺序下载没有分块表，只能退回 done_bytes。
        let done = if st.ranges.is_empty() {
            st.done_bytes
        } else {
            st.ranges
                .iter()
                .enumerate()
                .filter(|(i, _)| st.done_idx.get(*i).copied().unwrap_or(false))
                .map(|(_, r)| r.1 - r.0 + 1)
                .sum()
        };
        Stats {
            recovered: st.recovered,
            done,
            total,
            speed_bps: 0.0,
            active: st.active,
            max_active: st.max_active,
            base_bps: *self.base_bps.lock().unwrap(),
            cooling: self.cooling.load(Ordering::SeqCst),
        }
    }

    fn record(&self) {
        let now = Instant::now();
        let mut st = self.st.lock().unwrap();
        // 去掉几乎同时的重复采样：否则最早两点的 dt≈0，速率恒为 0
        if let Some((t, _)) = st.hist.back() {
            if now.duration_since(*t) < Duration::from_millis(100) {
                return;
            }
        }
        let done = st.done_bytes;
        st.hist.push_back((now, done));
        let cutoff = now - Duration::from_secs(10);
        while st.hist.len() > 2 && st.hist.front().map(|(t, _)| *t < cutoff).unwrap_or(false) {
            st.hist.pop_front();
        }
    }

    /// 直方图当前覆盖的时间跨度（秒）
    fn hist_span(&self) -> f64 {
        let st = self.st.lock().unwrap();
        match (st.hist.front(), st.hist.back()) {
            (Some((a, _)), Some((b, _))) => b.duration_since(*a).as_secs_f64(),
            _ => 0.0,
        }
    }

    /// 最近 `secs` 秒内的平均速率（B/s）
    fn rate_window(&self, secs: f64) -> f64 {
        let st = self.st.lock().unwrap();
        if st.hist.len() < 2 {
            return 0.0;
        }
        let now = Instant::now();
        let last = *st.hist.back().unwrap();
        let mut t0 = last.0;
        let mut d0 = last.1;
        for (t, d) in st.hist.iter().rev() {
            if now.duration_since(*t).as_secs_f64() <= secs {
                t0 = *t;
                d0 = *d;
            } else {
                break;
            }
        }
        let dt = last.0.duration_since(t0).as_secs_f64();
        if dt <= 0.05 {
            return 0.0;
        }
        last.1.saturating_sub(d0) as f64 / dt
    }

    fn state_path(&self) -> PathBuf {
        state_path_for(self.dest.lock().unwrap().as_path())
    }

    fn save_state(&self, force: bool) {
        let mut saving = self.saving.lock().unwrap();
        let now = Instant::now();
        if !force && now.duration_since(saving.0) < STATE_THROTTLE {
            return;
        }
        let path = self.state_path();
        let (url, total) = {
            match self.state.lock().unwrap().as_ref() {
                None => return,
                Some(s) => (s.url.clone(), s.total),
            }
        };
        let (ranges, done, hashes, revision) = {
            let st = self.st.lock().unwrap();
            if !force && saving.1 == Some(st.checkpoint_revision) {
                return;
            }
            let mut ranges = st.ranges.clone();
            let mut hashes = st.hashes.clone();
            let mut done: Vec<_> = st
                .done_idx
                .iter()
                .enumerate()
                .filter_map(|(i, &complete)| complete.then_some(i))
                .collect();
            for (&i, &(next, ref hash)) in &st.prefixes {
                let (start, end) = ranges[i];
                debug_assert!(start < next && next <= end && !st.done_idx[i]);
                ranges[i].1 = next - 1;
                ranges.push((next, end));
                done.push(i);
                hashes.insert(i, hash.clone());
            }
            (ranges, done, hashes, st.checkpoint_revision)
        };
        saving.0 = now;
        let payload = ResumeState {
            url,
            total,
            ranges,
            done,
            etag: self.etag.lock().unwrap().clone(),
            hashes,
        };
        let json = match serde_json::to_string(&payload) {
            Ok(j) => j,
            Err(e) => {
                self.log(format!("存档序列化失败：{e}"));
                return;
            }
        };
        let tmp = path.with_extension(format!(
            "dshresume.{}.{}.tmp",
            std::process::id(),
            now_millis()
        ));
        let r = (|| -> std::io::Result<()> {
            // 先刷新数据，再刊出引用这些数据的存档。
            if !payload.done.is_empty() {
                let dest = self.dest.lock().unwrap().clone();
                OpenOptions::new().write(true).open(dest)?.sync_all()?;
            }
            let mut f = File::create_new(&tmp)?;
            f.write_all(json.as_bytes())?;
            f.sync_all()?;
            drop(f);
            fs::rename(&tmp, &path)?;
            Ok(())
        })();
        if let Err(e) = r {
            self.log(format!("存档写入失败：{e}"));
        } else {
            saving.1 = Some(revision);
        }
    }

    fn drop_state(&self) {
        *self.state.lock().unwrap() = None;
        let p = self.state_path();
        match fs::remove_file(&p) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => self.log(format!("存档删除失败：{e}")),
        }
    }

    /// 读回上次进度。任何一项对不上就当没有——宁可重下，也不拼出一份坏文件。
    fn load_state(&self, repair: bool) -> bool {
        let path = self.state_path();
        let dest = self.dest.lock().unwrap().clone();
        let meta_total = self.meta.lock().unwrap().total;
        let text = match fs::read_to_string(&path) {
            Ok(t) => t,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return false,
            Err(e) => {
                self.log(format!("存档读不出来（{e}），从头下载"));
                return false;
            }
        };
        let mut saved: ResumeState = match serde_json::from_str(&text) {
            Ok(s) => s,
            Err(e) => {
                self.log(format!("存档格式不对（{e}），从头下载"));
                return false;
            }
        };
        let Ok(size) = fs::metadata(&dest).map(|m| m.len()) else {
            return false;
        };
        let size_ok = size == saved.total || (repair && size < saved.total);
        if saved.etag.is_none() || saved.etag != *self.etag.lock().unwrap() {
            return false;
        }
        if saved.url != self.cfg.url
            || saved.total != meta_total
            || saved.total == 0
            || !size_ok
            || !ranges_cover(saved.total, &saved.ranges)
        {
            self.log("存档对不上（地址/大小/文件已变），从头下载");
            return false;
        }
        let mut done_idx = vec![false; saved.ranges.len()];
        let mut done_bytes = 0u64;
        let Ok(mut f) = File::open(&dest) else {
            return false;
        };
        let mut buf = vec![0; BUF];
        let mut damaged = size != saved.total;
        saved.done.sort_unstable();
        if saved.done.windows(2).any(|w| w[0] == w[1]) {
            return false;
        }
        for &i in &saved.done {
            let Some(&(a, b)) = saved.ranges.get(i) else {
                return false;
            };
            if done_idx[i] || b < a || b >= saved.total || self.halt() {
                return false;
            }
            let Some(expected) = saved.hashes.get(&i) else {
                return false;
            };
            if b >= size {
                damaged = true;
                continue;
            }
            if f.seek(SeekFrom::Start(a)).is_err() {
                return false;
            }
            let mut digest = Sha256::new();
            let mut left = b - a + 1;
            while left > 0 {
                if self.halt() {
                    return false;
                }
                let n = left.min(BUF as u64) as usize;
                if f.read_exact(&mut buf[..n]).is_err() {
                    return false;
                }
                digest.update(&buf[..n]);
                self.checked_bytes.fetch_add(n as u64, Ordering::Relaxed);
                left -= n as u64;
            }
            if format!("{:x}", digest.finalize()) != *expected {
                damaged = true;
                continue;
            }
            done_idx[i] = true;
            done_bytes += b - a + 1;
        }
        if damaged {
            if !repair || self.halt() {
                return false;
            }
            let fresh = dest.with_extension("dshpart.repair");
            if state_path_for(&fresh).exists() {
                return false;
            }
            // 独立修复副本。复制时再校验一次，避免读取期间原文件变化。
            let result = (|| -> std::io::Result<()> {
                let mut out = File::create_new(&fresh)?;
                out.set_len(saved.total)?;
                for &i in &saved.done {
                    if !done_idx[i] {
                        continue;
                    }
                    let (a, b) = saved.ranges[i];
                    f.seek(SeekFrom::Start(a))?;
                    out.seek(SeekFrom::Start(a))?;
                    let mut digest = Sha256::new();
                    let mut left = b - a + 1;
                    while left > 0 {
                        if self.halt() {
                            return Err(std::io::ErrorKind::Interrupted.into());
                        }
                        let n = left.min(BUF as u64) as usize;
                        f.read_exact(&mut buf[..n])?;
                        digest.update(&buf[..n]);
                        out.write_all(&buf[..n])?;
                        self.checked_bytes.fetch_add(n as u64, Ordering::Relaxed);
                        left -= n as u64;
                    }
                    if format!("{:x}", digest.finalize()) != saved.hashes[&i] {
                        return Err(std::io::ErrorKind::InvalidData.into());
                    }
                }
                out.sync_all()
            })();
            if let Err(e) = result {
                self.log(format!("创建修复副本失败，原数据已保留：{e}"));
                return false;
            }
            saved.done.retain(|&i| done_idx[i]);
            saved.hashes.retain(|&i, _| done_idx.get(i) == Some(&true));
            *self.dest.lock().unwrap() = fresh;
            self.owned.store(true, Ordering::SeqCst);
            self.log("发现受损分块，原文件与存档已保留，将在副本中补齐缺失区间");
        }
        let pending: VecDeque<usize> = (0..saved.ranges.len()).filter(|i| !done_idx[*i]).collect();
        {
            let mut st = self.st.lock().unwrap();
            st.ranges = saved.ranges.clone();
            st.done_idx = done_idx;
            st.hashes = saved.hashes.clone();
            st.done_bytes = done_bytes;
            st.recovered = done_bytes;
            st.pending = pending;
        }
        self.log(format!(
            "接上次继续：已恢复 {}，还需下载 {}",
            human(done_bytes),
            human(meta_total - done_bytes)
        ));
        *self.state.lock().unwrap() = Some(saved);
        if damaged {
            self.save_state(true);
        }
        true
    }

    // ---------------------------------------------------------------- 网络
    #[allow(clippy::type_complexity)]
    fn open_range(
        &self,
        start: Option<u64>,
        end: Option<u64>,
        timeout: Option<Duration>,
    ) -> Res<(
        u16,
        Option<String>,
        Option<String>,
        Option<u64>,
        Box<dyn Read + Send + Sync>,
    )> {
        let url = self.url.lock().unwrap().clone();
        self.open_range_at(&url, start, end, timeout)
    }

    /// 同 [`Inner::open_range`]，但地址由调用方给 —— 自动选源时每个分块连的实例可能不同。
    #[allow(clippy::type_complexity)]
    fn open_range_at(
        &self,
        url: &str,
        start: Option<u64>,
        end: Option<u64>,
        timeout: Option<Duration>,
    ) -> Res<(
        u16,
        Option<String>,
        Option<String>,
        Option<u64>,
        Box<dyn Read + Send + Sync>,
    )> {
        // 尾段换节点时用"最终地址 + 备用主机"发请求：签名参数在查询串里，必须原样保留
        let target = self.request_target(url);
        let ua = self.ua.lock().unwrap().clone();
        let mut req = self
            .agent_for_request()
            .get(&target)
            .set("User-Agent", &ua)
            .set("Accept-Encoding", "identity");
        // 只在"试候选来源"时用短超时：死地址要尽快跳过，不能让用户干等 20 秒
        if let Some(t) = timeout {
            req = req.timeout(t);
        }
        if let Some(c) = self.cfg.cookie.as_ref().filter(|c| !c.is_empty()) {
            req = req.set("Cookie", c);
        }
        if let Some(r) = self.cfg.referrer.as_ref().filter(|r| !r.is_empty()) {
            req = req.set("Referer", r);
        }
        if let (Some(s), Some(e)) = (start, end) {
            req = req.set("Range", &format!("bytes={}-{}", s, e));
        }
        let resp = match req.call() {
            Ok(r) => r,
            // 416/404 等也要把头部交给调用方判断
            Err(ureq::Error::Status(code, r)) => {
                let cr = r.header("Content-Range").map(|s| s.to_string());
                let cd = r.header("Content-Disposition").map(|s| s.to_string());
                let cl = r.header("Content-Length").and_then(|v| v.parse().ok());
                return Ok((code, cr, cd, cl, Box::new(std::io::empty())));
            }
            Err(e) => return Err(format!("{e}")),
        };
        let status = resp.status();
        if timeout.is_none() && (200..300).contains(&status) {
            let tag = resp
                .header("ETag")
                .map(str::trim)
                .filter(|t| t.starts_with('"') && t.ends_with('"') && t.len() > 1)
                .map(str::to_owned);
            let mut known = self.etag.lock().unwrap();
            if self.meta.lock().unwrap().name.is_empty() {
                *known = tag;
            } else if known.is_some() && *known != tag {
                return Err("远端文件版本变化，停止写入".into());
            }
        }
        // 记住跟完跳转后的最终地址：尾段换节点只能换主机，路径和签名参数都在这儿。
        // 只在"没强制换节点"时记 —— 否则会把备用节点的地址当成原始地址。
        if self.forced_host.lock().unwrap().is_none() {
            *self.final_url.lock().unwrap() = Some(resp.get_url().to_string());
            *self.final_source.lock().unwrap() = Some(url.to_string());
        }
        let cr = resp.header("Content-Range").map(|s| s.to_string());
        let cd = resp.header("Content-Disposition").map(|s| s.to_string());
        let cl = resp
            .header("Content-Length")
            .and_then(|v| v.parse::<u64>().ok());
        Ok((status, cr, cd, cl, resp.into_reader()))
    }

    /// 只发探测请求，绝不读 body（忽略 Range 的服务器会返回整个文件）。
    fn probe_only(
        &self,
        start: Option<u64>,
        end: Option<u64>,
    ) -> Res<(u16, Option<String>, Option<String>, Option<u64>)> {
        let (status, cr, cd, cl, reader) = self.open_range(start, end, None)?;
        drop(reader);
        Ok((status, cr, cd, cl))
    }

    /// 某个地址能不能用（`bytes=1-1` + 短超时）。判据是"这台服务器有没有应答"，不是"答得好不好"
    /// —— **403 也算通**（那是 UA 的问题，交给 UA 梯队）。404/410 表示它没有这个文件。
    /// 两套机制管的是不同故障：这里管"连不上/超时"，那边管"被拒"。
    fn source_alive_at(&self, url: &str) -> Res<bool> {
        let (status, _, _, _, reader) =
            self.open_range_at(url, Some(1), Some(1), Some(SOURCE_TRIAGE_TIMEOUT))?;
        drop(reader);
        Ok(!matches!(status, 404 | 410) && status < 500)
    }

    /// 开工筛活：把**每个**候选都探一遍，记下死活，选出第一个（按候选顺序）可用的。
    ///
    /// 为什么要把候选全探完，而不是"第一个能应答就复工"：分块是**并发**散到各候选上的，
    /// 没验证过的候选一旦是死的，就会有若干分块白等 20 秒 TCP 超时 —— 实测一个 1.7 KB 的
    /// 下载因此拖到 60 秒。多花几秒探完，换来后面一个死候选都不碰；顺带 `dl --probe-only`
    /// 才能如实报出"每条路通不通"。
    ///
    /// 探活是**并发**的（每个候选一个线程）：这几个候选是不同域名，握手互相重叠才不浪费
    /// ——串行探 4 个实测 13.7 秒，并发后是其中最长的那一个。
    /// ⚠️ 与 `tunnel.rs` 里"并行探测会被 GitHub 当扫描"那条不冲突：这里最多 4 个**不同域名**，
    /// 不是对同一地址段一口气发十几个 TLS 握手。
    ///
    /// 只有一个候选（非 GitHub 链接）时**不探**，行为与加这个功能之前完全一致。
    fn pick_source(&self) -> Res<()> {
        if self.cfg.sources.len() <= 1 {
            if let Some(s) = self.cfg.sources.first() {
                *self.url.lock().unwrap() = s.url.clone();
            }
            return Ok(());
        }
        let n = self.cfg.sources.len();
        let results: Vec<Res<bool>> = thread::scope(|scope| {
            let handles: Vec<_> = self
                .cfg
                .sources
                .iter()
                .map(|s| scope.spawn(move || self.source_alive_at(&s.url)))
                .collect();
            handles
                .into_iter()
                .map(|h| {
                    h.join()
                        .unwrap_or_else(|_| Err("探活线程异常退出".to_string()))
                })
                .collect()
        });

        let mut first_alive: Option<usize> = None;
        let mut last_err = String::new();
        for (i, r) in results.into_iter().enumerate() {
            let label = &self.cfg.sources[i].label;
            match r {
                Ok(true) => {
                    if first_alive.is_none() {
                        first_alive = Some(i);
                        *self.pick.lock().unwrap() = i;
                        if i > 0 {
                            self.log(format!("原来源不通，已自动换源：{label}"));
                        }
                    } else {
                        self.log(format!("来源 {label} 也能用"));
                    }
                }
                Ok(false) => {
                    self.mark_src_dead(i);
                    self.log(format!("来源 {label} 拿不到这个文件，换下一个"));
                }
                Err(e) => {
                    self.mark_src_dead(i);
                    last_err = e.clone();
                    self.log(format!("来源 {label} 连不上（{e}），换下一个"));
                }
            }
        }
        match first_alive {
            Some(i) => {
                *self.url.lock().unwrap() = self.cfg.sources[i].url.clone();
                if i == 0 {
                    // 让用户看见"这次是从哪儿拿的"——这是自动选源全部的可观测之处
                    self.log(format!(
                        "下载来源：{}（共 {} 个备选）",
                        self.cfg.sources[i].label, n
                    ));
                }
                Ok(())
            }
            None => Err(format!(
                "所有来源都试过了，还是拿不到这个文件（{} 个候选）{}",
                n,
                if last_err.is_empty() {
                    String::new()
                } else {
                    format!("。最后一个错误：{last_err}")
                }
            )),
        }
    }

    /// 把一个候选标成"不可用"。只影响后续分块挑镜像，已经在跑的分块不受影响。
    fn mark_src_dead(&self, i: usize) {
        self.note_anomaly();
        if let Some(d) = self.dead_src.lock().unwrap().get_mut(i) {
            *d = true;
        }
    }

    /// 本块这一次用**第几个候选**。
    ///
    /// 只在"活着的"候选里轮转（开工筛活时死掉的先跳过）。轮转键是
    /// `(开工下标 + 分块号 + 失败次数)`：
    /// - 分块号错开 → 并发的分块**同时跑不同实例**，总量接近几个实例之和。公共实例是
    ///   按 IP/流量限速的（实测单实例跑到 700MB 后从 3.5MB/s 掉到 0.9MB/s 且不恢复，
    ///   而连接数早到顶了，加压救不回来）；
    /// - 失败次数递增 → 同一块失败后自动换下一个实例。
    fn src_for(&self, chunk_idx: usize, attempt: u32) -> usize {
        let n = self.cfg.sources.len();
        if n == 0 {
            return 0;
        }
        let live: Vec<usize> = {
            let dead = self.dead_src.lock().unwrap();
            (0..n)
                .filter(|i| !dead.get(*i).copied().unwrap_or(false))
                .collect()
        };
        if live.is_empty() {
            // 全被判死了（筛活可能误判）就退回第一个候选，总比一块都不下来强
            return 0;
        }
        let base = *self.pick.lock().unwrap();
        live[rotate_pick(base, chunk_idx, attempt, live.len())]
    }

    /// 本块这一次该连的地址；`None` = 只有一个"原地址"候选（非 GitHub 链接，行为不变）。
    fn src_for_attempt(&self, chunk_idx: usize, attempt: u32) -> (Option<usize>, String) {
        if self.cfg.sources.is_empty() {
            return (None, self.url.lock().unwrap().clone());
        }
        let i = self.src_for(chunk_idx, attempt);
        (Some(i), self.cfg.sources[i].url.clone())
    }

    fn do_probe(&self) -> Res<ProbeInfo> {
        // 先选源：github.com 这类"时通时不通"的地址，死磕一个候选就是在赌运气
        self.pick_source()?;

        // 用户显式指定了 UA：只用它。被拒就如实报错，不偷偷换（换了用户会以为自己的设置生效了）。
        if self.cfg.ua.is_some() {
            let (info, first) = self.probe_once()?;
            if ua_rejected(first) {
                return Err(format!(
                    "服务器拒绝了指定的 User-Agent（HTTP {first}）。这个站点可能只认某种 UA，\
                     把 UA 留空用「自动」再试一次。"
                ));
            }
            return Ok(info);
        }

        // 自动模式：按梯队试，第一个没被拒的就是它。
        // 代价可控：只有在被拒时才会多发一次探测请求。
        let last = UA_LADDER.len() - 1;
        for (i, cand) in UA_LADDER.iter().enumerate() {
            if i > 0 {
                *self.ua.lock().unwrap() = (*cand).to_string();
            }
            let (info, first) = self.probe_once()?;
            if !ua_rejected(first) {
                if i > 0 {
                    self.log(format!("已改用 {} 探测成功", short_ua(cand)));
                }
                return Ok(info);
            }
            if i < last {
                self.note_anomaly();
                self.log(format!(
                    "目标站点对 {} 返回 HTTP {first}，换下一个 User-Agent 重试",
                    short_ua(cand)
                ));
            } else {
                return Err(format!(
                    "服务器拒绝了所有候选 User-Agent（HTTP {first}）。可能是站点按 UA 拦截，\
                     也可能需要 Cookie/Referer，或该地区不可用；可以在界面里手动指定一个 UA 再试。"
                ));
            }
        }
        unreachable!("UA_LADDER 非空")
    }

    /// 用**当前** UA 走一遍探测流程。
    ///
    /// 第二个返回值是"第一个请求看到的状态码"——探测逻辑本身对 403 是无感的（它只关心
    /// 是否 206/416/200），所以要把状态码带出来，让调用方判断该不该换 UA。
    fn probe_once(&self) -> Res<(ProbeInfo, u16)> {
        // 首选 bytes=1-1：0-0 无法区分"支持 Range 并返回首字节"与"忽略 Range 返回全量"。
        let (s1, cr1, cd1, cl1) = self.probe_only(Some(1), Some(1))?;
        if s1 == 206 {
            if let Some(total) = cr1.as_deref().and_then(total_from_content_range) {
                return Ok((
                    ProbeInfo {
                        name: guess_name(&self.url.lock().unwrap().clone(), cd1.as_deref()),
                        total,
                        supports_range: true,
                    },
                    s1,
                ));
            }
        }
        // 回落 bytes=0-0，兼容只接受从 0 开始 Range 的服务器
        let (s2, cr2, cd2, cl2) = self.probe_only(Some(0), Some(0))?;
        let name = guess_name(
            &self.url.lock().unwrap().clone(),
            cd2.as_deref().or(cd1.as_deref()),
        );
        if s2 == 206 {
            if let Some(total) = cr2.as_deref().and_then(total_from_content_range) {
                return Ok((
                    ProbeInfo {
                        name,
                        total,
                        supports_range: true,
                    },
                    s1,
                ));
            }
        }
        // 416 的 Content-Range 形如 `bytes */1234`，同样能拿到总大小
        if s1 == 416 || s2 == 416 {
            if let Some(total) = cr2
                .as_deref()
                .or(cr1.as_deref())
                .and_then(total_from_content_range)
            {
                return Ok((
                    ProbeInfo {
                        name,
                        total,
                        supports_range: true,
                    },
                    s1,
                ));
            }
        }

        // 兜底：有些服务器**对带 Range 的请求直接 403**，而且响应是 chunked、连
        // Content-Length 都不给。这时再发一次**不带 Range** 的普通请求，至少把文件大小
        // 问出来 —— 否则界面只能显示"大小未知"，进度条也就没有分母。
        //
        // 注意别把这条当成"清华镜像 403"的解释：实测那是**按 UA 版本号拉黑**（见 UA_CHROME
        // 的注释），跟 Range 无关。这里是另一类服务器。
        let mut total = cl2
            .filter(|_| s2 == 200)
            .or(cl1.filter(|_| s1 == 200))
            .unwrap_or(0);
        if total == 0 {
            if let Ok((200, _cr, _cd, cl3)) = self.probe_only(None, None) {
                total = cl3.unwrap_or(0);
            }
        }

        // 两种 403 必须区分开，否则会把"只拦 Range 的服务器"误判成"拦 UA"：
        //   - 普通 GET 能给回大小 → 服务器是通的，403 只是针对 Range → 不该换 UA（返回 200）
        //   - 三种请求全被拒、什么也没问到 → 才当作 UA 被拦（返回 403，让调用方换下一个）
        // 实测这类"拦 Range"的服务器确实存在（离线回归测试 Mode::RangeBlocked 复刻的就是它）。
        let blocked = ua_rejected(s1) && ua_rejected(s2) && total == 0;
        let first = if blocked { s1 } else { 200 };
        Ok((
            ProbeInfo {
                name,
                total,
                supports_range: false,
            },
            first,
        ))
    }
}

/// 日志里用的短标签：不打一整串 UA，也不泄露用户的其它设置。
fn short_ua(ua: &str) -> String {
    if let Some(v) = ua.strip_prefix("Mozilla/5.0") {
        if let Some(i) = v.find("Chrome/") {
            return format!("Chrome {}", v[i + 7..].split('.').next().unwrap_or(""));
        }
        if let Some(i) = v.find("Firefox/") {
            return format!("Firefox {}", v[i + 8..].split('.').next().unwrap_or(""));
        }
        return "浏览器 UA".to_string();
    }
    ua.chars().take(24).collect()
}

pub struct Engine {
    inner: Arc<Inner>,
}

impl Engine {
    /// Choose a free final path. Resume only a matching version of our staging file.
    pub fn prepare_output(&self, dir: &Path, name: &str) -> Res<PathBuf> {
        let base = crate::util::sanitize_name(
            Path::new(name)
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("download.bin"),
        );
        let p = Path::new(&base);
        let stem = p.file_stem().unwrap_or_default().to_string_lossy();
        let ext = p
            .extension()
            .map(|e| format!(".{}", e.to_string_lossy()))
            .unwrap_or_default();
        let info = self.probe_info();
        let mut first_free = None;
        for i in 0..=10000 {
            let file = if i == 0 {
                base.clone()
            } else {
                format!("{stem}({i}){ext}")
            };
            let dest = dir.join(&file);
            let part = dir.join(format!("{file}.dshpart"));
            let repair = part.with_extension("dshpart.repair");
            let part = if repair.exists() || state_path_for(&repair).exists() {
                repair
            } else {
                part
            };
            let state = state_path_for(&part);
            if dest.exists() || state_path_for(&dest).exists() {
                continue;
            }
            if !part.exists() && !state.exists() {
                first_free = Some((part, dest));
                break;
            }
            if self.inner.cfg.resume && info.supports_range && part.is_file() {
                if let Some(old) = fs::read(&state)
                    .ok()
                    .and_then(|b| serde_json::from_slice::<ResumeState>(&b).ok())
                {
                    if old.url == self.inner.cfg.url
                        && old.total == info.total
                        && old.etag.is_some()
                        && old.etag == *self.inner.etag.lock().unwrap()
                        && ranges_cover(old.total, &old.ranges)
                    {
                        first_free = Some((part, dest));
                        break;
                    }
                }
            }
            self.inner.log("旧文件无法确认版本，保留并另存".to_string());
        }
        let (part, dest) = first_free.ok_or("没有可用文件名")?;
        self.set_dest(part);
        Ok(dest)
    }
    fn report_complete(&self) {
        let mut last = self.inner.snapshot();
        last.speed_bps = 0.0;
        last.active = 0;
        (self.inner.on_event)(Event::Progress(last));
    }
    pub fn run_to(&self, dest: &Path) -> Res<Outcome> {
        let mut staging = dest.as_os_str().to_owned();
        staging.push(".dshpart");
        let repair = self.dest() == Path::new(&staging);
        let outcome = self.run_checked(repair)?;
        if matches!(outcome, Outcome::Completed) {
            publish(&self.dest(), dest)
                .map_err(|e| format!("保留临时文件，无法提交到 {}：{e}", dest.display()))?;
            if self.inner.state.lock().unwrap().is_some() {
                self.inner.drop_state();
            }
            self.report_complete();
        }
        Ok(outcome)
    }
    pub fn can_resume(&self) -> bool {
        self.inner.state.lock().unwrap().is_some()
            && self.inner.etag.lock().unwrap().is_some()
            && self.dest().is_file()
            && self.state_path().is_file()
    }

    pub fn new(mut cfg: Config, on_event: EventFn) -> Res<Engine> {
        // 信任边界：Cookie 和 User-Agent 是从界面直接拿的用户输入，最终会进请求头。
        // 换行会被当成"头结束"，也就是 HTTP 头注入（请求拆分），必须在这里挡掉 ——
        // 放在引擎而不是各个调用方，是为了以后新增调用方时不会漏。
        if let Some(raw) = cfg.cookie.as_deref() {
            cfg.cookie = clean_header_value(raw)
                .map_err(|e| format!("Cookie 有问题：{e}（是不是复制时带了换行？）"))?;
        }
        if let Some(raw) = cfg.ua.as_deref() {
            cfg.ua = clean_header_value(raw)
                .map_err(|e| format!("User-Agent 有问题：{e}（是不是复制时带了换行？）"))?;
        }
        // 来源页也要过同一道关：它同样直接来自界面/扩展，会进请求头
        if let Some(raw) = cfg.referrer.as_deref() {
            cfg.referrer = match clean_header_value(raw) {
                Ok(Some(v)) if v.starts_with("http://") || v.starts_with("https://") => Some(v),
                Ok(_) => None, // 不是个正经网址就当没有，别往请求头里塞奇怪东西
                Err(e) => return Err(format!("来源页有问题：{e}")),
            };
        }
        let ua = match cfg.ua.as_deref() {
            Some(u) => u.to_string(),
            // 自动模式先按首选走；被拒时由探测阶段换下一个
            None => UA_CHROME.to_string(),
        };

        // 两套 agent：正常一档 + 连续连不上之后的短超时一档。除了连接超时完全一样。
        //
        // 用闭包而不是写两遍：TLS 那段一旦分叉，迟早只改一处（这个项目已经栽过一次
        // "同一个 UA 串在两处各写一份"的同类问题）。
        let make_agent = |connect_timeout: Duration| -> Res<ureq::Agent> {
            let mut builder = ureq::AgentBuilder::new()
                .timeout_connect(connect_timeout)
                .timeout_read(Duration::from_secs(30));

            // 必须显式配置 TLS 连接器。
            //
            // ureq 2.x 里 `native-tls` **只是一个适配器，永远不会成为默认后端**（默认只有
            // rustls）。所以光在 Cargo.toml 里开 `ureq/native-tls` 是不够的：任何 https 请求
            // 都会在运行时失败（`no TLS backend is configured`）。而且这个坑纯 HTTP 的测试
            // 测不出来 —— 见 tests/https_live.rs。
            //
            // 用 SChannel（native-tls）而不是 rustls：走 Windows 系统证书库，也不需要
            // nasm/C 工具链去构建 ring。
            #[cfg(feature = "tls")]
            {
                let connector = ureq::native_tls::TlsConnector::new()
                    .map_err(|e| format!("初始化 TLS（SChannel）失败：{e}"))?;
                builder = builder.tls_connector(Arc::new(connector));
            }

            if let Some(p) = cfg.proxy.as_ref().filter(|p| !p.is_empty()) {
                let proxy =
                    ureq::Proxy::new(p.clone()).map_err(|e| format!("代理地址无效：{e}"))?;
                builder = builder.proxy(proxy);
            }
            Ok(builder.build())
        };
        let agent = make_agent(CONNECT_TIMEOUT)?;
        let agent_fast = make_agent(CONNECT_TIMEOUT_FAST)?;
        let dest = cfg.dest.clone();
        // 没给候选来源就退化成"只有原地址"这一个候选，后续逻辑与加这个功能之前完全一致
        let url = cfg
            .sources
            .first()
            .map(|s| s.url.clone())
            .unwrap_or_else(|| cfg.url.clone());
        let n_src = cfg.sources.len();
        Ok(Engine {
            inner: Arc::new(Inner {
                cfg,
                agent,
                agent_fast,
                gate: Gate::new(1), // 先单连接实测基线，再由 ramp 放行更多
                allowed: AtomicUsize::new(1),
                st: Mutex::new(Shared::default()),
                meta: Mutex::new(Meta::default()),
                cancel: AtomicBool::new(false),
                stop: AtomicBool::new(false),
                on_event,
                state: Mutex::new(None),
                etag: Mutex::new(None),
                saving: Mutex::new((Instant::now() - STATE_THROTTLE, None)),
                owned: AtomicBool::new(false),
                checked_bytes: AtomicU64::new(0),
                base_bps: Mutex::new(0.0),
                dest: Mutex::new(dest),
                ua: Mutex::new(ua),
                url: Mutex::new(url),
                peak_bps: Mutex::new(0.0),
                dead_src: Mutex::new(vec![false; n_src]),
                pick: Mutex::new(0),
                conn_fails: AtomicUsize::new(0),
                last_conn_fail: Mutex::new(Instant::now() - CONN_FAIL_WINDOW),
                fast_connect: AtomicBool::new(false),
                ramp_disabled: AtomicBool::new(false),
                anomalies: AtomicUsize::new(0),
                final_url: Mutex::new(None),
                final_source: Mutex::new(None),
                forced_host: Mutex::new(None),
                host_idx: AtomicUsize::new(0),
                cooling: AtomicBool::new(false),
                cooldowns_left: AtomicUsize::new(MAX_COOLDOWNS),
                peak_seen: Mutex::new(0.0),
                dead_hosts: Mutex::new(Vec::new()),
                slow_reconnect_at: AtomicU64::new(0),
                throttled_until: AtomicU64::new(0),
                throttle_rounds: AtomicUsize::new(0),
            }),
        })
    }

    pub fn dest(&self) -> PathBuf {
        self.inner.dest.lock().unwrap().clone()
    }

    /// 探到真名之后改目标路径（必须在 `run()` 之前调用）。
    pub fn set_dest(&self, p: PathBuf) {
        *self.inner.dest.lock().unwrap() = p;
    }

    pub fn state_path(&self) -> PathBuf {
        self.inner.state_path()
    }

    pub fn cancel(&self) {
        self.inner.cancel.store(true, Ordering::SeqCst);
        // 唤醒所有还堵在门上的工作线程，否则 join 会等死
        // （`unblock_all` 顺带解掉并发上限，否则刹车之后被挡住的那批永远醒不来）
        self.inner.gate.unblock_all();
    }

    pub fn is_cancelled(&self) -> bool {
        self.inner.cancel.load(Ordering::SeqCst)
    }

    pub fn stats(&self) -> Stats {
        let mut s = self.inner.snapshot();
        s.speed_bps = self.inner.rate_window(3.0);
        s
    }

    /// 探测：文件名、总大小、是否支持分块。结果会记住，`run()` 不会重复探测。
    pub fn probe(&self) -> Res<ProbeInfo> {
        let info = self.inner.do_probe()?;
        {
            let mut m = self.inner.meta.lock().unwrap();
            m.name = info.name.clone();
            m.total = info.total;
            m.supports_range = info.supports_range;
        }
        Ok(info)
    }

    pub fn probe_info(&self) -> ProbeInfo {
        let m = self.inner.meta.lock().unwrap();
        ProbeInfo {
            name: m.name.clone(),
            total: m.total,
            supports_range: m.supports_range,
        }
    }

    /// 开工筛活的结果：每条候选是（标签, 还能不能用）。
    ///
    /// 给命令行/AI 看"这次到底哪几条路活着"。必须在 `probe()` 之后调用才有意义
    /// —— 探活就是在那儿做的。
    pub fn source_health(&self) -> Vec<(String, bool)> {
        let dead = self.inner.dead_src.lock().unwrap();
        self.inner
            .cfg
            .sources
            .iter()
            .enumerate()
            .map(|(i, s)| (s.label.clone(), !dead.get(i).copied().unwrap_or(false)))
            .collect()
    }

    /// 分成几块。
    ///
    /// 原来无条件 `max(max_conn)`：一个 1.7 KB 的文件被切成 32 块、每块 55 字节 —— 32 个请求，
    /// 就有 32 次撞上慢/死镜像的机会（实测把一次 1.7 KB 的下载拖到 **60 秒**）。现在"强制多块"
    /// 只在文件够大时生效：保证每块不小于 `MIN_CHUNK`。
    fn sample_wait(&self, d: Duration) {
        let t = Instant::now();
        while t.elapsed() < d && !self.inner.halt() && !self.finished() {
            self.inner
                .rest(d.saturating_sub(t.elapsed()).min(Duration::from_millis(30)));
        }
    }
    pub fn owns_partial(&self) -> bool {
        self.inner.owned.load(Ordering::SeqCst)
    }

    /// 仅供看门狗判断本地校验是否推进，不计入网络下载量。
    pub fn checked_bytes(&self) -> u64 {
        self.inner.checked_bytes.load(Ordering::Relaxed)
    }

    fn chunk_count(&self, total: u64) -> u64 {
        const MIN_CHUNK: u64 = 256 * 1024;
        let by_size = total.div_ceil(self.inner.cfg.chunk_bytes.max(1));
        let by_min = (total / MIN_CHUNK)
            .max(1)
            .min(self.inner.cfg.max_conn as u64);
        by_size.max(by_min).min(2048)
    }

    pub fn run(&self) -> Res<Outcome> {
        let result = self.run_checked(false);
        if matches!(result, Ok(Outcome::Completed)) && self.inner.state.lock().unwrap().is_some() {
            self.inner.drop_state();
        }
        if matches!(result, Ok(Outcome::Completed)) {
            self.report_complete();
        }
        result
    }
    fn run_checked(&self, repair: bool) -> Res<Outcome> {
        let info = if self.probe_info().name.is_empty() {
            self.probe()?
        } else {
            self.probe_info()
        };
        self.inner.log(format!("目标：{}", info.name));
        self.inner.log(format!(
            "大小 {}，服务器{}分块",
            if info.total > 0 {
                human(info.total)
            } else {
                "未知".into()
            },
            if info.supports_range { "" } else { "不" }
        ));

        if self.is_cancelled() {
            return Ok(Outcome::Cancelled);
        }
        let chunked = info.total > 0 && info.supports_range;
        if chunked {
            self.run_chunked(info.total, repair)?;
        } else {
            self.run_single(info.total)?;
        }

        let err = self.inner.st.lock().unwrap().err.clone();
        match err {
            Some(e) => Err(e),
            None if self.is_cancelled() => Ok(Outcome::Cancelled),
            None => {
                // 先把进度钉到 100%：monitor 是 250ms 一跳，最后一跳可能停在 99.9%，
                // 而它随即就收工了 —— 不补的话界面会一直显示"99.9% / 加速 0.1×"，
                // 让人以为还差一点（实测被问过两次）。
                let last = self.inner.snapshot();
                let dest = self.dest();
                let f = OpenOptions::new()
                    .write(true)
                    .open(&dest)
                    .map_err(|e| e.to_string())?;
                f.sync_all().map_err(|e| format!("写入未完成：{e}"))?;
                let len = f.metadata().map_err(|e| e.to_string())?.len();
                if len != last.total || last.done != last.total {
                    return Err(format!("长度校验失败：应有 {}，实际 {len}", last.total));
                }
                if chunked {
                    let st = self.inner.st.lock().unwrap();
                    if st.done_idx.is_empty()
                        || !st.done_idx.iter().all(|x| *x)
                        || !ranges_cover(last.total, &st.ranges)
                    {
                        return Err("分块不完整".into());
                    }
                }
                let n = self.inner.anomalies.load(Ordering::SeqCst);
                if n > 0 {
                    verify_after_trouble(&self.inner, n)?;
                }
                if self.is_cancelled() {
                    return Ok(Outcome::Cancelled);
                }

                Ok(Outcome::Completed)
            }
        }
    }

    fn run_chunked(&self, total: u64, repair: bool) -> Res<()> {
        let resumed = self.inner.cfg.resume && self.inner.load_state(repair);
        if self.is_cancelled() {
            return Ok(());
        }
        if !resumed && self.state_path().exists() {
            return Err("存档无法验证，已保留原文件和存档，请换名下载".into());
        }
        if !resumed {
            let dest = self.inner.dest.lock().unwrap().clone();
            if let Some(parent) = dest.parent() {
                if !parent.as_os_str().is_empty() {
                    fs::create_dir_all(parent).map_err(|e| format!("建目录失败：{e}"))?;
                }
            }
            File::create_new(&dest)
                .and_then(|f| f.set_len(total))
                .map_err(|e| format!("预分配失败：{e}"))?;
            self.inner.owned.store(true, Ordering::SeqCst);
            let ranges = split_ranges(total, self.chunk_count(total));
            let n = ranges.len();
            {
                let mut sh = self.inner.st.lock().unwrap();
                sh.ranges = ranges.clone();
                sh.done_idx = vec![false; n];
                sh.done_bytes = 0;
                sh.pending = (0..n).collect();
            }
            *self.inner.state.lock().unwrap() = Some(ResumeState {
                url: self.inner.cfg.url.clone(),
                total,
                ranges,
                done: Vec::new(),
                etag: self.inner.etag.lock().unwrap().clone(),
                hashes: Default::default(),
            });
            self.inner.save_state(true);
        }
        self.inner.record(); // 种零点，否则第一个测速窗口为空会报 0

        let pending_len = self.inner.st.lock().unwrap().pending.len();
        if pending_len == 0 {
            self.inner.log("没有待下的分块");

            return Ok(());
        }
        let workers = pending_len.min(self.inner.cfg.max_conn);
        let monitor = {
            let inner = Arc::clone(&self.inner);
            thread::spawn(move || monitor_loop(inner))
        };
        let mut handles = Vec::with_capacity(workers);
        for _ in 0..workers {
            let inner = Arc::clone(&self.inner);
            handles.push(thread::spawn(move || worker_loop(inner)));
        }

        self.sample_wait(Duration::from_secs_f64(self.inner.cfg.probe_sec.max(0.0)));
        if self.inner.st.lock().unwrap().err.is_none() && !self.is_cancelled() {
            self.ramp();
        }
        // 工作线程会把队列跑空后自然退出（每个线程退出前都归还许可），所以直接 join 不会死等
        for h in handles {
            if h.join().is_err() {
                self.inner.fail("下载线程异常退出");
            }
        }

        self.inner.stop.store(true, Ordering::SeqCst);
        monitor.thread().unpark();
        if monitor.join().is_err() {
            self.inner.fail("监控线程异常退出");
        }

        if self.inner.st.lock().unwrap().err.is_some() || self.is_cancelled() {
            self.inner.save_state(true);
            self.inner.log(if self.can_resume() {
                "已保存进度，下次将校验后续传"
            } else {
                "缺少可验证的存档或远端版本，已保留临时文件，下次另存"
            });
        } else {
            self.inner.save_state(true);
        }

        Ok(())
    }

    /// 不支持分块（或大小未知）时的老实做法：一条连接顺序写。
    fn run_single(&self, total: u64) -> Res<()> {
        self.inner.log("单连接顺序下载…");
        self.inner.record();
        let dest = self.inner.dest.lock().unwrap().clone();
        if let Some(parent) = dest.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent).map_err(|e| format!("建目录失败：{e}"))?;
            }
        }
        if self.dest().exists() || self.state_path().exists() {
            return Err("已有文件或存档，拒绝覆盖".into());
        }
        let (status, _, _, length, mut reader) = self.inner.open_range(None, None, None)?;
        if total > 0 && length.is_some_and(|n| n != total) {
            return Err("正式响应长度与探测值不一致".into());
        }
        if status != 200 {
            return Err(format!("HTTP {status}"));
        }
        let mut f = File::create_new(&dest).map_err(|e| format!("创建文件失败：{e}"))?;
        self.inner.owned.store(true, Ordering::SeqCst);
        let mut buf = vec![0u8; BUF];
        let mut got = 0u64;
        while !self.is_cancelled() {
            let n = match reader.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => n,
                Err(e) => return Err(format!("读取出错：{e}")),
            };
            f.write_all(&buf[..n])
                .map_err(|e| format!("写入失败：{e}"))?;
            got += n as u64;
            self.inner.st.lock().unwrap().done_bytes = got;
        }
        f.flush().map_err(|e| e.to_string())?;
        if !self.is_cancelled() && total > 0 && got != total {
            return Err("文件长度与探测值不符".into());
        }
        if total == 0 {
            self.inner.meta.lock().unwrap().total = got;
        }
        Ok(())
    }

    fn finished(&self) -> bool {
        let st = self.inner.st.lock().unwrap();
        let total = self.inner.meta.lock().unwrap().total;
        st.pending.is_empty() && st.active == 0 && st.done_bytes >= total
    }

    /// 把"剩余最多"的待办块二分为两半，后半段入队。返回是否真的切了。
    fn split_largest(&self) -> bool {
        let min_split = self.inner.cfg.min_split;
        let ranges = {
            let mut st = self.inner.st.lock().unwrap();
            let mut best: Option<(usize, u64)> = None;
            for idx in st.pending.iter() {
                let (s, e) = st.ranges[*idx];
                let size = e - s + 1;
                if size >= min_split * 2 && best.map(|(_, b)| size > b).unwrap_or(true) {
                    best = Some((*idx, size));
                }
            }
            let (idx, size) = match best {
                Some(b) => b,
                None => return false,
            };
            let (s, e) = st.ranges[idx];
            let mid = s + size / 2;
            st.ranges[idx] = (s, mid - 1);
            let new_idx = st.ranges.len();
            st.ranges.push((mid, e));
            st.done_idx.push(false);
            st.pending.push_back(new_idx);
            st.ranges.clone()
        };
        // 先松开 st 再碰 state，保持 state -> st 的加锁顺序
        if let Some(state) = self.inner.state.lock().unwrap().as_mut() {
            state.ranges = ranges;
        }
        true
    }

    /// 自适应加压。算法依据：GD3（稳定性门控 + 80% 增益阈值），但**不再是"判定后永久停止"**
    /// —— 加不上去或加不动时转进 [`Engine::watch_after_ramp`] 继续盯，速度掉了再开一轮。
    fn ramp(&self) {
        // 先等直方图攒够一小段，否则第一次读速率必然是 0（采样点几乎同时）
        let deadline = Instant::now() + Duration::from_secs(5);
        while self.inner.hist_span() < 0.3 && !self.inner.halt() && !self.finished() {
            if Instant::now() > deadline {
                break;
            }
            self.sample_wait(Duration::from_millis(50));
        }
        // 观察段：用**持续**速度判断，而且达标也继续盯着。
        //
        // 原来这里是「达标就 return」，一锤定音。实测会把下载钉死：GitHub 的 release 文件
        // 开头几秒能跑到 4MB/s（突发/预读），十几秒后被掐到 1.5MB/s —— 用户看到的就是
        // 「加速 0.4×、只有 1 条连接」。所以改成：达标只是先不加压，掉下来立刻加压。
        // （加压之后再停，靠的仍是实测增益，那条逻辑不动。）
        let mut logged_measured = false;
        let mut logged_ok = false;
        let baseline = loop {
            if self.inner.halt() || self.finished() {
                return;
            }
            let v = self.inner.rate_window(RAMP_WATCH_WINDOW);
            // 界面上的「单连接基线」跟着实际速度走，别拿突发值当基线（否则会显示成 0.4×）
            *self.inner.base_bps.lock().unwrap() = v;
            if !logged_measured {
                self.inner.log(format!("单连接实测 {}/s", human_f(v)));
                logged_measured = true;
            }
            if v >= self.inner.cfg.slow_bps {
                if !logged_ok {
                    self.inner.log(format!(
                        "单连接 {}/s 已达标（阈值 {}/s），先保持单连接；会继续盯着，掉下来就加压",
                        human_f(v),
                        human_f(self.inner.cfg.slow_bps)
                    ));
                    logged_ok = true;
                }
                self.sample_wait(Duration::from_secs_f64(
                    self.inner.cfg.ramp_step_sec.max(0.1),
                ));
                continue;
            }
            self.inner.log(format!(
                "单连接只有 {}/s（低于阈值 {}/s），开始加压",
                human_f(v),
                human_f(self.inner.cfg.slow_bps)
            ));
            break v;
        };

        // 单连接已经有流量时直接试第一轮，零速时保留稳定性观察。
        //    但**最多重来 RAMP_STABILITY_ROUNDS 轮**：采样一直不稳时如果无限等下去，
        //    单连接会在等待期间把文件下完，整个加速就白等了（实测就是这么挂的）。
        let mut samples: Vec<f64> = Vec::new();
        let mut rounds = 0usize;
        let fast_start = baseline > 0.0 && baseline < self.inner.cfg.slow_bps;
        loop {
            if fast_start {
                break;
            }
            if self.inner.halt() || self.finished() {
                return;
            }
            self.sample_wait(Duration::from_secs_f64(
                self.inner.cfg.ramp_sample_sec.max(0.05),
            ));
            samples.push(
                self.inner
                    .rate_window(self.inner.cfg.ramp_sample_sec.max(0.05)),
            );
            if samples.len() >= RAMP_SAMPLES {
                let last = &samples[samples.len() - RAMP_SAMPLES..];
                let hi = last.iter().cloned().fold(f64::MIN, f64::max);
                let lo = last.iter().cloned().fold(f64::MAX, f64::min);
                if hi <= 0.0 || (hi - lo) / hi < RAMP_STABILITY {
                    break;
                }
                samples.clear(); // 不稳，重新攒
                rounds += 1;
                if rounds >= RAMP_STABILITY_ROUNDS {
                    self.inner.log("速度抖动较大，带着现有基线继续加速");
                    break;
                }
            }
        }

        // 2) 加速轮。要点：**能不能二分**和**能不能再加连接**是两件事。
        //    分块已经被窃取切碎时二分不动了，但待办块还在，就该继续放行连接；
        //    只有真的没有待办块、或到了连接数上限，才停。
        loop {
            if self.inner.halt() || self.finished() {
                return;
            }
            // 已经判定"这个源在拒绝并发"就不要再加压了：加回去只会再撞同一堵墙，
            // 换来一批超时和更慢的速度（实测 comfy.org 每次加压都这样）。
            if self.inner.ramp_disabled.load(Ordering::SeqCst) {
                self.inner
                    .log("已判定这个源在拒绝并发，停止加压（继续按单连接下）");
                return;
            }
            let window = self.inner.cfg.ramp_step_sec.clamp(0.75, 3.0);
            let base = self.inner.rate_window(window);
            // 顺手把最大的几块二分，让尾巴更短（做不到也无所谓）
            for _ in 0..RAMP_SPLITS {
                self.split_largest();
            }
            let pending = self.inner.st.lock().unwrap().pending.len();
            let allowed = self.inner.allowed.load(Ordering::SeqCst);
            let add = RAMP_SPLITS
                .min(pending)
                .min(self.inner.cfg.max_conn.saturating_sub(allowed));
            if add == 0 {
                if pending == 0 {
                    self.inner.log("没有待办分块了，停止加压");
                    return;
                }
                // 连接额度已经开满：加不了了，但速度仍可能往下掉 —— 继续盯着
                // （吊住速度的手段这时是分块自己换实例，见 `Inner::src_for`）
                self.inner.log("已达连接数上限，继续盯速");
                if !self.watch_after_ramp() {
                    return;
                }
                continue;
            }
            self.inner.allowed.fetch_add(add, Ordering::SeqCst);
            self.inner.gate.expand(add);
            self.inner
                .log(format!("放行 {} 条连接（共 {}）", add, allowed + add));
            self.sample_wait(Duration::from_secs_f64(
                self.inner.cfg.ramp_step_sec.max(0.1),
            ));
            let now = self.inner.rate_window(window);
            let gain = if base > 0.0 { (now - base) / base } else { 0.0 };
            self.inner
                .log(format!("增益 {:+.0}% → {}/s", gain * 100.0, human_f(now)));
            if !keep_ramping(gain) {
                self.inner.log(if gain < 0.0 {
                    "多开了连接反而更慢，暂停加压（会继续盯速，掉下来或换源后再试）"
                } else {
                    "增益不足，暂停加压（会继续盯速，速度掉下来就重新加）"
                });
                if !self.watch_after_ramp() {
                    return;
                }
                self.sample_wait(Duration::from_secs_f64(
                    self.inner.cfg.ramp_step_sec.max(0.1),
                ));
                continue;
            }
        }
    }

    /// 加压"定型"之后的看门狗：**并发量不是一次定终身**。
    ///
    /// 返回 `true` = 值得重新开一轮加压；`false` = 下载结束/被取消，不用再等了。
    ///
    /// 这是对原来那个 GD3 算法的修正：它增益不足就 `return`，并发量从此固定。但速度是会变的
    /// —— 实测同一个镜像前 700MB 有 3.5MB/s，之后掉到 0.9MB/s 且再不恢复（实例按 IP 限速），
    /// 宽带侧的环境也会变。固定下来等于"后半程只能干看着"，所以改成闭环：还在下、还有连接
    /// 额度、速度又掉到峰值 [`REARM_DROP`] 以下（连续 [`REARM_SAMPLES`] 个采样点），就再来一轮。
    fn watch_after_ramp(&self) -> bool {
        // 刹车之后不要再盯了：这个源已经证明"并发越多越慢"，重新加压只会再撞一次。
        if self.inner.ramp_disabled.load(Ordering::SeqCst) {
            return false;
        }
        let mut low = 0usize;
        loop {
            if self.inner.halt() || self.finished() {
                return false;
            }
            self.sample_wait(Duration::from_secs_f64(REARM_WATCH_SEC));
            let v = self.inner.rate_window(REARM_WATCH_SEC);
            let peak = {
                let mut p = self.inner.peak_bps.lock().unwrap();
                if v > *p {
                    *p = v;
                }
                *p
            };
            if !should_rearm(peak, v) {
                low = 0;
                continue;
            }
            low += 1;
            if low < REARM_SAMPLES {
                continue;
            }
            if self.inner.allowed.load(Ordering::SeqCst) >= self.inner.cfg.max_conn {
                // 连接已经开满，再加也没用：这个局面交给分块的换实例逻辑
                low = 0;
                continue;
            }
            self.inner.log(format!(
                "速度掉到 {}/s（峰值 {}/s），重新开一轮加压",
                human_f(v),
                human_f(peak)
            ));
            return true;
        }
    }
}

/// 这次连接失败要不要把"密集失败"的计数清零：距上次失败超过 [`CONN_FAIL_WINDOW`]
/// 就算新的一段（纯函数，便于单测 —— 真等 60 秒没法测）。
fn reset_fail_streak(since_last_fail: Duration) -> bool {
    since_last_fail > CONN_FAIL_WINDOW
}

/// 从 URL 里取主机名（去掉 user:pass@ 和端口）。
fn host_of(url: &str) -> Option<String> {
    let rest = url.split_once("://")?.1;
    let authority = rest.split('/').next()?;
    let hostport = authority
        .rsplit_once('@')
        .map(|(_, h)| h)
        .unwrap_or(authority);
    let host = hostport.split(':').next()?;
    if host.is_empty() {
        None
    } else {
        Some(host.to_string())
    }
}

/// 把 URL 的主机名换掉，保留协议、账号、端口、路径和查询串。
fn replace_host(url: &str, host: &str) -> Option<String> {
    let scheme_end = url.find("://")? + 3;
    let rest = &url[scheme_end..];
    let slash = rest.find('/').unwrap_or(rest.len());
    let authority = &rest[..slash];
    let (userinfo, hostport) = match authority.rsplit_once('@') {
        Some((u, h)) => (format!("{u}@"), h),
        None => (String::new(), authority),
    };
    let port = hostport
        .rsplit_once(':')
        .map(|(_, p)| format!(":{p}"))
        .unwrap_or_default();
    Some(format!(
        "{}{}{}{}{}",
        &url[..scheme_end],
        userinfo,
        host,
        port,
        &rest[slash..]
    ))
}

/// 这次请求该打哪个地址。
///
/// 已经拿到过"跳转后的真实地址"、且它就是从**同一个来源**解析出来的 → **直接用真实地址**，
/// 不再每块都走一次跳转。实测 modelscope 的 resolve 接口会被限流，而 CDN 本身不限：
/// 每块都重新过跳转，会把整条下载拖成一整晚的零星失败。
///
/// 来源对不上（自动选源的其它候选）就老老实实用调用方给的地址；
/// 换过节点则只把真实地址的主机名换掉（路径和签名参数保留）。
fn choose_target(
    requested: &str,
    final_source: Option<&str>,
    final_url: Option<&str>,
    forced_host: Option<&str>,
) -> String {
    let resolved = match (final_source, final_url) {
        (Some(fs), Some(fu)) if fs == requested => fu,
        _ => return requested.to_string(),
    };
    match forced_host {
        Some(h) => replace_host(resolved, h).unwrap_or_else(|| requested.to_string()),
        None => resolved.to_string(),
    }
}

/// 同族 CDN 节点候选：`cdn-lfs-cn-1.example.com` → `cdn-lfs-cn-2/3/4.example.com`。
///
/// 只在第一段标签以 `-数字` 结尾时才生成；其它主机名返回空 = 没有可换的。
/// 实测 modelscope 的签名地址在同一路径下换主机也能过，所以这条路是可行的。
fn host_variants(host: &str) -> Vec<String> {
    let Some((first, rest)) = host.split_once('.') else {
        return Vec::new();
    };
    let Some((prefix, digits)) = first.rsplit_once('-') else {
        return Vec::new();
    };
    if digits.is_empty() || !digits.chars().all(|c| c.is_ascii_digit()) {
        return Vec::new();
    }
    let cur: u32 = digits.parse().unwrap_or(1);
    let mut out = Vec::new();
    for n in 1..=4u32 {
        if n != cur && out.len() < MAX_HOST_CANDIDATES {
            out.push(format!("{prefix}-{n}.{rest}"));
        }
    }
    out
}

/// 尾段连接算不算"太慢"：低于本次峰值的 [`TAIL_SLOW_RATIO`]。
///
/// 基准至少按 256KB/s 算，避免"峰值本来就很低"时把正常的小水管误判成慢。
fn tail_is_slow(bps: f64, peak: f64) -> bool {
    let ref_bps = peak.max(256.0 * 1024.0);
    bps < ref_bps * TAIL_SLOW_RATIO
}

/// 当前时间（毫秒，UNIX 纪元）。只给限流/冷却这种粗粒度判断用。
fn now_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// 连不上时该不该把这个源判死：只有"本来就只开了一条连接"时，才算这个源真的不可用。
///
/// 并发时（`active > 1`）连不上，多半是服务器在拒绝新连接 —— 那是我们自己的并发造成的，
/// 把唯一源判死等于自己把路堵上（见 `fetch_chunk` 里的注释）。这条抽出来是为了能单测。
fn should_mark_source_dead(active: usize) -> bool {
    active <= 1
}

/// 掉速判据（纯函数，便于单测）：速度掉到峰值的 [`REARM_DROP`] 以下，就该重新开一轮加压。
fn should_rearm(peak: f64, now: f64) -> bool {
    peak > 0.0 && now < peak * REARM_DROP
}

/// 单轮增益够不够继续加连接（纯函数，便于单测）。
///
/// 单独抽出来 + 钉一条测试，是因为这个数改过一次、而且改错的代价很隐蔽：80% 那道闸门
/// 会在离连接上限还很远的地方就停手，界面上看起来"加速了个位数"，却不报错。
fn keep_ramping(gain: f64) -> bool {
    gain >= RAMP_GAIN
}

/// 候选实例的轮转键（纯函数，便于单测）：`(开工下标 + 分块号 + 失败次数) % 活候选数`。
fn rotate_pick(base: usize, chunk_idx: usize, attempt: u32, live: usize) -> usize {
    if live == 0 {
        return 0;
    }
    (base + chunk_idx + attempt as usize) % live
}

/// 从待办队列里取"剩余最多"的块并在中点切开，返回后半段给自己用。
fn steal_largest(inner: &Arc<Inner>) -> Option<(usize, u64, u64)> {
    let min_split = inner.cfg.min_split;
    let mut st = inner.st.lock().unwrap();
    let mut best: Option<(usize, u64)> = None;
    for i in st.pending.iter() {
        let (s, e) = st.ranges[*i];
        let size = e - s + 1;
        if size >= min_split * 2 && best.map(|(_, b)| size > b).unwrap_or(true) {
            best = Some((*i, size));
        }
    }
    let (i, size) = best?;
    let (s, e) = st.ranges[i];
    let mid = s + size / 2;
    st.ranges[i] = (s, mid - 1); // 前半段留在队列里，索引不变
    let new_idx = st.ranges.len();
    st.ranges.push((mid, e));
    st.done_idx.push(false); // 后半段已被本线程领走，不再入队
    let ranges = st.ranges.clone();
    drop(st);
    if let Some(state) = inner.state.lock().unwrap().as_mut() {
        state.ranges = ranges;
    }
    Some((new_idx, mid, e))
}

fn take_next(inner: &Arc<Inner>) -> Option<(usize, u64, u64)> {
    let mut st = inner.st.lock().unwrap();
    let i = st.pending.pop_front()?;
    let (s, e) = st.ranges[i];
    Some((i, s, e))
}

fn worker_loop(inner: Arc<Inner>) {
    let mut first = true;
    loop {
        if inner.halt() {
            return;
        }
        inner.gate.acquire();
        if inner.halt() {
            inner.gate.release(1);
            return;
        }
        let chunk = if first {
            first = false;
            take_next(&inner)
        } else {
            // 完工的连接优先接管"剩余最多"的块；没得接就接着排队首
            match steal_largest(&inner) {
                Some(c) => Some(c),
                None => take_next(&inner),
            }
        };
        let (idx, start, end) = match chunk {
            Some(c) => c,
            None => {
                inner.gate.release(1);
                return;
            }
        };
        {
            let mut st = inner.st.lock().unwrap();
            st.active += 1;
            st.max_active = st.max_active.max(st.active);
        }
        let r = fetch_chunk(&inner, idx, start, end);
        {
            let mut st = inner.st.lock().unwrap();
            st.active -= 1;
            match r {
                // 只有真的把 [start,end] 写完才算完成。
                // 被取消/中止的块**绝不能**标记完成，否则续传会跳过它，文件就废了。
                Ok(true) => {
                    if idx < st.done_idx.len() {
                        st.prefixes.remove(&idx);
                        st.done_idx[idx] = true;
                        st.checkpoint_revision += 1;
                    }
                }
                Ok(false) => {}
                Err(e) => {
                    if !inner.cancel.load(Ordering::SeqCst) {
                        st.err = Some(e);
                        inner.cancel.store(true, Ordering::SeqCst);
                    }
                }
            }
        }
        inner.gate.release(1);
    }
}

/// 下载 `[start,end]` 这一段，直接写进预分配好的文件里。
///
/// 返回 `Ok(true)`＝整段写完；`Ok(false)`＝被取消/中止（**不完整，不能算完成**）。
fn fetch_chunk(inner: &Arc<Inner>, idx: usize, start: u64, end: u64) -> Res<bool> {
    let dest = inner.dest.lock().unwrap().clone();
    let mut f = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&dest)
        .map_err(|e| format!("打开文件失败：{e}"))?;
    let mut pos = start;
    let mut digest = Sha256::new();
    let can_checkpoint = inner.etag.lock().unwrap().is_some();
    let mut next_checkpoint = Instant::now() + PREFIX_INTERVAL;
    let mut fails = 0u32;
    let mut buf = vec![0u8; BUF];
    // 尾段"慢连接"重连：观察窗口 + 每块的重连次数（防止对着慢源无限重连）

    let mut slow_reconnects = 0u32;
    while pos <= end && !inner.halt() {
        let wait = inner
            .throttled_until
            .load(Ordering::SeqCst)
            .saturating_sub(now_millis());
        if wait > 0 {
            inner.rest(Duration::from_millis(wait.min(30000)));
            continue;
        }
        // 每个分块自己挑实例：并发的块分摊到不同镜像，同一块失败一次就换下一个实例
        let (src_idx, url) = inner.src_for_attempt(idx, fails);
        let (status, cr, _, cl, mut reader) =
            match inner.open_range_at(&url, Some(pos), Some(end), None) {
                Ok(v) => v,
                Err(e) => {
                    if e.starts_with("远端文件版本变化") {
                        return Err(e);
                    }
                    if inner.halt() {
                        return Ok(false);
                    }
                    fails += 1;
                    // 连不上时**只有在"本来就只开了一条连接"时才判死源**。
                    //
                    // 并发时连不上，多半是服务器在拒绝**新**连接，不是这个源死了 ——
                    // 实测 comfy.org（210MB 的 NSIS 安装包）：单连接 130.7KB/s，加压到 8 条
                    // 增益就变成 -15%，随后成批 10060（没人应答）/10054（被强行断开）。
                    // 这时候把唯一源判死是自伤：判死后 `src_for` 又退回第一个候选，
                    // 变成"判死→复活→再撞"，日志全是红的，速度还更慢。
                    //
                    // ⚠️ 只有"连不上/读不到"走到这里；**状态码不对（429/5xx）不判死** ——
                    // 那是临时限速，下面的重试逻辑自己会退避。
                    if should_mark_source_dead(inner.active()) {
                        if let Some(i) = src_idx {
                            inner.mark_src_dead(i);
                        }
                    }
                    // 连续失败会触发两件事：换短超时、并发刹车（见 Inner::note_connect_fail）
                    inner.note_connect_fail();
                    // 尾段自愈：先换同族 CDN 节点；换完还不行就进冷静期，等封禁过期。
                    // 实测：封禁期间反复撞会一直续期，停 2 分钟后一次就过。
                    if inner.in_switch_tail() {
                        // 这条请求走的是备用节点 → 连不上就判死它，别再反复撞
                        // （实测 cn-3/cn-4 根本不存在，反复试只会刷屏）
                        if let Some(h) = inner.forced_host.lock().unwrap().clone() {
                            inner.mark_host_dead(&h);
                        }
                        if inner.rotate_host() {
                            continue;
                        }
                        // 只有"本来就有备用节点、但都换完了还不行"才值得等冷静期
                        if inner.has_host_candidates() && inner.take_cooldown() {
                            inner.log(format!(
                                "节点都连不上，停 {COOLDOWN_SECS} 秒等封禁过期（冷静期）…"
                            ));
                            inner.cooling.store(true, Ordering::SeqCst);
                            for _ in 0..COOLDOWN_SECS {
                                if inner.halt() {
                                    break;
                                }
                                inner.rest(Duration::from_secs(1));
                            }
                            inner.cooling.store(false, Ordering::SeqCst);
                            inner.clear_host_switch();
                            if inner.halt() {
                                return Ok(false);
                            }
                            continue;
                        }
                    }
                    // 不再"连续失败 6 次就把整个任务判死"：这块还回队列，降并发后由别的
                    // 连接再试。真正的终局判据交给 monitor_loop 的"整任务零进展"看门狗 ——
                    // 一块卡住不该让已经下好的几百 MB 作废。
                    if fails >= MAX_FAILS_PER_CHUNK {
                        {
                            let mut st = inner.st.lock().unwrap();
                            st.done_bytes = st.done_bytes.saturating_sub(pos - start);
                            if st.prefixes.remove(&idx).is_some() {
                                st.checkpoint_revision += 1;
                            }
                            st.pending.push_back(idx);
                        }
                        inner.log(format!(
                            "分块{idx} 连续失败 {fails} 次，先放回队列重试（不会中止整个下载）"
                        ));
                        inner.rest(Duration::from_secs(3));
                        return Ok(false);
                    }
                    // 只报第一次：连续失败时真正的信息量在"并发刹车"那条日志里，
                    // 每块刷一条只会让事件框变成红色瀑布。
                    if fails == 1 {
                        let who = match src_idx {
                            Some(i) => format!("（{}）", inner.cfg.sources[i].label),
                            None => String::new(),
                        };
                        // 第一行给人看，第二行是原始错误（界面折叠在 ▸ 里）
                        inner.log(format!("分块{idx}{who} 连不上，退避后重试\n{e}"));
                    }
                    inner.rest(inner.retry_backoff(fails));
                    continue;
                }
            };
        // 请求了偏移却拿到 200，说明服务器无视了 Range，返回的是从头开始的全量数据，
        // 写进去就是静默损坏。换个实例重来；没有别的实例、或换遍了都不行才判死。
        if (200..300).contains(&status) {
            let total = inner.meta.lock().unwrap().total;
            let expected = format!("bytes {pos}-{end}/{total}");
            if status != 206
                || !cr
                    .as_deref()
                    .is_some_and(|v| v.trim().eq_ignore_ascii_case(&expected))
                || cl.is_some_and(|v| v != end - pos + 1)
            {
                return Err(format!(
                    "分块 {idx} 响应区间不匹配，要求 {expected}，已停止写入"
                ));
            }
        }

        // 其它非 2xx **走重试**，不要当场判死：429（限速）、503、502 这类都是临时的，
        // 镜像站很常见。以前这里直接 return Err，一次限速就把整个下载干掉，
        // 而且错误信息还会误报成"服务器忽略了 Range"。
        if !(200..300).contains(&status) {
            if inner.halt() {
                return Ok(false);
            }
            // 429 = 被限流：久等一次，且**不按"这个分块失败"计数** ——
            // 否则 6 次就放回队列、越撞越限（实测代理的 429 是全局的，不是某一块的问题）。
            if status == 429 {
                inner.note_anomaly();
                inner.throttle_wait();
                continue;
            }
            fails += 1;
            inner.note_anomaly();
            // 备用节点的签名可能过期：回退原地址，下一次请求会重新跟跳转拿新签名
            if status == 403 {
                inner.clear_host_switch();
                inner.clear_resolved();
            }
            // 404/410 是"这个实例没有这个文件"，不是限速：判死，别再让别的块去撞
            if matches!(status, 404 | 410) {
                if let Some(i) = src_idx {
                    inner.mark_src_dead(i);
                }
            }
            // 同样不当场判死整个任务：放回队列，换实例/降并发后再试
            if fails >= MAX_FAILS_PER_CHUNK {
                {
                    let mut st = inner.st.lock().unwrap();
                    st.done_bytes = st.done_bytes.saturating_sub(pos - start);
                    if st.prefixes.remove(&idx).is_some() {
                        st.checkpoint_revision += 1;
                    }
                    st.pending.push_back(idx);
                }
                inner.log(format!(
                    "分块{idx} 连续 {fails} 次拿到 HTTP {status}，先放回队列重试（不会中止整个下载）"
                ));
                inner.rest(Duration::from_secs(3));
                return Ok(false);
            }
            if fails == 1 {
                inner.log(format!(
                    "分块{idx} 拿到 HTTP {status}（多为服务器限速），退避后再试"
                ));
            }
            inner.rest(Duration::from_secs((1u64 << fails).min(10)));
            continue;
        }
        fails = 0;
        // 新连接从零开始观察：不重置的话，上一次连接攒的字节/时间会立刻让
        // "慢连接"判据再次成立，一秒内连换好几个节点（实测踩过）。
        let mut slow_since = Instant::now();
        let mut slow_bytes = 0u64;

        while pos <= end && !inner.halt() {
            let want = BUF.min((end - pos + 1) as usize);
            let n = match reader.read(&mut buf[..want]) {
                Ok(0) => break,
                Ok(n) => n,
                Err(e) => {
                    inner.log(format!("分块{idx} 读取中断：{e}"));
                    break;
                }
            };
            f.seek(SeekFrom::Start(pos))
                .map_err(|e| format!("seek 失败：{e}"))?;
            f.write_all(&buf[..n])
                .map_err(|e| format!("写入失败：{e}"))?;
            digest.update(&buf[..n]);
            pos += n as u64;
            {
                let mut st = inner.st.lock().unwrap();
                st.done_bytes += n as u64;
                if can_checkpoint && pos <= end && Instant::now() >= next_checkpoint {
                    st.prefixes
                        .insert(idx, (pos, format!("{:x}", digest.clone().finalize())));
                    st.checkpoint_revision += 1;
                    next_checkpoint = Instant::now() + PREFIX_INTERVAL;
                }
            }

            // 尾段"慢连接"：明显低于本次峰值就换条连接（或换节点）重来。
            // 只在尾段做 —— 正文阶段慢多半是服务器限速，频繁重连反而更糟。
            slow_bytes += n as u64;
            if slow_since.elapsed() >= Duration::from_secs(TAIL_SLOW_WINDOW_SECS) {
                let secs = slow_since.elapsed().as_secs_f64().max(0.001);
                let bps = slow_bytes as f64 / secs;
                let peak = *inner.peak_seen.lock().unwrap();
                // 只在收紧到单连接后才允许慢速换连接。
                // 用 in_switch_tail 会让多连接阶段也触发，实测会对着慢代理疯狂重连。
                if inner.in_tail()
                    && slow_reconnects < TAIL_SLOW_RECONNECTS
                    && tail_is_slow(bps, peak)
                    && inner.take_slow_reconnect_slot()
                {
                    slow_reconnects += 1;
                    inner.note_anomaly();
                    let rotated = inner.rotate_host();
                    inner.log(format!(
                        "尾段连接太慢（{}/s，峰值 {}/s），换{}重试",
                        human_f(bps),
                        human_f(peak),
                        if rotated { "节点" } else { "条新连接" }
                    ));

                    break;
                }
                slow_since = Instant::now();
                slow_bytes = 0;
            }
        }
    }
    if inner.halt() && pos <= end {
        // 只把成功写入的前缀作为独立完整分块，尾部留待下次重新请求。
        if pos > start && can_checkpoint {
            let mut st = inner.st.lock().unwrap();
            st.prefixes.remove(&idx);
            st.hashes.insert(idx, format!("{:x}", digest.finalize()));
            st.ranges[idx] = (start, pos - 1);
            st.done_idx[idx] = true;
            st.ranges.push((pos, end));
            st.done_idx.push(false);
            st.checkpoint_revision += 1;
        }
        return Ok(false);
    }
    if pos <= end {
        return Err(format!("分块{idx} 提前结束（写到 {pos}，目标是 {end}）"));
    }
    let mut st = inner.st.lock().unwrap();
    st.hashes.insert(idx, format!("{:x}", digest.finalize()));
    Ok(true)
}

/// 续传存档的路径：目标文件路径后面直接接 `.dshresume`（**不改扩展名**）。
///
/// 单独暴露出来，是因为调用方（桌面端）要判断"这个文件有没有上次的进度"。
/// 判断用的路径必须和引擎写存档用的是同一个 —— 两边各拼一次，迟早会不一致。
pub fn state_path_for(dest: &Path) -> PathBuf {
    let mut p = dest.as_os_str().to_os_string();
    p.push(".dshresume");
    PathBuf::from(p)
}

/// 下载完成了，但过程中出现过异常 → 校验一遍：尺寸对不对、能不能完整读出来、SHA-256 是多少。
///
/// 为什么不每次都校验：读一遍 2.4GB 要几秒。**只在"这次下得不顺"时**才值得 ——
/// 顺顺利利下完的文件没必要再读一遍，那只是白耗一次磁盘 IO。
///
/// 校验不通过只记日志、不动文件：文件已经在那儿了，删不删由用户决定。
fn verify_after_trouble(inner: &Inner, anomalies: usize) -> Res<()> {
    let dest = inner.dest.lock().unwrap().clone();
    let total = inner.meta.lock().unwrap().total;
    inner.log(format!(
        "本次下载出现过 {anomalies} 次异常（连不上/重试/换源），开始校验…"
    ));
    let len = fs::metadata(&dest).map(|m| m.len()).unwrap_or(0);
    if total > 0 && len != total {
        inner.log(format!(
            "✗ 校验失败：文件大小 {len} 字节，与服务器声明的 {total} 字节对不上"
        ));
        return Err("文件大小校验失败".into());
    }
    match sha256_of(&dest, inner) {
        Err(_) if inner.cancel.load(Ordering::SeqCst) => return Ok(()),
        Ok(h) => inner.log(format!(
            "✓ 校验完成：大小 {}，SHA-256 = {h}（可与官网/发布页给出的值比对）",
            human(len)
        )),
        Err(e) => return Err(format!("文件校验读取失败：{e}")),
    }
    Ok(())
}

/// 流式算 SHA-256：2.4GB 也只占一个 1MB 的缓冲。
fn sha256_of(p: &Path, inner: &Inner) -> Res<String> {
    use sha2::{Digest, Sha256};
    let mut f = File::open(p).map_err(|e| format!("打开文件失败：{e}"))?;
    let mut h = Sha256::new();
    let mut buf = vec![0u8; 1024 * 1024];
    loop {
        if inner.cancel.load(Ordering::SeqCst) {
            return Err("校验已取消".into());
        }
        let n = f.read(&mut buf).map_err(|e| format!("读取失败：{e}"))?;
        if n == 0 {
            break;
        }
        h.update(&buf[..n]);
        inner.checked_bytes.fetch_add(n as u64, Ordering::Relaxed);
    }
    Ok(h.finalize().iter().map(|b| format!("{b:02x}")).collect())
}

fn monitor_loop(inner: Arc<Inner>) {
    let mut last_bytes = 0u64;
    let mut last_change = Instant::now();
    loop {
        if inner.halt() {
            return;
        }
        inner.record();
        let mut s = inner.snapshot();
        s.speed_bps = inner.rate_window(3.0);
        {
            // 记住本次下载的历史最高速率，尾段判断"这条连接是不是太慢"要用
            let mut p = inner.peak_seen.lock().unwrap();
            if s.speed_bps > *p {
                *p = s.speed_bps;
            }
        }
        (inner.on_event)(Event::Progress(s));

        // 尾段主动降为单连接：剩几 MB 时并行已经没意义，而"同时开好几条"正是服务器
        // 开始拒连的诱因（实测加压到 17 条之后成批 10060）。不等撞墙就收手，
        // 比被拒 4 次之后才刹车更不容易触发 IP 级封禁。
        if s.total > 0
            && s.total.saturating_sub(s.done) <= DRAIN_BYTES
            && inner.allowed.load(Ordering::SeqCst) > 1
            && !inner.ramp_disabled.swap(true, Ordering::SeqCst)
        {
            inner.allowed.store(1, Ordering::SeqCst);
            inner.gate.shrink(1);
            inner.log(format!(
                "进入收尾（剩 {}），主动降为单连接，避免触发服务器限流",
                human(s.total.saturating_sub(s.done))
            ));
        }

        // 「整任务零进展」看门狗。
        //
        // 为什么不能靠"某块连续失败 N 次"来判死：一块卡住不该让已经下好的几百 MB 作废
        // （那正是原来的做法：`fails > 5` 一路把 `cancel` 置上，整个任务收摊）。单块失败
        // 现在只会重新排队，所以真正该中止的条件是**整个任务一个字节都没往前走**。
        let now_bytes = inner.st.lock().unwrap().done_bytes;
        if now_bytes > last_bytes {
            last_bytes = now_bytes;
            last_change = Instant::now();
        } else if inner.cooling.load(Ordering::SeqCst) {
            // 冷静期是在等封禁过期，不算"没进展" —— 否则看门狗会在等待期间把任务杀掉
            last_change = Instant::now();
        } else if inner.active() > 0 {
            // 尾段放宽：只剩几 MB 时，服务器拒连一会儿不值得让用户重来
            let total = inner.meta.lock().unwrap().total;
            let remaining = total.saturating_sub(now_bytes);
            let limit = if remaining <= TAIL_BYTES {
                NO_PROGRESS_SECS_TAIL
            } else {
                NO_PROGRESS_SECS
            };
            if last_change.elapsed() >= Duration::from_secs(limit) {
                inner.fail(format!(
                    "连续 {limit} 秒没有任何进展（一直连不上），已中止；\
                     存档已保留，下次填同一地址可以续传"
                ));
                return;
            }
        }

        let done = {
            let st = inner.st.lock().unwrap();
            let total = inner.meta.lock().unwrap().total;
            st.active == 0 && st.pending.is_empty() && st.done_bytes >= total
        };
        if done {
            return;
        }
        inner.save_state(false);
        thread::park_timeout(Duration::from_millis(250));
    }
}

/// 便捷入口：建引擎 → 探测 → 跑完。
pub fn download(cfg: Config, on_event: EventFn) -> Res<(Outcome, ProbeInfo)> {
    let eng = Engine::new(cfg, on_event)?;
    let info = eng.probe()?;
    let out = eng.run()?;
    Ok((out, info))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 建一个"不会联网"的引擎：候选地址都指向必然连不上的端口，构造本身不发请求。
    #[test]
    fn persistent_429_has_a_budget() {
        let e = eng(1);
        for _ in 0..4 {
            e.inner.throttle_wait_for(2);
        }
        assert!(e.is_cancelled());
        assert!(e
            .inner
            .st
            .lock()
            .unwrap()
            .err
            .as_ref()
            .unwrap()
            .contains("429"));
    }
    #[test]
    fn cancelling_interrupts_wait() {
        let e = eng(1);
        let inner = e.inner.clone();
        let t = thread::spawn(move || inner.throttle_wait_for(5000));
        thread::sleep(Duration::from_millis(50));
        let now = Instant::now();
        e.cancel();
        t.join().unwrap();
        assert!(now.elapsed() < Duration::from_secs(1));
    }
    fn eng(n: usize) -> Engine {
        let mut cfg = Config::new(
            "http://127.0.0.1:1/x.bin",
            std::env::temp_dir().join("dl_engine_unit.bin"),
        );
        cfg.sources = (0..n)
            .map(|i| Source {
                label: format!("s{i}"),
                url: format!("http://127.0.0.1:1/{i}.bin"),
            })
            .collect();
        Engine::new(cfg, no_events()).unwrap()
    }

    /// 并发高的时候连不上，不能把源判死（那会变成"判死→复活→再撞"）。
    #[test]
    fn source_death_only_judged_at_single_connection() {
        assert!(should_mark_source_dead(1));
        assert!(!should_mark_source_dead(2));
        assert!(!should_mark_source_dead(17));
    }

    /// 尾段"慢连接"判据：相对本次峰值，且对很低的峰值有下限保护。
    #[test]
    fn tail_slow_is_relative_to_peak() {
        const M: f64 = 1024.0 * 1024.0;
        // 峰值 8MB/s：低于 800KB/s 就算慢
        assert!(tail_is_slow(0.4 * M, 8.0 * M));
        assert!(!tail_is_slow(6.0 * M, 8.0 * M));
        // 峰值很低（100KB/s）：下限按 256KB/s 算，正常小水管不误伤
        assert!(!tail_is_slow(100.0 * 1024.0, 100.0 * 1024.0));
        assert!(tail_is_slow(10.0 * 1024.0, 100.0 * 1024.0));
    }

    /// 尾段"太慢换连接"全任务限流：30 秒内只放行一次。
    #[test]
    fn slow_reconnect_slot_is_throttled() {
        let e = eng(1);
        assert!(e.inner.take_slow_reconnect_slot());
        assert!(!e.inner.take_slow_reconnect_slot(), "30 秒内第二次应被拒");
    }

    /// 429 的等待窗口是全任务共享的：一个线程开窗，其它线程只等剩余时间，
    /// 不重复开窗（否则 32 条连接会把日志刷成 32 行、还各自睡满 30 秒）。
    #[test]
    fn throttle_window_is_shared_across_threads() {
        let e = eng(1);
        let inner = e.inner.clone();
        let t = std::thread::spawn(move || inner.throttle_wait_for(800));
        std::thread::sleep(Duration::from_millis(150));
        let t0 = Instant::now();
        e.inner.throttle_wait_for(800);
        let waited = t0.elapsed();
        t.join().unwrap();
        assert_eq!(
            e.inner.throttle_rounds.load(Ordering::SeqCst),
            1,
            "同一窗口内不重复开窗"
        );
        assert!(
            waited < Duration::from_millis(750),
            "第二次只等剩余时间（等了 {waited:?}），不该再睡满 800ms"
        );
    }

    /// 同族节点候选：只对"第一段以 -数字 结尾"的主机名生效，且不含自己。
    #[test]
    fn host_variants_only_for_sharded_hosts() {
        let v = host_variants("cdn-lfs-cn-1.modelscope.cn");
        assert!(
            v.contains(&"cdn-lfs-cn-2.modelscope.cn".to_string()),
            "{v:?}"
        );
        assert!(!v.contains(&"cdn-lfs-cn-1.modelscope.cn".to_string()));
        assert!(v.len() <= MAX_HOST_CANDIDATES);
        assert!(host_variants("example.com").is_empty());
        assert!(host_variants("cdn.example.com").is_empty());
    }

    /// 换主机时路径、查询串、端口都要原样保留（签名参数在查询串里）。
    #[test]
    fn replace_host_keeps_path_and_query() {
        let u = "https://cdn-lfs-cn-1.modelscope.cn/prod/x.bin?a=1&auth_key=abc";
        assert_eq!(
            replace_host(u, "cdn-lfs-cn-2.modelscope.cn").as_deref(),
            Some("https://cdn-lfs-cn-2.modelscope.cn/prod/x.bin?a=1&auth_key=abc")
        );
        assert_eq!(
            replace_host("https://h:8443/a/b", "h2").as_deref(),
            Some("https://h2:8443/a/b")
        );
        assert_eq!(host_of(u).as_deref(), Some("cdn-lfs-cn-1.modelscope.cn"));
    }

    /// 请求目标：解析过且来源匹配就用真实地址（省掉每块的跳转）；否则用原地址。
    #[test]
    fn request_target_prefers_cached_resolved_url() {
        let src = "https://modelscope.cn/x?download=true";
        let cdn = "https://cdn-lfs-cn-1.modelscope.cn/prod/x?auth_key=k";
        assert_eq!(
            choose_target(src, None, None, None),
            src,
            "没解析过用原地址"
        );
        assert_eq!(
            choose_target(src, Some(src), Some(cdn), None),
            cdn,
            "解析过且来源匹配，直接用真实地址"
        );
        assert_eq!(
            choose_target("https://other/x", Some(src), Some(cdn), None),
            "https://other/x",
            "来源不匹配不能套用（自动选源的其它候选）"
        );
        assert_eq!(
            choose_target(
                src,
                Some(src),
                Some(cdn),
                Some("cdn-lfs-cn-2.modelscope.cn")
            ),
            "https://cdn-lfs-cn-2.modelscope.cn/prod/x?auth_key=k",
            "换节点只换主机"
        );
    }

    /// 换节点：一次换一个，候选换完就停；清掉之后回到原节点。
    #[test]
    fn rotate_host_walks_the_candidates() {
        let e = eng(1);
        *e.inner.final_url.lock().unwrap() =
            Some("https://cdn-lfs-cn-1.modelscope.cn/x.bin?auth_key=k".to_string());
        assert!(e.inner.rotate_host());
        assert_eq!(
            e.inner.forced_host.lock().unwrap().as_deref(),
            Some("cdn-lfs-cn-2.modelscope.cn")
        );
        assert!(e.inner.rotate_host());
        assert!(e.inner.rotate_host());
        assert!(!e.inner.rotate_host(), "候选换完就该停");
        e.inner.clear_host_switch();
        assert!(e.inner.forced_host.lock().unwrap().is_none());
        assert_eq!(e.inner.host_idx.load(Ordering::SeqCst), 0);
    }

    /// 判死的备用节点不再反复试（实测 cn-3/cn-4 不存在，反复撞只会刷屏）。
    #[test]
    fn dead_hosts_are_skipped_on_rotate() {
        let e = eng(1);
        *e.inner.final_url.lock().unwrap() =
            Some("https://cdn-lfs-cn-1.modelscope.cn/x.bin?auth_key=k".to_string());
        e.inner.mark_host_dead("cdn-lfs-cn-2.modelscope.cn");
        assert!(e.inner.rotate_host());
        assert_eq!(
            e.inner.forced_host.lock().unwrap().as_deref(),
            Some("cdn-lfs-cn-3.modelscope.cn"),
            "cn-2 判死后应该跳到 cn-3"
        );
        e.inner.mark_host_dead("cdn-lfs-cn-3.modelscope.cn");
        e.inner.mark_host_dead("cdn-lfs-cn-4.modelscope.cn");
        assert!(!e.inner.rotate_host(), "全判死后不再换");
        assert!(
            e.inner.forced_host.lock().unwrap().is_none(),
            "应回到原地址"
        );
    }

    /// 连续连不上要能触发"并发刹车"：并发收到 1、本任务不再加压、并且切到短超时。
    #[test]
    fn repeated_connect_failures_brake_concurrency() {
        let e = eng(1);
        for _ in 0..(BRAKE_AFTER - 1) {
            e.inner.note_connect_fail();
        }
        assert!(
            !e.inner.ramp_disabled.load(Ordering::SeqCst),
            "没到阈值不该刹车"
        );
        e.inner.note_connect_fail();
        assert!(e.inner.ramp_disabled.load(Ordering::SeqCst));
        assert_eq!(e.inner.allowed.load(Ordering::SeqCst), 1);
        assert!(e.inner.fast_connect.load(Ordering::SeqCst));
    }

    /// 失败的"密度"判据：隔得够久就该重新起算（真等 60 秒没法在单测里等）。
    #[test]
    fn sparse_failures_start_a_fresh_streak() {
        assert!(reset_fail_streak(Duration::from_secs(61)));
        assert!(!reset_fail_streak(Duration::from_secs(5)));
        assert!(!reset_fail_streak(Duration::from_secs(59)));
    }

    #[test]
    fn growing_gate_keeps_existing_workers_counted() {
        let g = Gate::new(1);
        g.acquire();
        g.expand(2);
        g.acquire();
        g.acquire();
        g.shrink(1);
        g.release(1);
        g.release(1);
        assert_eq!(g.m.lock().unwrap().in_use, 1);
        g.release(1);
        assert_eq!(g.m.lock().unwrap().in_use, 0);
    }

    /// 刹车之后新连接要被挡住，直到在跑的那几条自己结束 —— 这就是"降到单连接"。
    #[test]
    fn gate_cap_stops_new_connections_until_drained() {
        let g = Arc::new(Gate::new(4));
        g.acquire();
        g.acquire(); // 两条在跑
        g.shrink(1);
        let (tx, rx) = std::sync::mpsc::channel();
        let g2 = Arc::clone(&g);
        thread::spawn(move || {
            g2.acquire();
            let _ = tx.send(());
        });
        assert!(
            rx.recv_timeout(Duration::from_millis(200)).is_err(),
            "还有 2 条在跑，不该再放行"
        );
        g.release(1);
        assert!(
            rx.recv_timeout(Duration::from_millis(200)).is_err(),
            "还剩 1 条在跑，仍不该放行"
        );
        g.release(1);
        assert!(
            rx.recv_timeout(Duration::from_secs(2)).is_ok(),
            "都跑完了应该放行一条"
        );
    }

    /// 加压闸门别又抬回 80%：实测那样会让 10 MB 文件只吃到 13/32 条连接就停手。
    #[test]
    fn ramp_gate_stays_low_enough_to_fill_connections() {
        assert!(RAMP_GAIN <= 0.2, "闸门被抬高了：{RAMP_GAIN}");
        assert!(keep_ramping(0.15), "小幅正增益也要继续加连接");
        assert!(keep_ramping(RAMP_GAIN), "刚好过线要算过");
        assert!(!keep_ramping(0.0), "完全没变快才停");
        assert!(!keep_ramping(-0.2), "变慢了立刻停");
    }

    /// 分块轮转：并发时错开（分摊实例），失败时换下一个。
    #[test]
    fn rotate_pick_spreads_chunks_then_walks_on_retry() {
        assert_eq!(rotate_pick(0, 0, 0, 3), 0);
        assert_eq!(rotate_pick(0, 1, 0, 3), 1);
        assert_eq!(rotate_pick(0, 2, 0, 3), 2);
        assert_eq!(rotate_pick(0, 3, 0, 3), 0, "分块号超过候选数要回绕");
        assert_eq!(rotate_pick(0, 0, 1, 3), 1, "失败一次换下一个实例");
        assert_eq!(rotate_pick(0, 0, 2, 3), 2);
        assert_eq!(rotate_pick(0, 7, 5, 1), 0, "只有一个候选时恒为 0");
        assert_eq!(rotate_pick(0, 0, 0, 0), 0, "没有活候选时不能除零");
    }

    /// 筛活判死的实例不再被选中；第一块从开工选中的那个开始。
    #[test]
    fn dead_sources_are_skipped_and_pick_offsets_the_first_chunk() {
        let e = eng(3);
        *e.inner.pick.lock().unwrap() = 1;
        e.inner.mark_src_dead(2);
        let picked: Vec<usize> = (0..4).map(|c| e.inner.src_for(c, 0)).collect();
        assert!(!picked.contains(&2), "判死的实例不该再被选到：{picked:?}");
        assert_eq!(picked[0], 1, "第一块从开工选中的那个开始，不撞已知死源");

        // 全被判死时退回第一个候选 —— 宁可重试也别一块都不下
        for i in 0..3 {
            e.inner.mark_src_dead(i);
        }
        assert_eq!(e.inner.src_for(0, 0), 0);
    }

    /// 只有真的掉下来才重新加压：小幅波动不该把连接数再拱一轮。
    #[test]
    fn rearm_only_when_speed_falls_well_below_peak() {
        const M: f64 = 1_048_576.0;
        assert!(!should_rearm(3.5 * M, 3.4 * M), "3% 的波动不该重新加压");
        assert!(!should_rearm(3.5 * M, 3.5 * M * 0.7), "掉到 70% 还在容忍区");
        assert!(
            should_rearm(3.5 * M, 0.9 * M),
            "掉到 26%（实测那种限速）必须重开一轮"
        );
        assert!(!should_rearm(0.0, 0.0), "还没测出峰值时不动");
    }

    /// 没有候选（非 GitHub 链接）时行为与加这个功能之前完全一致：用原地址。
    #[test]
    fn single_source_keeps_using_the_plain_url() {
        let e = eng(0);
        let (idx, url) = e.inner.src_for_attempt(5, 3);
        assert_eq!(idx, None);
        assert_eq!(url, "http://127.0.0.1:1/x.bin");
    }
}

#[cfg(windows)]
fn publish(src: &Path, dst: &Path) -> std::io::Result<()> {
    use std::os::windows::ffi::OsStrExt;
    #[link(name = "kernel32")]
    extern "system" {
        fn MoveFileW(src: *const u16, dst: *const u16) -> i32;
    }
    let wide = |p: &Path| {
        p.as_os_str()
            .encode_wide()
            .chain(Some(0))
            .collect::<Vec<_>>()
    };
    let (a, b) = (wide(src), wide(dst));
    // Both buffers are NUL-terminated and live through the call. MoveFileW never replaces a destination.
    if unsafe { MoveFileW(a.as_ptr(), b.as_ptr()) } == 0 {
        Err(std::io::Error::last_os_error())
    } else {
        Ok(())
    }
}
#[cfg(not(windows))]
fn publish(src: &Path, dst: &Path) -> std::io::Result<()> {
    fs::hard_link(src, dst)?;
    fs::remove_file(src)
}
