//! Tauri 后端：把界面（Vue）和自研引擎（`dlengine`）接起来。
//!
//! 职责划分刻意保持很薄：命令层只做「校验输入 → 建引擎 → 起线程 → 把引擎的事件转发给界面」，
//! 真正的下载逻辑、重试、续传、自适应加压全在 `dlengine` 里（那边有 12 个测试覆盖）。

mod bridge;
mod directories;
mod dto;
mod proxy;
mod take;
mod tunnel;

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;

use dlengine::{
    human, human_f, Config, Engine, Event, EventFn, Outcome, UA_CHROME, UA_FIREFOX, UA_HONEST,
};
use tauri::menu::{Menu, MenuItem, PredefinedMenuItem};
use tauri::tray::{MouseButton, MouseButtonState, TrayIconBuilder, TrayIconEvent};
use tauri::{AppHandle, Emitter, Manager, State};

use dto::{DoneDto, LineDoneDto, LineTickDto, ProgressDto};
// 地址规范化 / 文件名去重挪到了引擎里：命令行 `dl` 也要用同一套（别抄两份）
use dlengine::naming::normalize_url;
use proxy::resolve_proxy;

/// 界面上的 UA 选项 -> 引擎要用的 UA 串。
///
/// 界面只传**选项名**，具体字符串只在这里和引擎里各有一份（引擎是唯一的定义处），
/// 免得同一个 UA 串在两处各写一遍、以后只改了一处。
/// 认不出来的值按"用户自定义的整串"处理。
fn resolve_ua(preset: Option<&str>) -> Option<String> {
    match preset.unwrap_or("").trim() {
        "" | "auto" => None, // 自动：交给引擎的 UA 梯队
        "chrome" => Some(UA_CHROME.to_string()),
        "firefox" => Some(UA_FIREFOX.to_string()),
        "dloader" => Some(UA_HONEST.to_string()),
        other => Some(other.to_string()),
    }
}

/// 同一时刻只允许一个任务（v0 的简化；队列放在后面做）。
use serde::{Deserialize, Serialize};

#[derive(Default)]
pub struct Tasks {
    current: Mutex<Option<Arc<Engine>>>,
    running: AtomicBool,
    /// 测速也在跑的时候，不允许同时下东西（两者会互相抢带宽，测出来的数就不准）
    line_testing: AtomicBool,
    /// 这次取消要不要把已经下好的部分删掉。
    ///
    /// 必须在**下载线程结束之后**才删：Windows 上文件还被引擎句柄占着的时候删不掉。
    /// 所以这里只是立个旗子，真正动手的是下载线程收尾那一步。
    delete_on_cancel: AtomicBool,
    /// 最近一次任务结束的结论。队列执行器靠它把 Running 改成完成/失败/取消。
    last_done: Mutex<Option<DoneDto>>,
    /// 最近一次"测速"测出来的宽带上限（B/s）。用来给新任务定"单连接够不够快"的阈值。
    ///
    /// 只存在内存里：换网后重测一次即可；重启就回到默认值（宁可保守，也不拿旧网的数字瞎判断）。
    line_bps: Mutex<Option<f64>>,
}

/// 单连接"够快"的阈值。
///
/// 规则：**取"老默认 8MB/s"与"宽带上限的 25%"中的大者，最高 64MB/s**。
/// 这样只会比原来更敢加压、不会更保守：
/// - 没测过速 / 小带宽 → 仍是 8MB/s（老行为）；
/// - 500Mbps 的线 → 15.6MB/s，单连接跑不到就继续加连接；
/// - 千兆以上 → 封顶 64MB/s，避免阈值高到永远"达不到"而无限加压。
fn slow_bps_for(line_bps: Option<f64>) -> f64 {
    const FLOOR: f64 = 8.0 * 1024.0 * 1024.0;
    const CEIL: f64 = 64.0 * 1024.0 * 1024.0;
    match line_bps {
        Some(v) if v > 0.0 => (v * 0.25).max(FLOOR).min(CEIL),
        _ => FLOOR,
    }
}

/// 队列里的一个任务：**每条任务有自己的链接和保存目录**。
///
/// 可序列化：整条队列会落盘（见 `save_queue_to`），重启后恢复。
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Job {
    #[serde(flatten)]
    history: JobHistory,
    id: u64,
    url: String,
    dir: String,
    proxy: String,
    cookie: String,
    ua: String,
    referrer: Option<String>,
    name: String,
    state: JobState,
    message: Option<String>,
    resumable: bool,
}

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct JobHistory {
    #[serde(default)]
    output_path: Option<String>,
    #[serde(default)]
    file_size: Option<u64>,
    #[serde(default)]
    created_at: Option<u64>,
    #[serde(default)]
    started_at: Option<u64>,
    #[serde(default)]
    finished_at: Option<u64>,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
enum JobState {
    Pending,
    Running,
    Done,
    Failed,
    Cancelled,
}

impl JobState {
    fn as_str(self) -> &'static str {
        match self {
            JobState::Pending => "pending",
            JobState::Running => "running",
            JobState::Done => "done",
            JobState::Failed => "failed",
            JobState::Cancelled => "cancelled",
        }
    }
}

/// 多任务队列：同一时刻跑一个，其余排队。
///
/// 为什么串行而不是同时下：多个大文件同时跑会互相抢带宽，"排队"本来就是用户要的行为；
/// 而且引擎的加压/刹车逻辑是按"整条带宽"设计的，同时跑会互相干扰测速与刹车判据。
#[derive(Default)]
pub struct Queue {
    saving: Mutex<()>,
    jobs: Mutex<Vec<Job>>,
    recovery_notice: Mutex<Option<String>>,
    backup_warning: Mutex<Option<String>>,
    next_id: AtomicU64,
    paused: AtomicBool,
    /// 当前正在跑的任务 id（取消 / 界面高亮用）
    current: Mutex<Option<u64>>,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct JobDto {
    #[serde(flatten)]
    history: JobHistory,
    file_available: Option<bool>,
    id: u64,
    url: String,
    dir: String,
    name: String,
    state: String,
    message: Option<String>,
    resumable: bool,
}

/// 队列 → 界面的事件载荷：任务列表 + 是否暂停。
fn queue_payload(q: &Queue) -> serde_json::Value {
    let jobs = q.jobs.lock().unwrap();
    let list: Vec<JobDto> = jobs
        .iter()
        .map(|j| JobDto {
            history: j.history.clone(),
            file_available: j
                .history
                .output_path
                .as_ref()
                .map(|p| Path::new(p).is_file()),
            id: j.id,
            url: j.url.clone(),
            dir: j.dir.clone(),
            name: j.name.clone(),
            state: j.state.as_str().to_string(),
            message: j.message.clone(),
            resumable: j.resumable,
        })
        .collect();
    serde_json::json!({
        "paused": q.paused.load(Ordering::SeqCst),
        "jobs": list,
        "recoveryNotice": q.recovery_notice.lock().unwrap().clone(),
        "backupWarning": q.backup_warning.lock().unwrap().clone(),
    })
}

// ---------------- 队列持久化 ----------------

/// 队列落盘路径：和设置同目录（`%APPDATA%\<identifier>\queue.json`）。
fn queue_state_path(app: &AppHandle) -> PathBuf {
    app.path()
        .app_config_dir()
        .unwrap_or_else(|_| PathBuf::from("."))
        .join("queue.json")
}

/// 把整条队列写成 JSON。**先写临时文件再改名**：中途崩了也不会留下半截文件。
fn save_queue_to(path: &Path, q: &Queue) -> Result<(), String> {
    let _guard = q.saving.lock().unwrap();
    let jobs = q.jobs.lock().unwrap().clone();
    write_jobs(path, q, &jobs)
}
fn write_jobs(path: &Path, q: &Queue, jobs: &[Job]) -> Result<(), String> {
    let payload = serde_json::json!({
        "nextId": q.next_id.load(Ordering::SeqCst),
        "paused": q.paused.load(Ordering::SeqCst),
        "jobs": jobs,
    });
    if let Some(dir) = path.parent() {
        if !dir.as_os_str().is_empty() {
            std::fs::create_dir_all(dir).map_err(|e| format!("建配置目录失败：{e}"))?;
        }
    }
    let bytes = payload.to_string();
    replace_queue_snapshot(path, bytes.as_bytes()).map_err(|e| format!("写队列失败：{e}"))?;
    // 主文件提交后，副本失败也不能让调用方撤销已落盘的入队操作。
    *q.backup_warning.lock().unwrap() =
        replace_queue_snapshot(&queue_backup_path(path), bytes.as_bytes())
            .err()
            .map(|_| "任务已保存，但更新队列备份失败。".into());
    Ok(())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct QueueSnapshot {
    #[serde(default)]
    next_id: u64,
    #[serde(default)]
    paused: bool,
    jobs: Vec<Job>,
}

fn queue_backup_path(path: &Path) -> PathBuf {
    path.with_extension("json.bak")
}

fn queue_sidecar(path: &Path, kind: &str) -> PathBuf {
    static SEQUENCE: AtomicU64 = AtomicU64::new(0);
    let mut name = path.as_os_str().to_owned();
    name.push(format!(
        ".{kind}.{}.{}.{}",
        std::process::id(),
        now_millis(),
        SEQUENCE.fetch_add(1, Ordering::Relaxed)
    ));
    PathBuf::from(name)
}

fn write_queue_sidecar(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    let mut file = std::fs::File::create_new(path)?;
    file.write_all(bytes)?;
    file.sync_all()
}

fn replace_queue_snapshot(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    match std::fs::read(path) {
        Ok(old) => {
            if serde_json::from_slice::<QueueSnapshot>(&old).is_err() {
                write_queue_sidecar(&queue_sidecar(path, "damaged"), &old)?;
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    let temp = queue_sidecar(path, "tmp");
    write_queue_sidecar(&temp, bytes)?;
    std::fs::rename(temp, path)
}

fn read_queue_snapshot(path: &Path) -> std::io::Result<QueueSnapshot> {
    serde_json::from_slice(&std::fs::read(path)?)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
}

/// 读回上次的队列。返回恢复了几条。
///
/// **上次还在跑（Running）的任务要改回 Pending**：进程退出时它被硬生生打断了，
/// 续传由引擎的 `.dshresume` 存档负责（文件名一致就会自动接着下）；
/// 若还标着 Running，执行器永远不会再捡它，等于任务卡死在"下载中"。
fn load_queue_from(path: &Path, q: &Queue) -> usize {
    use std::io::ErrorKind::NotFound;
    let (snapshot, recovered) = match read_queue_snapshot(path) {
        Ok(snapshot) => (snapshot, false),
        Err(primary) => match read_queue_snapshot(&queue_backup_path(path)) {
            Ok(backup) => {
                *q.recovery_notice.lock().unwrap() =
                    Some("已从队列备份恢复任务，请核对任务和状态。".into());
                (backup, true)
            }
            Err(backup) if primary.kind() == NotFound && backup.kind() == NotFound => return 0,
            Err(_) => {
                *q.recovery_notice.lock().unwrap() = Some(
                    "无法读取任务队列和备份。现有记录文件已保留，可检查后重新添加任务。".into(),
                );
                return 0;
            }
        },
    };
    let mut jobs = snapshot.jobs;
    let mut max_id = 0u64;
    for j in &mut jobs {
        if j.state == JobState::Running {
            j.state = JobState::Pending;
            j.message = Some("上次退出时中断，已重新排队".into());
        }
        max_id = max_id.max(j.id);
    }
    q.next_id.store(
        snapshot.next_id.max(max_id.saturating_add(1)),
        Ordering::SeqCst,
    );
    q.paused
        .store(snapshot.paused || recovered, Ordering::SeqCst);
    let n = jobs.len();
    *q.jobs.lock().unwrap() = jobs;
    n
}

/// 队列每次变化都落盘。
///
/// 挂在 `emit_queue` 里而不是每个命令里各写一遍：**所有队列变更都会走到它**
/// （入队 / 暂停 / 移除 / 插队 / 清空 / 取消 / 执行器改状态），漏一个入口就会
/// 出现"界面上变了、重启却没变"的怪事。
fn persist_queue(app: &AppHandle, q: &Queue) {
    if let Err(e) = save_queue_to(&queue_state_path(app), q) {
        let _ = app.emit("dl-log", format!("⚠ 队列保存失败：{e}"));
    }
}

fn emit_queue(app: &AppHandle, q: &Queue) {
    persist_queue(app, q);
    let _ = app.emit("dl-queue", queue_payload(q));
}

/// 从链接里取一个给人看的名字（最后一段路径，去掉查询串）。
fn url_name(url: &str) -> String {
    let no_q = url.split('?').next().unwrap_or(url);
    let last = no_q
        .trim_end_matches('/')
        .rsplit('/')
        .next()
        .unwrap_or(no_q);
    if last.is_empty() {
        dlengine::util::sanitize_name(no_q)
    } else {
        dlengine::util::sanitize_name(last)
    }
}

/// 入队（界面和浏览器接管共用）。只做校验 + 记录，真正开始由执行器负责。
#[allow(clippy::too_many_arguments)]
fn queue_commit(path: &Path, q: &Queue, job: Job) -> Result<(), String> {
    let _guard = q.saving.lock().unwrap();
    let mut jobs = q.jobs.lock().unwrap();
    let mut next = jobs.clone();
    next.push(job);
    write_jobs(path, q, &next)?;
    *jobs = next;
    Ok(())
}

fn enqueue_inner(
    app: &AppHandle,
    q: &Queue,
    url: String,
    dir: String,
    proxy: Option<String>,
    cookie: Option<String>,
    ua: Option<String>,
    referrer: Option<String>,
) -> Result<u64, String> {
    let url = normalize_url(&url)?;
    let dir = dir.trim().to_string();
    if dir.is_empty() {
        return Err("保存目录不能为空".into());
    }
    let id = q.next_id.fetch_add(1, Ordering::SeqCst);
    let name = url_name(&url);
    queue_commit(
        &queue_state_path(app),
        q,
        Job {
            history: JobHistory {
                created_at: Some(now_millis()),
                ..Default::default()
            },
            id,
            url,
            dir,
            proxy: proxy.unwrap_or_default(),
            cookie: cookie.unwrap_or_default(),
            ua: ua.unwrap_or_default(),
            referrer,
            name,
            state: JobState::Pending,
            message: None,
            resumable: false,
        },
    )?;
    let _ = app.emit("dl-queue", queue_payload(q));

    Ok(id)
}

#[tauri::command]
#[allow(clippy::too_many_arguments)]
fn enqueue(
    app: AppHandle,
    queue: State<'_, Queue>,
    url: String,
    dir: String,
    proxy: Option<String>,
    cookie: Option<String>,
    ua: Option<String>,
    manual_dir: Option<bool>,
) -> Result<u64, String> {
    let dir = if manual_dir.unwrap_or(true) {
        dir
    } else {
        resolve_directory(app.state::<AppSettings>(), url.clone(), None)?
    };
    enqueue_inner(&app, &queue, url, dir, proxy, cookie, ua, None)
}

#[tauri::command]
fn list_jobs(queue: State<'_, Queue>) -> serde_json::Value {
    queue_payload(&queue)
}

#[tauri::command]
fn set_queue_paused(app: AppHandle, queue: State<'_, Queue>, paused: bool) {
    queue.paused.store(paused, Ordering::SeqCst);
    emit_queue(&app, &queue);
}

#[tauri::command]
fn remove_job(app: AppHandle, queue: State<'_, Queue>, id: u64) {
    {
        let mut jobs = queue.jobs.lock().unwrap();
        // 正在跑的不允许直接移除（先取消），避免"界面没了但引擎还在写"
        jobs.retain(|j| !(j.id == id && j.state != JobState::Running));
    }
    emit_queue(&app, &queue);
}

/// 把一条**排队中**的任务挪到队首（插队）。返回是否真的挪了。
///
/// 正在下载的那个不动 —— 插队只影响"下一个跑谁"，不打断当前任务。
fn promote_in(jobs: &mut Vec<Job>, id: u64) -> bool {
    let Some(pos) = jobs.iter().position(|j| j.id == id) else {
        return false;
    };
    if jobs[pos].state != JobState::Pending {
        return false;
    }
    let job = jobs.remove(pos);
    jobs.insert(0, job);
    true
}

#[tauri::command]
fn promote_job(app: AppHandle, queue: State<'_, Queue>, id: u64) {
    {
        let mut jobs = queue.jobs.lock().unwrap();
        promote_in(&mut jobs, id);
    }
    emit_queue(&app, &queue);
}

fn retain_unfinished(jobs: &mut Vec<Job>) {
    jobs.retain(|j| j.state != JobState::Done);
}

#[tauri::command]
fn clear_finished(app: AppHandle, queue: State<'_, Queue>) {
    {
        let mut jobs = queue.jobs.lock().unwrap();
        retain_unfinished(&mut jobs);
    }
    emit_queue(&app, &queue);
}

#[tauri::command]
fn cancel_job(
    app: AppHandle,
    queue: State<'_, Queue>,
    tasks: State<'_, Tasks>,
    id: u64,
    delete: Option<bool>,
) {
    {
        let mut jobs = queue.jobs.lock().unwrap();
        if let Some(j) = jobs.iter_mut().find(|j| j.id == id) {
            if j.state == JobState::Pending {
                j.state = JobState::Cancelled;
                j.history.finished_at = Some(now_millis());
                j.message = Some("排队中被取消".into());
            }
        }
    }
    // 正在跑的那个：交给现有取消机制（置旗子 + 引擎 cancel）
    if *queue.current.lock().unwrap() == Some(id) {
        tasks
            .delete_on_cancel
            .store(delete.unwrap_or(false), Ordering::SeqCst);
        if let Some(e) = tasks.current.lock().unwrap().as_ref() {
            e.cancel();
        }
    }
    emit_queue(&app, &queue);
}

/// 用这条任务自己的链接/目录/代理/Cookie/UA 重新入队（续传由引擎的存档负责）。
#[tauri::command]
fn retry_job(app: AppHandle, queue: State<'_, Queue>, id: u64) -> Result<u64, String> {
    let (url, dir, proxy, cookie, ua, referrer) = {
        let jobs = queue.jobs.lock().unwrap();
        let j = jobs
            .iter()
            .find(|j| j.id == id)
            .ok_or_else(|| "任务不存在".to_string())?;
        (
            j.url.clone(),
            j.dir.clone(),
            j.proxy.clone(),
            j.cookie.clone(),
            j.ua.clone(),
            j.referrer.clone(),
        )
    };
    enqueue_inner(
        &app,
        &queue,
        url,
        dir,
        (!proxy.is_empty()).then_some(proxy),
        (!cookie.is_empty()).then_some(cookie),
        (!ua.is_empty()).then_some(ua),
        referrer,
    )
}

/// 删掉"已下载的部分"，让取消变成"当作没下过"。
///
/// 返回 (删掉的字节数, 是否删干净)。单独抽出来是因为要在下载线程结束后调用，
/// 且这里必须能单测——删错东西是不可接受的。
fn remove_partial_files(dest: &Path, state: &Path) -> (u64, bool) {
    let bytes = std::fs::metadata(dest).map(|m| m.len()).unwrap_or(0);
    for f in [dest, state] {
        if f.exists() {
            let _ = std::fs::remove_file(f);
        }
    }
    (bytes, !dest.exists())
}

/// 持久化的应用设置。
///
/// 目前只有一项：**叉掉窗口之后是收进托盘继续待命，还是直接退出进程**。
/// 存在后端而不是 localStorage，是因为"关窗口"这个动作由 Rust 侧的窗口事件处理，
/// 界面没加载完（或崩了）时也不该让行为不确定。
#[derive(Default)]
pub struct AppSettings {
    close_to_tray: AtomicBool,
    directory_rules: Mutex<Vec<directories::DirectoryRule>>,
    saving: Mutex<()>,
}

fn settings_path(app: &AppHandle) -> PathBuf {
    app.path()
        .app_config_dir()
        .unwrap_or_else(|_| PathBuf::from("."))
        .join("settings.json")
}

fn load_settings(app: &AppHandle) -> AppSettings {
    let saved = std::fs::read_to_string(settings_path(app))
        .ok()
        .and_then(|s| serde_json::from_str::<serde_json::Value>(&s).ok())
        .unwrap_or_default();
    let close_to_tray = saved
        .get("close_to_tray")
        .and_then(|b| b.as_bool())
        .unwrap_or(true);
    let mut rules = saved
        .get("directoryRules")
        .cloned()
        .and_then(|v| serde_json::from_value::<Vec<directories::DirectoryRule>>(v).ok())
        .unwrap_or_default();
    if directories::validate(&mut rules).is_err() {
        rules.clear();
    }
    AppSettings {
        close_to_tray: AtomicBool::new(close_to_tray),
        directory_rules: Mutex::new(rules),
        saving: Mutex::new(()),
    }
}

#[tauri::command]
fn get_settings(settings: State<'_, AppSettings>) -> serde_json::Value {
    serde_json::json!({
        "closeToTray": settings.close_to_tray.load(Ordering::SeqCst),
        "directoryRules": settings.directory_rules.lock().unwrap().clone(),
    })
}

#[tauri::command]
fn set_close_to_tray(
    app: AppHandle,
    settings: State<'_, AppSettings>,
    enabled: bool,
) -> Result<(), String> {
    let _guard = settings.saving.lock().unwrap();
    update_settings(&app, "close_to_tray", serde_json::json!(enabled))?;
    settings.close_to_tray.store(enabled, Ordering::SeqCst);
    Ok(())
}

fn update_settings(app: &AppHandle, key: &str, value: serde_json::Value) -> Result<(), String> {
    let p = settings_path(&app);
    if let Some(dir) = p.parent() {
        std::fs::create_dir_all(dir).map_err(|e| format!("建配置目录失败：{e}"))?;
    }
    let mut saved = match std::fs::read(&p) {
        Ok(bytes) => serde_json::from_slice::<serde_json::Value>(&bytes)
            .map_err(|_| "设置文件损坏，请保留并检查原文件")?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => serde_json::json!({}),
        Err(e) => return Err(format!("读取设置失败：{e}")),
    };
    let object = saved.as_object_mut().ok_or("设置文件格式无效")?;
    object.insert(key.to_owned(), value);
    let temp = queue_sidecar(&p, "tmp");
    write_queue_sidecar(&temp, saved.to_string().as_bytes())
        .map_err(|e| format!("写设置失败：{e}"))?;
    std::fs::rename(temp, p).map_err(|e| format!("保存设置失败：{e}"))?;
    Ok(())
}

#[tauri::command]
fn save_directory_rules(
    app: AppHandle,
    settings: State<'_, AppSettings>,
    mut rules: Vec<directories::DirectoryRule>,
) -> Result<(), String> {
    directories::validate(&mut rules)?;
    let _guard = settings.saving.lock().unwrap();
    update_settings(&app, "directoryRules", serde_json::json!(rules))?;
    *settings.directory_rules.lock().unwrap() = rules;
    Ok(())
}

#[tauri::command]
fn resolve_directory(
    settings: State<'_, AppSettings>,
    url: String,
    manual: Option<String>,
) -> Result<String, String> {
    if let Some(dir) = manual.filter(|d| !d.trim().is_empty()) {
        return Ok(dir);
    }
    let url = normalize_url(&url)?;
    Ok(directories::select(
        &settings.directory_rules.lock().unwrap(),
        &url,
        &default_dir(),
    ))
}

/// 默认保存目录：`%USERPROFILE%\Downloads`
#[tauri::command]
fn default_dir() -> String {
    let home = std::env::var("USERPROFILE").unwrap_or_else(|_| ".".to_string());
    PathBuf::from(home)
        .join("Downloads")
        .to_string_lossy()
        .into_owned()
}

/// 读系统剪贴板里的文本（界面「粘贴」按钮用）。
///
/// 放在后端而不是 `navigator.clipboard`：WebView2 对剪贴板读权限的口径不稳定，
/// 而后端读系统剪贴板没有"安全上下文/用户手势"这些前提。
#[tauri::command]
fn read_clipboard() -> Result<String, String> {
    let mut cb = arboard::Clipboard::new().map_err(|e| format!("打不开剪贴板：{e}"))?;
    cb.get_text().map_err(|e| format!("剪贴板里没有文本：{e}"))
}

/// 界面右上角显示的版本号。
///
/// 以前这串是**写死在 `ui/index.html` 里的**，于是 `tauri.conf.json` 升到 0.5.0 之后窗口还在
/// 显示 v0.4.0（用户当场发现）。版本只该有一个来源：exe 自己的资源版本就等于
/// `tauri.conf.json` 的 `version`，所以让界面来问，而不是再抄一份。
#[tauri::command]
fn app_version(app: AppHandle) -> String {
    app.package_info().version.to_string()
}

/// 浏览器接管的两条"忽略"计数（各自的日志额度互不占用）
#[derive(Default)]
struct TakeGate {
    busy: take::Throttle,
    history: take::Throttle,
}

/// 当前时间（毫秒时间戳）。只用来和浏览器给的 `started_at` 比先后。
fn now_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// 队列执行器：同一时刻只跑一个，跑完一个再拿下一个。
///
/// 轮询而不是事件驱动：任务结束的判据是下载线程/看门狗把 `running` 复位，
/// 轮询它最简单也不会漏（400ms 一次，开销可以忽略）。
fn start_runner(app: AppHandle) {
    thread::spawn(move || loop {
        thread::sleep(std::time::Duration::from_millis(400));
        let queue = app.state::<Queue>();
        let tasks = app.state::<Tasks>();
        if queue.paused.load(Ordering::SeqCst)
            || tasks.line_testing.load(Ordering::SeqCst)
            || tasks.running.load(Ordering::SeqCst)
        {
            continue;
        }
        let next = {
            let mut jobs = queue.jobs.lock().unwrap();
            jobs.iter_mut()
                .find(|j| j.state == JobState::Pending)
                .map(|j| {
                    j.state = JobState::Running;
                    j.history.started_at.get_or_insert_with(now_millis);
                    (
                        j.id,
                        j.url.clone(),
                        j.dir.clone(),
                        j.proxy.clone(),
                        j.cookie.clone(),
                        j.ua.clone(),
                        j.referrer.clone(),
                    )
                })
        };
        let Some((id, url, dir, proxy, cookie, ua, referrer)) = next else {
            continue;
        };
        *queue.current.lock().unwrap() = Some(id);
        emit_queue(&app, &queue);
        let _ = app.emit("dl-log", format!("队列：开始第 {id} 个任务"));
        // 清掉上一次的结论，免得读到旧值
        *tasks.last_done.lock().unwrap() = None;
        let r = begin_download(
            &app,
            &tasks,
            url,
            dir,
            (!proxy.is_empty()).then_some(proxy),
            (!cookie.is_empty()).then_some(cookie),
            (!ua.is_empty()).then_some(ua),
            referrer,
        );
        match r {
            Err(e) => {
                let mut jobs = queue.jobs.lock().unwrap();
                if let Some(j) = jobs.iter_mut().find(|j| j.id == id) {
                    j.state = JobState::Failed;
                    j.message = Some(e);
                    j.history.finished_at = Some(now_millis());
                }
            }
            Ok(()) => {
                while tasks.running.load(Ordering::SeqCst) {
                    thread::sleep(std::time::Duration::from_millis(300));
                }
                let done = tasks.last_done.lock().unwrap().take();
                let mut jobs = queue.jobs.lock().unwrap();
                if let Some(j) = jobs.iter_mut().find(|j| j.id == id) {
                    match &done {
                        Some(d) => finish_job(j, d),
                        None => {
                            j.state = JobState::Failed;
                            j.message = Some("任务没有返回结果".into());
                        }
                    }
                }
            }
        }
        *queue.current.lock().unwrap() = None;
        emit_queue(&app, &queue);
    });
}

fn finish_job(job: &mut Job, done: &DoneDto) {
    job.state = if done.ok {
        JobState::Done
    } else if done.cancelled {
        JobState::Cancelled
    } else {
        JobState::Failed
    };
    job.message = done.message.clone();
    job.resumable = done.resumable;
    job.history.finished_at.get_or_insert_with(now_millis);
    job.history.output_path = done.output_path.clone();
    job.history.file_size = done.file_size;
    if let Some(path) = done.output_path.as_ref() {
        if let Some(name) = Path::new(path).file_name() {
            job.name = name.to_string_lossy().into_owned();
        }
    }
}

/// 真正建任务的地方。**界面和浏览器接管走的是同一条路**——不然两条路迟早行为不一致。
///
/// `referrer` 只有浏览器接管时才拿得到（扩展把"用户是从哪一页点的"带过来）。
#[allow(clippy::too_many_arguments)]
fn begin_download(
    app: &AppHandle,
    tasks: &Tasks,
    url: String,
    dir: String,
    proxy: Option<String>,
    cookie: Option<String>,
    ua: Option<String>,
    referrer: Option<String>,
) -> Result<(), String> {
    if tasks.running.load(Ordering::SeqCst) {
        return Err("已经有任务在下载了，先取消或者等它下完".into());
    }
    if tasks.line_testing.load(Ordering::SeqCst) {
        return Err("正在测速，等它跑完再下（不然两边抢带宽）".into());
    }
    let url = normalize_url(&url)?;
    // 自动选源：把 GitHub 这类"入口时通时不通"的链接展开成多个候选来源。非 GitHub 链接只得到
    // "原地址"一个候选，行为与加这个功能之前完全一致（规则见 dlengine::source 及其单测）。
    let sources = dlengine::candidates(&url);
    if sources.len() > 1 {
        let _ = app.emit(
            "dl-log",
            format!(
                "识别到 GitHub 链接：准备了 {} 个来源，会自动挑一个能用的",
                sources.len()
            ),
        );
    }
    // 代理优先级：用户填的 > 环境变量 > Windows 系统代理（本机地址不走代理）
    let proxy = resolve_proxy(proxy.as_deref().unwrap_or(""), &url)?;
    let cookie = cookie
        .map(|c| c.trim().to_string())
        .filter(|c| !c.is_empty());
    let dir = dir.trim().to_string();
    if dir.is_empty() {
        return Err("保存目录不能为空".into());
    }
    let dir = PathBuf::from(dir);
    std::fs::create_dir_all(&dir).map_err(|e| format!("没法创建保存目录：{e}"))?;

    // 让用户看得见"到底走了哪个代理"，排"梯子"的问题全靠这一行
    let _ = app.emit(
        "dl-log",
        match proxy.as_deref() {
            Some(p) => format!("代理：{}", proxy::redact_credentials(p)),
            None => "代理：直连（没填，也没检测到系统代理）".to_string(),
        },
    );

    // 引擎的事件 -> 界面事件
    let ev_app = app.clone();
    let events: EventFn = Arc::new(move |e| match e {
        Event::Log(s) => {
            let _ = ev_app.emit("dl-log", s);
        }
        Event::Progress(st) => {
            let _ = ev_app.emit("dl-progress", ProgressDto::from(st));
        }
    });

    // 目标先给个占位名：探到服务器给的真名之后再改（这样只探一次）
    let mut cfg = Config::new(url, dir.join("download.bin"));
    // **必须开着**：关掉的话 `.dshresume` 永远不会被读，界面上的"续传"就成了空话
    // （实测 2.4GB 下到 99.9% 卡住，重新开始只能从 0 重下）。
    cfg.resume = true;
    cfg.proxy = proxy;
    cfg.cookie = cookie;
    cfg.ua = resolve_ua(ua.as_deref());
    cfg.sources = sources;
    cfg.referrer = referrer;
    // 用最近一次「测速」的结果定阈值：换网后重测一次，之后的下载就按新网判断。
    // 没测过就退回引擎默认的 8MB/s（不改变老行为）。
    let line = app
        .try_state::<Tasks>()
        .and_then(|t| *t.line_bps.lock().unwrap());
    cfg.slow_bps = slow_bps_for(line);
    if let Some(l) = line {
        let _ = app.emit(
            "dl-log",
            format!(
                "单连接阈值：{}/s（按上次测速 {}/s 的 25% 算）",
                human_f(cfg.slow_bps),
                human_f(l)
            ),
        );
    }
    // UA 也报一行：站点 403 的时候，第一步就是看这里到底是哪一串
    let _ = app.emit(
        "dl-log",
        match cfg.ua.as_deref() {
            None => "用户代理：自动（先试 Chrome，被拒就换 Firefox、再换 dloader）".to_string(),
            Some(u) => format!("用户代理：{}", u.chars().take(60).collect::<String>()),
        },
    );
    let eng = Arc::new(Engine::new(cfg, events)?);

    tasks.running.store(true, Ordering::SeqCst);
    tasks.delete_on_cancel.store(false, Ordering::SeqCst); // 新任务从"取消=保留"开始

    // 界面和浏览器接管的任务都要通知前端启用进度和取消按钮。
    let _ = app.emit("dl-started", ());
    *tasks.current.lock().unwrap() = Some(Arc::clone(&eng));
    // A timeout requests cancellation. Only the worker releases the queue slot.

    let finished = Arc::new(AtomicBool::new(false));
    {
        let app_w = app.clone();
        let eng_w = Arc::clone(&eng);
        let fin = Arc::clone(&finished);
        thread::spawn(move || {
            let mut last = eng_w.stats().done;
            let mut checked = eng_w.checked_bytes();
            let mut last_change = std::time::Instant::now();
            loop {
                thread::sleep(std::time::Duration::from_secs(1));
                if fin.load(Ordering::SeqCst) {
                    return;
                }
                let st = eng_w.stats();
                // 引擎正在冷静期（等封禁过期）时不算"没进展"，否则这里会抢先杀任务
                let current = eng_w.checked_bytes();
                if st.cooling || current != checked {
                    checked = current;
                    last = st.done;
                    last_change = std::time::Instant::now();
                    continue;
                }
                if st.done > last {
                    last = st.done;
                    last_change = std::time::Instant::now();
                    continue;
                }
                // 尾段（只剩几 MB）要宽容：服务器拒连一会儿是常态，
                // 这时候中止再让用户手动点「继续下载」体验很差。
                let tail = st.total > 0 && st.total.saturating_sub(st.done) <= 8 * 1024 * 1024;
                let limit = if tail { 300 } else { 75 };
                if last_change.elapsed() >= std::time::Duration::from_secs(limit) {
                    if !fin.swap(true, Ordering::SeqCst) {
                        eng_w.cancel();
                        let msg = format!(
                            "连续 {limit} 秒没有任何进展（连接卡住了），任务已中止；\
                             正在等待工作线程停止"
                        );
                        let _ = app_w.emit("dl-log", msg.to_string());
                    }
                    return;
                }
            }
        });
    }

    // 线程要活得比这个函数长，所以克隆一份句柄进去（`AppHandle` 是引用计数的）
    let app_thread = app.clone();
    let fin_thread = Arc::clone(&finished);
    thread::spawn(move || {
        let app = &app_thread;
        let mut done = download_one(app, &eng, &dir);
        // "取消并删除"：等下载线程停下来（run() 已返回，句柄都关了）之后才动手，
        // 否则 Windows 上删不掉正在写的文件。
        let timed_out = fin_thread.swap(true, Ordering::SeqCst);
        if timed_out && !done.ok {
            done.cancelled = false;
            done.message = Some("长时间无进度，工作线程已停止，已保留临时文件".to_string());
        }
        let wanted = app
            .try_state::<Tasks>()
            .is_some_and(|t| t.delete_on_cancel.load(Ordering::SeqCst));
        if wanted && done.cancelled && eng.owns_partial() {
            let (bytes, clean) = remove_partial_files(&eng.dest(), &eng.state_path());
            let _ = app.emit(
                "dl-log",
                if !clean {
                    "已下载的部分没能删掉（文件可能还被占用），你可以手动删".to_string()
                } else if bytes > 0 {
                    format!("已删除已下载的 {}（{} 字节）", human(bytes), bytes)
                } else {
                    "没有已下载的部分可删".to_string()
                },
            );
            done.deleted = clean;
            done.resumable = eng.can_resume();
        }

        if let Some(queue) = app.try_state::<Queue>() {
            let id = *queue.current.lock().unwrap();
            {
                let mut jobs = queue.jobs.lock().unwrap();
                if let Some(job) = jobs.iter_mut().find(|job| Some(job.id) == id) {
                    finish_job(job, &done);
                }
            }
            emit_queue(app, &queue);
        }
        if let Some(t) = app.try_state::<Tasks>() {
            *t.last_done.lock().unwrap() = Some(done.clone());
        }
        let _ = app.emit("dl-done", done);
        if let Some(t) = app.try_state::<Tasks>() {
            *t.current.lock().unwrap() = None;
            t.running.store(false, Ordering::SeqCst);
            t.delete_on_cancel.store(false, Ordering::SeqCst);
        }
    });
    Ok(())
}

/// 取消下载。`delete = true` 表示"连已经下好的部分一起删掉"（当作没下过）。
///
/// 只是一个旗子：真正的删除在下载线程收尾时做，因为 Windows 上文件被占用时删不掉。
#[tauri::command]
fn cancel_download(tasks: State<'_, Tasks>, delete: Option<bool>) {
    tasks
        .delete_on_cancel
        .store(delete.unwrap_or(false), Ordering::SeqCst);
    if let Some(e) = tasks.current.lock().unwrap().as_ref() {
        e.cancel();
    }
}

/// GitHub 通道检测：把候选地址挨个探一遍，把过程打进日志，返回一句结论。
///
/// 做成命令而不是后台默默干，是因为"现在 GitHub 到底通不通"这事用户需要能主动问一次。
#[tauri::command]
async fn check_github_route(app: AppHandle) -> Result<String, String> {
    let log_app = app.clone();
    let log = move |s: String| {
        let _ = log_app.emit("dl-log", s);
    };
    let _ = app.emit(
        "dl-log",
        "开始检测 GitHub 通道（只探 GitHub 的官方地址）...",
    );
    // 探活是阻塞的（最多几秒），扔到线程里做，别卡住界面。
    // 串行探测（并行会被网络当成扫描、反而把路弄断）；每试一个都报给界面，让用户看见过程。
    let report = tauri::async_runtime::spawn_blocking(move || {
        let host = "github.com";
        let total = tunnel::candidate_count(host);
        log(format!("  {host} 共 {total} 个候选地址，逐个串行试"));
        let done = std::cell::Cell::new(0usize);
        let hit = tunnel::probe_sequential_pub(host, &|ip, ok, ms| {
            done.set(done.get() + 1);
            log(format!(
                "  第 {} 个 {ip:<16} {}（{ms}ms）",
                if ok { "通" } else { "不通" },
                done.get()
            ));
        });
        match hit {
            Some((ip, ms)) => format!(
                "GitHub 通道可用：用 {ip}（{ms}ms，第 {} 个候选试出来的）",
                done.get()
            ),
            None => format!("GitHub 通道不可用：{total} 个候选全试了，没有一个能完成 TLS 握手"),
        }
    })
    .await
    .map_err(|e| format!("检测线程挂了：{e}"))?;
    Ok(report)
}
/// 弹原生"选择文件夹"对话框，返回选中的目录；用户取消则返回 null。
///
/// 声明成 `async` 是刻意的：Tauri 里同步命令跑在主线程上，而对话框会阻塞到用户选完，
/// 那样会把整个界面冻住（甚至在主线程上等自己 → 死锁）。async 命令跑在线程池上，
/// 插件的 blocking API 会内部把对话框派发回主线程。
#[tauri::command]
async fn pick_folder(app: AppHandle, current: Option<String>) -> Option<String> {
    use tauri_plugin_dialog::DialogExt;
    let mut dlg = app.dialog().file().set_title("选择保存目录");
    if let Some(p) = current.as_ref().filter(|s| !s.trim().is_empty()) {
        dlg = dlg.set_directory(p.trim());
    }
    dlg.blocking_pick_folder().map(|p| p.to_string())
}

/// 测宽带上限。**会真的下载几十 MB 流量**，所以做成按钮、不偷偷跑。
///
/// 不另写测速逻辑：把已有的引擎指向三个不限速的镜像跑 8 秒，取最高窗口速率
/// （见 `dlengine::measure_line`）。
#[tauri::command]
async fn test_line(app: AppHandle, proxy: Option<String>) -> Result<(), String> {
    let proxy = resolve_proxy(proxy.as_deref().unwrap_or(""), "")?;
    {
        let tasks = app.state::<Tasks>();
        if tasks.running.load(Ordering::SeqCst) {
            return Err("有任务正在下载，等它下完再测速（不然两边抢带宽）".into());
        }
        if tasks.line_testing.swap(true, Ordering::SeqCst) {
            return Err("正在测速中，等一下".into());
        }
    }
    let _ = app.emit("dl-log", "开始测速：3 个镜像同时跑约 8 秒（会消耗流量）");

    let log_app = app.clone();
    let log = move |s: String| {
        let _ = log_app.emit("dl-log", s);
    };
    let tick_app = app.clone();
    let prog = move |done: u64, cur: f64| {
        let _ = tick_app.emit(
            "dl-linetick",
            LineTickDto {
                downloaded_text: human(done),
                current_text: format!("{}/s", human_f(cur)),
            },
        );
    };

    std::thread::spawn(move || {
        let r = dlengine::measure_line(&[], 8.0, 8, 3.0, proxy, &log, &prog);
        let dto = match r {
            Ok(bps) => {
                // 存下来给之后的下载定阈值（换网后重测一次即可）
                if let Some(t) = app.try_state::<Tasks>() {
                    *t.line_bps.lock().unwrap() = Some(bps);
                }
                LineDoneDto {
                    bps: Some(bps),
                    bps_text: format!("{}/s", human_f(bps)),
                    mbps: bps * 8.0 / 1e6,
                    message: None,
                }
            }
            Err(e) => LineDoneDto {
                bps: None,
                bps_text: "—".to_string(),
                mbps: 0.0,
                message: Some(e),
            },
        };
        let _ = app.emit("dl-line", dto);
        if let Some(t) = app.try_state::<Tasks>() {
            t.line_testing.store(false, Ordering::SeqCst);
        }
    });
    Ok(())
}

/// 在资源管理器里选中这个文件。
///
/// 用 `explorer /select,` 而不是 Tauri 的 opener 插件：少一个依赖，行为也完全可预期。
/// explorer 成功时也可能返回非 0，所以只 spawn 不等待。
#[tauri::command]
fn reveal_in_folder(path: String) -> Result<(), String> {
    let p = PathBuf::from(&path);
    if !p.exists() {
        return Err("文件还不存在（可能还没下完）".into());
    }
    std::process::Command::new("explorer")
        .arg(format!("/select,{}", p.display()))
        .spawn()
        .map_err(|e| format!("打不开资源管理器：{e}"))?;
    Ok(())
}

fn history_file(queue: &Queue, id: u64) -> Result<PathBuf, String> {
    let jobs = queue.jobs.lock().unwrap();
    let job = jobs.iter().find(|job| job.id == id).ok_or("记录不存在")?;
    let path = job
        .history
        .output_path
        .as_ref()
        .ok_or("这条旧记录没有实际文件路径")?;
    let path = PathBuf::from(path);
    if !path.is_file() {
        return Err("文件已不在原位置，下载记录仍保留".into());
    }
    Ok(path)
}

#[tauri::command]
fn open_history_file(queue: State<'_, Queue>, id: u64, folder: bool) -> Result<(), String> {
    let path = history_file(&queue, id)?;
    if folder {
        return reveal_in_folder(path.to_string_lossy().into_owned());
    }
    use std::os::windows::ffi::OsStrExt;
    #[link(name = "shell32")]
    extern "system" {
        fn ShellExecuteW(
            window: isize,
            operation: *const u16,
            file: *const u16,
            parameters: *const u16,
            directory: *const u16,
            show: i32,
        ) -> isize;
    }
    let file: Vec<u16> = path.as_os_str().encode_wide().chain(Some(0)).collect();
    let operation: Vec<u16> = "open".encode_utf16().chain(Some(0)).collect();
    // 两个字符串缓冲以 NUL 结尾，并存活到系统调用返回。
    let result = unsafe {
        ShellExecuteW(
            0,
            operation.as_ptr(),
            file.as_ptr(),
            std::ptr::null(),
            std::ptr::null(),
            1,
        )
    };
    if result <= 32 {
        return Err(format!("无法打开文件，系统错误 {result}"));
    }
    Ok(())
}

fn download_one(app: &AppHandle, eng: &Engine, dir: &Path) -> DoneDto {
    let failed = |msg: String| DoneDto {
        output_path: None,
        file_size: None,
        ok: false,
        cancelled: false,
        message: Some(msg),
        deleted: false,
        resumable: eng.can_resume(),
    };
    let info = match eng.probe() {
        Ok(i) => i,
        // 403/404 最常见的两个来源：链接过期（浏览器历史里翻出来的旧签名）、地址写错。
        // 光报 HTTP 状态码用户不知道该干嘛，这里把下一步直接说出来。
        Err(e) => {
            let hint = if e.contains("403") || e.contains("404") || e.contains("410") {
                "。如果这个任务是浏览器接管过来的，多半是那条旧记录已经过期——忽略即可，重新在网页上点一次下载"
            } else {
                ""
            };
            return failed(format!("连不上，或者这个地址下不了：{e}{hint}"));
        }
    };
    let dest = match eng.prepare_output(dir, &info.name) {
        Ok(d) => d,
        Err(e) => return failed(e),
    };

    let _ = app.emit("dl-resolved", dest.to_string_lossy().into_owned());
    // 目标名与大小由引擎的 run() 自己打日志，这里不再重复打印

    match eng.run_to(&dest) {
        Ok(Outcome::Completed) => DoneDto {
            output_path: Some(dest.to_string_lossy().into_owned()),
            file_size: std::fs::metadata(&dest).ok().map(|m| m.len()),
            ok: true,
            cancelled: false,
            message: None,
            deleted: false,
            // 下完了存档就删了；这里如实反映"还有没有可续的东西"
            resumable: eng.can_resume(),
        },
        // 删不删由调用方（start_download 的收尾）决定，这里只报"被取消了"
        Ok(Outcome::Cancelled) => DoneDto {
            output_path: None,
            file_size: None,
            ok: false,
            cancelled: true,
            message: None,
            deleted: false,
            resumable: eng.can_resume(),
        },
        Err(e) => failed(e),
    }
}

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    tauri::Builder::default()
        .plugin(tauri_plugin_dialog::init())
        .manage(Tasks::default())
        // 多任务队列：任务列表 + 串行执行器（见 start_runner）
        .manage(Queue::default())
        // 叉掉窗口 ≠ 退出程序：**收进托盘继续待命**。
        //
        // 为什么不能真的退出：浏览器接管靠本进程里的本地桥（`bridge.rs`，127.0.0.1:41817）。
        // 程序一退，扩展递过来的任务就没人接 —— 而且这是**静默降级**：浏览器照常自己下，
        // 用户看不到任何报错，只觉得"怎么又变慢了"。真正退出放在托盘的右键菜单里，
        // 与 IDM / 迅雷 的手感一致。
        .on_window_event(|window, event| {
            if let tauri::WindowEvent::CloseRequested { api, .. } = event {
                // 设置里可选：进托盘继续待命，还是直接退出进程
                let to_tray = window
                    .app_handle()
                    .try_state::<AppSettings>()
                    .map(|s| s.close_to_tray.load(Ordering::SeqCst))
                    .unwrap_or(true);
                if to_tray {
                    api.prevent_close();
                    let _ = window.hide();
                }
            }
        })
        .invoke_handler(tauri::generate_handler![
            default_dir,
            read_clipboard,
            app_version,
            enqueue,
            list_jobs,
            set_queue_paused,
            remove_job,
            promote_job,
            clear_finished,
            cancel_job,
            retry_job,
            get_settings,
            set_close_to_tray,
            save_directory_rules,
            resolve_directory,
            cancel_download,
            test_line,
            pick_folder,
            reveal_in_folder,
            open_history_file,
            check_github_route
        ])
        .setup(|app| {
            // 持久化设置（关窗行为）。必须在窗口事件真正触发前就位。
            app.manage(load_settings(app.handle()));
            // 浏览器接管：起本地桥，等着扩展把"用户点了下载"这件事交过来。
            // 端口被占只记一行日志，不影响应用正常使用。
            let handle = app.handle().clone();
            // 两处都要往界面日志里写，所以做两个句柄（闭包只能被 move 一次）
            let log_handle = handle.clone();
            let log: Arc<dyn Fn(String) + Send + Sync + 'static> = Arc::new(move |s: String| {
                let _ = log_handle.emit("dl-log", s);
            });
            let log_handle2 = handle.clone();
            let log_tunnel: Arc<dyn Fn(String) + Send + Sync + 'static> =
                Arc::new(move |s: String| {
                    let _ = log_handle2.emit("dl-log", s);
                });
            // 浏览器交来的任务要先过"该不该下"这一关（见 take.rs 的文件头：2026-10-26
            // 浏览器恢复旧下载那起事故）。规则是纯函数，日志按"轮"节流，不刷屏也不是哑巴。
            let take_gate = Arc::new(Mutex::new(TakeGate::default()));
            let on_take: bridge::TakeHandler = Arc::new(move |t: bridge::TakeRequest| {
                // 有了队列，"正在下载"不再拒绝 —— 浏览器交来的任务直接排队
                let decision = take::decide(false, now_millis(), t.started_at);
                if decision != take::Decision::Start {
                    let (n, should_log) = {
                        let mut g = take_gate.lock().unwrap();
                        let th = match decision {
                            take::Decision::Busy => &mut g.busy,
                            _ => &mut g.history,
                        };
                        th.note(std::time::Instant::now())
                    };
                    if should_log {
                        let _ = handle.emit(
                            "dl-log",
                            match decision {
                                take::Decision::Busy => format!(
                                    "浏览器接管：正在下载中，已忽略第 {n} 个交来的任务（当前任务不受影响）"
                                ),
                                _ => format!(
                                    "浏览器接管：已忽略第 {n} 条浏览器历史下载记录\
                                     （浏览器恢复的旧任务，链接多半已过期，不用管它）"
                                ),
                            },
                        );
                    }
                    return Err(match decision {
                        take::Decision::Busy => "有任务正在下载，这个先不下".to_string(),
                        _ => "这是浏览器的历史下载记录".to_string(),
                    });
                }
                let _ = handle.emit(
                    "dl-log",
                    format!(
                        "浏览器接管：收到任务 {}{}",
                        t.url,
                        t.filename
                            .as_deref()
                            .map(|f| format!("（浏览器认定的文件名：{f}）"))
                            .unwrap_or_default()
                    ),
                );
                let dir = resolve_directory(handle.state::<AppSettings>(), t.url.clone(), None)?;
                // 浏览器接管这条路上：代理走自动探测、不带 Cookie、UA 自动、带上来源页
                let queue = handle.state::<Queue>();
                enqueue_inner(&handle, &queue, t.url, dir, None, None, None, t.referrer)?;
                Ok(())
            });
            // GitHub 直通通道：只服务 GitHub 域名，替浏览器挑一个能通的官方地址
            // 恢复上次的队列（含上次中断时还在跑的任务 —— 重新排队、按存档续传）
            {
                let q = app.handle().state::<Queue>();
                let n = load_queue_from(&queue_state_path(app.handle()), &q);
                if n > 0 {
                    let paused = q.paused.load(Ordering::SeqCst);
                    let _ = app.handle().emit(
                        "dl-log",
                        format!(
                            "已恢复上次的队列：{n} 条任务{}",
                            if paused {
                                "（队列仍处于暂停状态）"
                            } else {
                                ""
                            }
                        ),
                    );
                    let _ = app.handle().emit("dl-queue", queue_payload(&q));
                }
            }
            // 多任务队列执行器：从这一刻起，入队的任务会被依次执行
            start_runner(app.handle().clone());
            tunnel::start(log_tunnel);
            bridge::start(on_take, log);
            // 托盘常驻：叉掉窗口只是收起来，引擎继续在后台待命（否则浏览器接管接不住）
            if let Err(e) = setup_tray(app.handle()) {
                // 托盘起不来不许拖垮整个程序：接管靠的是本地桥，托盘只负责"别让它被误关"
                let _ = app
                    .handle()
                    .emit("dl-log", format!("托盘图标没起来（{e}）；这时叉掉窗口会直接退出程序"));
            }
            Ok(())
        })
        .run(tauri::generate_context!())
        .expect("error while running tauri application");
}

/// 把主窗口叫回来（可能正缩在托盘里，也可能只是最小化了）。
fn show_main(app: &AppHandle) {
    if let Some(w) = app.get_webview_window("main") {
        let _ = w.show();
        let _ = w.unminimize();
        let _ = w.set_focus();
    }
}

/// 系统托盘：常驻 + 左键叫回窗口 + 右键菜单里才是"真退出"。
///
/// 这里**必须由我们建**（而不是"窗口关不掉"那种取巧做法）：用户需要一个看得见的地方
/// 确认程序还活着、以及一个明确的退出入口，不然程序会变成"关不掉的后台幽灵"。
/// 图标直接用应用自己的图标（编译时嵌进 exe 的那份），不额外维护一张图。
///
/// 注：`build()` 返回的 `TrayIcon` 是引用计数的，图标本体已登记进应用的资源表并由它持有，
/// 所以这里不需要把返回值存起来（存起来反而是多此一举）。
fn setup_tray(app: &AppHandle) -> tauri::Result<()> {
    let show = MenuItem::with_id(app, "show", "显示主窗口", true, None::<&str>)?;
    let quit = MenuItem::with_id(
        app,
        "quit",
        "退出下载器（退出后浏览器下载不再接管）",
        true,
        None::<&str>,
    )?;
    let sep = PredefinedMenuItem::separator(app)?;
    let menu = Menu::with_items(app, &[&show, &sep, &quit])?;

    let mut tray = TrayIconBuilder::with_id("dloader-tray")
        .tooltip("下载器 · 正在后台待命，浏览器下载会自动接管")
        .menu(&menu)
        // 左键留给"打开窗口"，菜单放右键 —— 与大多数托盘程序的手感一致
        .show_menu_on_left_click(false)
        .on_menu_event(|app, event| match event.id.as_ref() {
            "show" => show_main(app),
            "quit" => app.exit(0),
            _ => {}
        })
        .on_tray_icon_event(|tray, event| {
            if let TrayIconEvent::Click {
                button: MouseButton::Left,
                button_state: MouseButtonState::Up,
                ..
            } = event
            {
                show_main(tray.app_handle());
            }
        });
    // 拿不到内嵌图标也要把托盘建出来（有菜单才有退出入口）；只是图标会是空白
    if let Some(icon) = app.default_window_icon() {
        tray = tray.icon(icon.clone());
    }
    tray.build(app)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 插队：只有排队中的能被挪到队首；正在跑/已完成的不能。
    #[test]
    fn promote_only_moves_pending_jobs() {
        let mk = |id: u64, state: JobState| Job {
            history: JobHistory::default(),
            id,
            url: String::new(),
            dir: String::new(),
            proxy: String::new(),
            cookie: String::new(),
            ua: String::new(),
            referrer: None,
            name: format!("j{id}"),
            state,
            message: None,
            resumable: false,
        };
        let mut jobs = vec![
            mk(1, JobState::Running),
            mk(2, JobState::Pending),
            mk(3, JobState::Pending),
            mk(4, JobState::Done),
        ];
        assert!(promote_in(&mut jobs, 3));
        assert_eq!(jobs[0].id, 3, "被插队的任务应该到队首");
        assert_eq!(jobs[1].id, 1, "其余顺序不变");
        assert!(!promote_in(&mut jobs, 1), "正在跑的不许插队");
        assert!(!promote_in(&mut jobs, 4), "已完成的不许插队");
        assert!(!promote_in(&mut jobs, 99), "不存在的任务返回 false");
        jobs.push(mk(5, JobState::Failed));
        jobs.push(mk(6, JobState::Cancelled));
        retain_unfinished(&mut jobs);
        assert_eq!(
            jobs.iter().map(|j| j.id).collect::<Vec<_>>(),
            [3, 1, 2, 5, 6]
        );
    }

    /// 队列落盘再读回：顺序、参数、状态都在；上次在跑的改回"排队中"（靠存档续传）。
    #[test]
    fn queue_roundtrip_survives_restart() {
        let dir = std::env::temp_dir().join(format!("dloader_queue_test_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("queue.json");

        let q = Queue::default();
        {
            let mut jobs = q.jobs.lock().unwrap();
            let mk = |id: u64, state: JobState| Job {
                history: JobHistory::default(),
                id,
                url: format!("https://example.com/{id}.zip"),
                dir: r"D:\downloads".into(),
                proxy: String::new(),
                cookie: "c=1".into(),
                ua: "auto".into(),
                referrer: Some("https://example.com".into()),
                name: format!("{id}.zip"),
                state,
                message: None,
                resumable: false,
            };
            jobs.push(mk(1, JobState::Done));
            jobs.push(mk(2, JobState::Running));
            jobs.push(mk(3, JobState::Pending));
            jobs.push(mk(4, JobState::Failed));
            jobs[0].history = JobHistory {
                output_path: Some(dir.join("renamed(1).zip").to_string_lossy().into_owned()),
                file_size: Some(123),
                created_at: Some(10),
                started_at: Some(20),
                finished_at: Some(30),
            };
        }
        q.next_id.store(5, Ordering::SeqCst);
        q.paused.store(true, Ordering::SeqCst);
        save_queue_to(&path, &q).unwrap();

        let q2 = Queue::default();
        assert_eq!(load_queue_from(&path, &q2), 4);
        assert_eq!(q2.next_id.load(Ordering::SeqCst), 5);
        assert!(q2.paused.load(Ordering::SeqCst));
        let jobs = q2.jobs.lock().unwrap();
        assert_eq!(jobs.len(), 4);
        assert_eq!(jobs[0].id, 1);
        assert_eq!(jobs[0].state, JobState::Done);
        assert_eq!(jobs[0].history.file_size, Some(123));
        assert_eq!(jobs[0].history.started_at, Some(20));
        assert_eq!(jobs[0].history.finished_at, Some(30));
        let saved_path = PathBuf::from(jobs[0].history.output_path.as_ref().unwrap());
        drop(jobs);
        assert!(history_file(&q2, 1).is_err());
        std::fs::write(&saved_path, b"test").unwrap();
        assert_eq!(history_file(&q2, 1).unwrap(), saved_path);
        assert_eq!(queue_payload(&q2)["jobs"][0]["fileAvailable"], true);
        let jobs = q2.jobs.lock().unwrap();
        assert_eq!(jobs[1].state, JobState::Pending, "上次在跑的必须改回排队");
        assert!(jobs[1].message.as_deref().unwrap_or("").contains("中断"));
        assert_eq!(jobs[1].cookie, "c=1", "每条任务的代理/Cookie/UA 都要保留");
        assert_eq!(jobs[1].dir, r"D:\downloads");
        assert_eq!(jobs[2].state, JobState::Pending);
        assert_eq!(jobs[3].state, JobState::Failed);
        drop(jobs);
        let legacy = serde_json::json!({
            "id":9,"url":"https://example.com/legacy","dir":"C:/downloads",
            "proxy":"","cookie":"","ua":"","name":"legacy","state":"done",
            "resumable":false
        });
        let legacy: Job = serde_json::from_value(legacy).unwrap();
        assert!(legacy.history.output_path.is_none());

        // 主记录有效时，即使是空队列也优先于有历史任务的副本。
        let backup = queue_backup_path(&path);
        let good = std::fs::read(&backup).unwrap();
        std::fs::write(&path, r#"{"jobs":[]}"#).unwrap();
        let empty = Queue::default();
        assert_eq!(load_queue_from(&path, &empty), 0);
        assert!(empty.recovery_notice.lock().unwrap().is_none());

        // 合法 JSON 也可能缺少任务字段。保留损坏文件，读取备份并先暂停。
        let damaged = r#"{"jobs":null}"#;
        std::fs::write(&path, damaged).unwrap();
        let recovered = Queue::default();
        assert_eq!(load_queue_from(&path, &recovered), 4);
        assert!(recovered.paused.load(Ordering::SeqCst));
        assert!(recovered.recovery_notice.lock().unwrap().is_some());
        assert_eq!(std::fs::read_to_string(&path).unwrap(), damaged);
        assert_eq!(std::fs::read(&backup).unwrap(), good);
        save_queue_to(&path, &recovered).unwrap();
        assert_eq!(read_queue_snapshot(&path).unwrap().jobs.len(), 4);
        assert!(std::fs::read_dir(&dir).unwrap().any(|entry| {
            let path = entry.unwrap().path();
            path.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("queue.json.damaged.")
                && std::fs::read_to_string(path).unwrap() == damaged
        }));

        // 只有备份时也能恢复。即使副本写入时未暂停，恢复时仍然先暂停。
        let missing = dir.join("missing.json");
        std::fs::write(
            queue_backup_path(&missing),
            br#"{"paused":false,"jobs":[]}"#,
        )
        .unwrap();
        let backup_only = Queue::default();
        assert_eq!(load_queue_from(&missing, &backup_only), 0);
        assert!(backup_only.paused.load(Ordering::SeqCst));
        assert!(backup_only.recovery_notice.lock().unwrap().is_some());

        // 两份都无效时也要在任务区说明，且保持文件原样。
        let bad = dir.join("bad.json");
        std::fs::write(&bad, "{not json").unwrap();
        let unavailable = Queue::default();
        assert_eq!(load_queue_from(&bad, &unavailable), 0);
        assert!(unavailable.recovery_notice.lock().unwrap().is_some());
        assert_eq!(std::fs::read_to_string(&bad).unwrap(), "{not json");
        assert_eq!(
            load_queue_from(&dir.join("nope.json"), &Queue::default()),
            0
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 阈值只升不降：没测速时保持 8MB/s；测出大带宽后按 25% 抬高；有上限。
    #[test]
    fn slow_bps_scales_with_measured_line() {
        const M: f64 = 1024.0 * 1024.0;
        assert_eq!(slow_bps_for(None), 8.0 * M, "没测过速保持默认");
        assert_eq!(slow_bps_for(Some(0.0)), 8.0 * M, "0 当没测");
        // 100Mbps ≈ 12.5MB/s：25% 低于下限，仍按 8MB/s
        assert!((slow_bps_for(Some(12.5 * M)) - 8.0 * M).abs() < 1.0);
        // 500Mbps ≈ 62.5MB/s → 15.6MB/s
        assert!((slow_bps_for(Some(62.5 * M)) - 15.625 * M).abs() < 1024.0);
        // 4Gbps → 封顶 64MB/s
        assert_eq!(slow_bps_for(Some(500.0 * M)), 64.0 * M);
    }

    #[test]
    fn failed_enqueue_does_not_publish() {
        let q = Queue::default();
        let job = Job {
            history: JobHistory::default(),
            id: 7,
            url: "http://localhost/a".into(),
            dir: "x".into(),
            proxy: String::new(),
            cookie: String::new(),
            ua: String::new(),
            referrer: None,
            name: "a".into(),
            state: JobState::Pending,
            message: None,
            resumable: false,
        };
        let bad = std::env::current_exe().unwrap().join("queue.json");
        assert!(queue_commit(&bad, &q, job).is_err());
        assert!(q.jobs.lock().unwrap().is_empty());
    }
    #[test]
    fn existing_destination_is_protected() {
        let dir = std::env::temp_dir().join(format!("keep_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let dest = dir.join("a.bin");
        std::fs::write(&dest, b"original").unwrap();
        std::fs::write(dlengine::state_path_for(&dest), b"{}").unwrap();
        let eng = Engine::new(
            Config::new("http://localhost", dest.clone()),
            dlengine::no_events(),
        )
        .unwrap();
        assert_eq!(
            eng.prepare_output(&dir, "a.bin").unwrap(),
            dir.join("a(1).bin")
        );
        assert_eq!(std::fs::read(dest).unwrap(), b"original");
    }

    /// 联网实测：把 github.com 的候选地址逐个探一遍，看看谁真的能 TLS 握手、各要多久。
    ///
    /// 用 `cargo test --lib -- --ignored --nocapture` 跑。**这条测试就是排查通道问题的工具**：
    /// 通道选错地址时，这里能直接看出"哪些地址是好的、探测要多久"，不用靠猜。
    #[test]
    #[ignore = "需要联网"]
    fn live_github_route_probe() {
        let host = "github.com";
        println!("候选地址（{} 个）：", tunnel::candidate_count(host));
        println!("结论：{}", tunnel::check(host));
    }
    /// 界面只传选项名，具体的 UA 串只由引擎定义 —— 锁住这个约定（否则同一串 UA 会在两处漂移）
    #[test]
    fn ua_presets_map_to_engine_constants() {
        assert_eq!(resolve_ua(None), None);
        assert_eq!(resolve_ua(Some("")), None);
        assert_eq!(resolve_ua(Some("  auto ")), None, "带空格/空串都算自动");
        assert_eq!(resolve_ua(Some("chrome")).as_deref(), Some(UA_CHROME));
        assert_eq!(resolve_ua(Some("firefox")).as_deref(), Some(UA_FIREFOX));
        assert_eq!(resolve_ua(Some("dloader")).as_deref(), Some(UA_HONEST));
        // 认不出来的值 = 用户自定义的整串，原样透传（头注入校验在引擎那一层做）
        assert_eq!(
            resolve_ua(Some("Mozilla/5.0 (X11; Linux x86_64)")).as_deref(),
            Some("Mozilla/5.0 (X11; Linux x86_64)")
        );
    }

    /// "取消并删除"要删得干净：已下载的部分 + 续传存档都清掉，并且如实报告删掉多少字节。
    /// 删错东西是不可接受的，所以这条必须有。
    #[test]
    fn cancel_and_delete_removes_partial_and_state() {
        let dir = std::env::temp_dir();
        let dest = dir.join(format!("dl_cancel_del_{}.bin", std::process::id()));
        let state = dir.join(format!(
            "dl_cancel_del_{}.bin.dshresume",
            std::process::id()
        ));
        std::fs::write(&dest, vec![7u8; 4096]).unwrap();
        std::fs::write(&state, b"{}").unwrap();

        let (bytes, clean) = remove_partial_files(&dest, &state);
        assert_eq!(bytes, 4096, "要如实报告删掉了多少");
        assert!(clean, "应该报告删干净了");
        assert!(!dest.exists(), "已下载的部分还在");
        assert!(!state.exists(), "续传存档还在（留着会让下次以为能接着下）");

        // 本来就没有文件时也不能报错、不能谎报字节数
        let (bytes2, clean2) = remove_partial_files(&dest, &state);
        assert_eq!((bytes2, clean2), (0, true));
    }
}
