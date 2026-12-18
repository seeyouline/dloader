//! 发给界面的数据结构。数字与**格式化好的字符串**都带上：
//! 格式化复用引擎里已被测试覆盖的 `human` / `eta_text` / `human_f`，界面不做任何计算。

use dlengine::{eta_text, human, human_f, Stats};
use serde::Serialize;

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProgressDto {
    pub done: u64,
    pub total: u64,
    /// 0..1，给进度条用
    pub ratio: f64,
    pub speed: String,
    /// 速度的数值形式（B/s）—— 界面画曲线、算占宽带上限的百分比要用
    pub speed_bps: f64,
    pub eta: String,
    pub done_text: String,
    pub total_text: String,
    pub recovered_text: Option<String>,
    pub remaining_text: String,
    pub active: usize,
    pub max_active: usize,
    pub base_speed: String,
    /// 单连接基线的数值形式（B/s）—— 曲线图要画这条参照线
    pub base_bps: f64,
    /// 是否已经测出单连接基线（没测出来时界面不显示这一项）
    pub has_base: bool,
    /// 当前速度 / 单连接基线；基线还是 0 时为 0
    pub boost: f64,
}

impl From<Stats> for ProgressDto {
    fn from(s: Stats) -> Self {
        let ratio = if s.total > 0 {
            (s.done as f64 / s.total as f64).min(1.0)
        } else {
            0.0
        };
        let eta = if s.speed_bps > 0.0 && s.total > s.done {
            eta_text(Some((s.total - s.done) as f64 / s.speed_bps))
        } else {
            "—".to_string()
        };
        ProgressDto {
            done: s.done,
            total: s.total,
            ratio,
            speed: format!("{}/s", human_f(s.speed_bps)),
            speed_bps: s.speed_bps,
            eta,
            done_text: human(s.done),
            recovered_text: (s.recovered > 0).then(|| human(s.recovered)),
            remaining_text: human(s.total.saturating_sub(s.done)),
            total_text: if s.total > 0 {
                human(s.total)
            } else {
                "?".to_string()
            },
            active: s.active,
            max_active: s.max_active,
            base_speed: format!("{}/s", human_f(s.base_bps)),
            base_bps: s.base_bps,
            has_base: s.base_bps > 0.0,
            boost: if s.base_bps > 0.0 {
                s.speed_bps / s.base_bps
            } else {
                0.0
            },
        }
    }
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DoneDto {
    pub output_path: Option<String>,
    pub file_size: Option<u64>,
    pub ok: bool,
    pub cancelled: bool,
    pub message: Option<String>,
    /// "取消并删除"真的把已下载的部分删掉了：界面要把进度卡清空，
    /// 否则屏幕上还留着"已下载 31.6MB"，其实文件已经没了 —— 那是在骗人。
    pub deleted: bool,
    /// 失败/中止之后还留着续传存档：界面据此显示「继续下载」。
    ///
    /// 不能只凭"失败了"就显示按钮 —— 失败也可能是根本没建出文件（探测就挂了）。
    pub resumable: bool,
}

/// 测速进行中的一次进度上报
#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LineTickDto {
    /// 已拉到的字节（人类可读）
    pub downloaded_text: String,
    /// 到目前为止测到的最高窗口速率
    pub current_text: String,
}

/// 测速结束。`bps` 为 `None` 表示失败，`message` 里是人话原因。
#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LineDoneDto {
    pub bps: Option<f64>,
    pub bps_text: String,
    /// 换算成 Mbps，界面直接用
    pub mbps: f64,
    pub message: Option<String>,
}
