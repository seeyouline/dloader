//! 浏览器接管：决定一个"交过来的任务"该不该真去下。
//!
//! 规则放这里（纯函数 + 纯计数器），是因为这次事故的根子是**判断**，不是下载：
//!
//! 2026-10-26 用户实测：Chrome 恢复上次没下完的下载时，会把那批**历史记录**重新走一遍
//! `downloads.onCreated`。扩展没有时间闸门 → 十几条历史条目倒进应用；应用是单任务制，
//! 于是全被拒；**但日志先打「收到任务」再拒绝**，看起来像真建了一堆任务。用户的原话是
//! "吓了我一跳，我还不知道怎么办"。
//!
//! 所以这里做两件事：
//!   1. `decide`：老记录 → 不下（`History`）；正在下载/测速 → 不下（`Busy`）；其余才下。
//!   2. `Throttle`：被忽略的任务**最多打 20 条日志**，每条都明说"已忽略"，不刷屏也不是哑巴。

use std::time::{Duration, Instant};

/// 比这么久之前更早的下载记录，判定为"浏览器恢复的旧任务"。
///
/// 10 分钟是刻意的宽松值：真人在浏览器里点下载然后立刻接管，`started_at` 只差几秒；
/// 而浏览器恢复的旧记录通常差几小时到几天。宁可漏判一条真任务，也不要把历史记录塞进下载队列。
pub const HISTORY_WINDOW: Duration = Duration::from_secs(10 * 60);

/// 一轮忽略里，最多往日志里写几条（再多就只计数，不刷屏）
pub const MAX_LOG_PER_BURST: usize = 20;

/// 两次"忽略"间隔超过这么久，就算新的一轮（日志额度重置）
pub const BURST_GAP: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decision {
    /// 现在就下
    Start,
    /// 已有任务在跑（下载或测速）：不下，别打断它
    Busy,
    /// 浏览器恢复出来的旧记录：不下，链接多半已过期
    History,
}

/// 这个任务该怎么处理。
///
/// `started_at` 来自扩展（毫秒时间戳）。**老版本扩展不传**，那就只剩"忙不忙"这一道判断
/// —— 所以扩展侧的过滤是第一道防线，这里是纵深，不是替代。
pub fn decide(busy: bool, now_ms: u64, started_at: Option<u64>) -> Decision {
    if let Some(t0) = started_at {
        // started_at 在未来（时钟漂移/时区问题）不算旧记录：宁可试一下，也别把真任务扔掉
        let age = now_ms.saturating_sub(t0);
        if age > HISTORY_WINDOW.as_millis() as u64 {
            return Decision::History;
        }
    }
    if busy {
        Decision::Busy
    } else {
        Decision::Start
    }
}

/// 按"轮"计数的日志节流：返回（本轮第几个, 这次要不要写日志）。
#[derive(Debug)]
pub struct Throttle {
    last: Option<Instant>,
    count: usize,
    logged: usize,
}

impl Throttle {
    pub fn new() -> Throttle {
        Throttle {
            last: None,
            count: 0,
            logged: 0,
        }
    }

    /// 记一次；`should_log` 为 false 表示本轮额度用完了。
    pub fn note(&mut self, now: Instant) -> (usize, bool) {
        let new_burst = match self.last {
            None => true,
            Some(t) => now.duration_since(t) > BURST_GAP,
        };
        if new_burst {
            self.count = 0;
            self.logged = 0;
        }
        self.last = Some(now);
        self.count += 1;
        let should = self.logged < MAX_LOG_PER_BURST;
        if should {
            self.logged += 1;
        }
        (self.count, should)
    }


}

impl Default for Throttle {
    fn default() -> Self {
        Throttle::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIN: u64 = 60_000;
    const NOW: u64 = 1_760_000_000_000;

    /// 核心规则：新任务下、"忙"和"历史"都不下 —— 这次事故就是这两种被当成新任务了
    #[test]
    fn fresh_task_starts_but_busy_and_history_do_not() {
        // 刚点的下载（相差 2 秒）
        assert_eq!(decide(false, NOW, Some(NOW - 2_000)), Decision::Start);
        // 没带时间戳的老扩展：只能靠忙不忙判断
        assert_eq!(decide(false, NOW, None), Decision::Start);
        assert_eq!(decide(true, NOW, None), Decision::Busy);
        // 正在下载时来的新任务：也不下（单任务制，别打断）
        assert_eq!(decide(true, NOW, Some(NOW - 2_000)), Decision::Busy);
        // 浏览器恢复的旧记录：几小时前的
        assert_eq!(decide(false, NOW, Some(NOW - 3 * 60 * MIN)), Decision::History);
        // 边界：刚好 10 分钟算新任务（> 才算旧）
        assert_eq!(decide(false, NOW, Some(NOW - 10 * MIN)), Decision::Start);
        assert_eq!(decide(false, NOW, Some(NOW - 10 * MIN - 1)), Decision::History);
        // 时钟倒退（未来时间）：不判历史，宁可试一下
        assert_eq!(decide(false, NOW, Some(NOW + 5 * MIN)), Decision::Start);
    }

    /// 忽略日志要能看出"有多少个"，但不能无限刷屏
    #[test]
    fn burst_logging_is_capped_but_counts() {
        let t0 = Instant::now();
        let mut th = Throttle::new();
        let mut logged = 0usize;
        let mut last_n = 0;
        for i in 0..50usize {
            let (n, should) = th.note(t0 + Duration::from_millis(i as u64 * 10));
            assert_eq!(n, i + 1, "计数必须是累计的");
            last_n = n;
            if should {
                logged += 1;
            }
        }
        assert_eq!(logged, MAX_LOG_PER_BURST, "超过上限就该闭嘴");
        assert_eq!(last_n, 50, "但计数还在，收尾时能告诉用户到底忽略了多少");
    }

    /// 间隔久了就是新的一轮，额度重置
    #[test]
    fn new_burst_resets_the_budget() {
        let t0 = Instant::now();
        let mut th = Throttle::new();
        for i in 0..30u64 {
            th.note(t0 + Duration::from_millis(i * 10));
        }
        let (n, should) = th.note(t0 + Duration::from_secs(6));
        assert_eq!(n, 1, "新的一轮从头计数");
        assert!(should, "额度已重置，应该重新允许打日志");
    }
}
