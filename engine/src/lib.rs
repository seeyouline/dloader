//! M1 下载引擎（`dlengine`）。
//!
//! 分层：`util` / `source` 是纯函数（可单测），`engine` 负责网络、线程与状态，
//! `line` 是宽带上限测速（复用引擎，不另写一套下载逻辑）。
//! 本 crate **不依赖任何 UI**，可单独 `cargo test` 验收。

pub mod engine;
pub mod hls;
pub mod line;
pub mod naming;
pub mod source;
pub mod util;

pub use engine::{
    download, no_events, state_path_for, Config, Engine, Event, EventFn, Outcome, ProbeInfo, Res,
    Stats, BUF, DEFAULT_MAX_CONN, UA_CHROME, UA_FIREFOX, UA_HONEST, UA_LADDER,
};
pub use hls::{best_variant, parse_m3u8, resolve_url, total_duration};
pub use line::{best_rate, measure_line, SPEEDTEST_URLS};
pub use naming::{normalize_url, resolve_dest};
pub use source::{candidates, Source};
pub use util::{clean_header_value, eta_text, human, human_f, ranges_cover, split_ranges};
