//! 代理策略：**用户填的 > 环境变量 > Windows「系统代理」**。
//!
//! 为什么需要这一层：Rust 的 ureq **不会**自动读系统代理（它的 `try_proxy_from_env`
//! 默认还是关的，要显式开 feature），而 Python 的 urllib 会读注册表里的系统代理。
//! 所以从原型移植过来时这里其实**退化了**：用「梯子/科学上网工具」的人，如果不开
//! 系统代理而只是留空，就会直接连不出去 —— 而浏览器却一切正常，用户会以为程序坏了。
//!
//! 顺序说明：
//!   1. 用户填的永远最高优先（他明确指定了，就别猜）
//!   2. 目标是本机/回环地址时不走代理（Windows 的 `<local>` 例外，也能避免代理把自己
//!      的回环流量绕一圈）
//!   3. 环境变量（ALL_PROXY / HTTPS_PROXY / HTTP_PROXY，大小写都认）
//!   4. Windows「Internet 选项 → 局域网设置」里的系统代理（绝大多数梯子开的就是这个）
//!
//! 读系统代理用 `reg.exe`（系统自带）+ 一个**纯函数解析器**，不引入额外依赖；
//! 解析逻辑单独可测，不需要真去读注册表。

use std::process::Command;

#[cfg(windows)]
use std::os::windows::process::CommandExt;

/// 命令行窗口标志：不加这个，GUI 程序每次调用 reg.exe 都会闪一个黑框
#[cfg(windows)]
const CREATE_NO_WINDOW: u32 = 0x0800_0000;

/// 「Internet 选项 → 局域网设置」那个键
const INTERNET_SETTINGS: &str = r"HKCU\Software\Microsoft\Windows\CurrentVersion\Internet Settings";

/// 用户填的代理：空 = 没填（返回 `None`）；只写 `主机:端口` 会自动补 `http://`。
///
/// 这里做校验是为了**在界面上给出人话错误**，而不是把 ureq 的内部报错原样甩出去。
pub fn normalize_proxy(raw: &str) -> Result<Option<String>, String> {
    let s = raw.trim();
    if s.is_empty() {
        return Ok(None);
    }
    let v = if s.contains("://") {
        s.to_string()
    } else {
        format!("http://{s}")
    };
    let after = v.split("://").nth(1).unwrap_or("");
    let hostport = after.split('/').next().unwrap_or("");
    if hostport.is_empty() || !hostport.contains(':') {
        return Err("代理缺少端口，要写成 主机:端口，例如 127.0.0.1:7890".into());
    }
    Ok(Some(v))
}

/// 解析 `ProxyServer` 的取值。Windows 允许两种写法：
///
/// 1) 单个地址：`127.0.0.1:7890`
/// 2) 按协议分开：`http=127.0.0.1:7890;https=127.0.0.1:7891;ftp=...`
///
/// 取 https 优先（我们要下的基本都是 https），其次 http，最后 socks。
pub fn parse_proxy_server(value: &str) -> Option<String> {
    let v = value.trim();
    if v.is_empty() || v == "0x0" {
        return None;
    }
    if !v.contains('=') {
        return Some(v.to_string());
    }
    let (mut https, mut http, mut socks) = (None, None, None);
    for part in v.split(';') {
        let Some((k, val)) = part.split_once('=') else {
            continue;
        };
        let val = val.trim();
        if val.is_empty() {
            continue;
        }
        match k.trim().to_ascii_lowercase().as_str() {
            "https" => https = Some(val.to_string()),
            "http" => http = Some(val.to_string()),
            "socks" | "socks5" => socks = Some(format!("socks5://{val}")),
            _ => {}
        }
    }
    https.or(http).or(socks)
}

/// 读注册表里的一个值（`reg query` 的输出里 `REG_xxx` 后面那段）。
/// 值不存在 / reg 不可用 → `None`。
fn reg_query_value(name: &str) -> Option<String> {
    let mut cmd = Command::new("reg");
    cmd.args(["query", INTERNET_SETTINGS, "/v", name]);
    #[cfg(windows)]
    cmd.creation_flags(CREATE_NO_WINDOW);
    let out = cmd.output().ok()?;
    if !out.status.success() {
        return None; // 值不存在时 reg 返回 1，属于正常情况
    }
    let text = String::from_utf8_lossy(&out.stdout);
    for line in text.lines() {
        if let Some(i) = line.find("REG_") {
            let rest = &line[i..];
            let after = rest.split_whitespace().nth(1)?;
            if !after.is_empty() {
                return Some(after.to_string());
            }
        }
    }
    None
}

/// Windows「系统代理」是否打开
pub fn windows_system_proxy_enabled() -> bool {
    match reg_query_value("ProxyEnable") {
        Some(v) => {
            let v = v.trim().to_ascii_lowercase();
            v == "0x1" || v == "1"
        }
        None => false,
    }
}

/// Windows「系统代理」的地址（已按 [`parse_proxy_server`] 归一）
pub fn windows_system_proxy() -> Option<String> {
    reg_query_value("ProxyServer").and_then(|v| parse_proxy_server(&v))
}

/// 环境变量里的代理（大小写都认，和 ureq 认的那几个一致）
pub fn proxy_from_env() -> Option<String> {
    for k in [
        "ALL_PROXY",
        "all_proxy",
        "HTTPS_PROXY",
        "https_proxy",
        "HTTP_PROXY",
        "http_proxy",
    ] {
        if let Ok(v) = std::env::var(k) {
            if let Ok(Some(p)) = normalize_proxy(&v) {
                return Some(p);
            }
        }
    }
    None
}

/// 目标地址是不是本机/回环（这类地址不该绕代理）
pub fn is_loopback_host(url: &str) -> bool {
    let after = url.split("://").nth(1).unwrap_or(url);
    let authority = after.split(['/', '?', '#']).next().unwrap_or("");
    let hostport = authority.rsplit('@').next().unwrap_or(authority); // 去掉 user@
    let hp = hostport.to_ascii_lowercase();
    // IPv6 字面量要单独处理：`[::1]:8000` —— 不能先按冒号切，否则切出来是空串
    let host = match hp.strip_prefix('[') {
        Some(rest) => rest.split(']').next().unwrap_or(rest),
        None => hp.split(':').next().unwrap_or(&hp),
    };
    if host == "localhost" {
        return true;
    }
    // 必须按 IP 解析，不能用 starts_with("127.")：`127.0.0.1.evil.com` 是域名，会走 DNS
    host.parse::<std::net::IpAddr>()
        .is_ok_and(|ip| ip.is_loopback())
}

/// 日志里显示代理时去掉 `user:password@`。
///
/// 之所以在意：这个日志框用户会截图发出来，凭证不能跟着漏出去。
pub fn redact_credentials(p: &str) -> String {
    match (p.split("://").next(), p.split("://").nth(1)) {
        (Some(scheme), Some(rest)) => {
            let after = rest.rsplit('@').next().unwrap_or(rest);
            format!("{scheme}://{after}")
        }
        _ => p.to_string(),
    }
}

/// 最终生效的代理。纯函数，便于单测。
pub fn pick(
    explicit: Option<String>,
    loopback: bool,
    env: Option<String>,
    system: Option<String>,
) -> Option<String> {
    if explicit.is_some() {
        return explicit;
    }
    if loopback {
        return None;
    }
    env.or(system)
}

/// 给一个下载地址，算出该用哪个代理（`None` = 直连）。
pub fn resolve_proxy(explicit: &str, url: &str) -> Result<Option<String>, String> {
    let e = normalize_proxy(explicit)?;
    let env = if e.is_none() { proxy_from_env() } else { None };
    let system = if e.is_none() && env.is_none() && windows_system_proxy_enabled() {
        windows_system_proxy()
    } else {
        None
    };
    Ok(pick(e, is_loopback_host(url), env, system))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn proxy_normalization() {
        assert_eq!(normalize_proxy("").unwrap(), None);
        assert_eq!(normalize_proxy("   ").unwrap(), None);
        assert_eq!(
            normalize_proxy(" 127.0.0.1:7890 ").unwrap().as_deref(),
            Some("http://127.0.0.1:7890")
        );
        assert_eq!(
            normalize_proxy("http://127.0.0.1:7890").unwrap().as_deref(),
            Some("http://127.0.0.1:7890")
        );
        assert_eq!(
            normalize_proxy("socks5://127.0.0.1:1080").unwrap().as_deref(),
            Some("socks5://127.0.0.1:1080")
        );
        assert_eq!(
            normalize_proxy("http://u:p@127.0.0.1:7890").unwrap().as_deref(),
            Some("http://u:p@127.0.0.1:7890")
        );
        assert!(normalize_proxy("127.0.0.1").is_err());
        assert!(normalize_proxy("http://127.0.0.1").is_err());
        assert!(normalize_proxy("随便写的").is_err());
    }

    /// Windows 的 ProxyServer 有两种写法，都要能认出来（这是"梯子能不能自动生效"的关键）
    #[test]
    fn proxy_server_parsing() {
        assert_eq!(
            parse_proxy_server("127.0.0.1:7890").as_deref(),
            Some("127.0.0.1:7890")
        );
        // 分协议写法：优先 https
        assert_eq!(
            parse_proxy_server("http=127.0.0.1:7890;https=127.0.0.1:7891").as_deref(),
            Some("127.0.0.1:7891")
        );
        // 只有 http
        assert_eq!(
            parse_proxy_server("http=127.0.0.1:7890").as_deref(),
            Some("127.0.0.1:7890")
        );
        // socks 要补上协议头，否则 ureq 会当成 http 代理
        assert_eq!(
            parse_proxy_server("socks=127.0.0.1:1080").as_deref(),
            Some("socks5://127.0.0.1:1080")
        );
        // 乱七八糟的东西一律当没有
        assert_eq!(parse_proxy_server(""), None);
        assert_eq!(parse_proxy_server("   "), None);
        assert_eq!(parse_proxy_server("0x0"), None);
        assert_eq!(parse_proxy_server("=;;="), None);
    }

    #[test]
    fn loopback_detection() {
        assert!(is_loopback_host("http://127.0.0.1:8756/x"));
        assert!(is_loopback_host("http://127.0.0.1/big.bin"));
        assert!(is_loopback_host("http://localhost:8000/x"));
        assert!(is_loopback_host("http://[::1]:8000/x"));
        assert!(is_loopback_host("http://user@127.0.0.1:1/x"));
        assert!(!is_loopback_host("https://mirrors.aliyun.com/ubuntu/x"));
        assert!(!is_loopback_host("https://127.0.0.1.evil.com/x"));
    }

    #[test]
    fn credentials_are_redacted_for_logs() {
        assert_eq!(
            redact_credentials("http://u:p@127.0.0.1:7890"),
            "http://127.0.0.1:7890"
        );
        assert_eq!(
            redact_credentials("http://127.0.0.1:7890"),
            "http://127.0.0.1:7890"
        );
        assert_eq!(redact_credentials("socks5://a:b@h:1"), "socks5://h:1");
    }

    /// 优先级：用户填的 > 环境变量 > 系统代理；本机地址直接不走代理
    #[test]
    fn proxy_priority() {
        let e = Some("http://1.1.1.1:1".to_string());
        let env = Some("http://2.2.2.2:2".to_string());
        let sys = Some("http://3.3.3.3:3".to_string());
        assert_eq!(pick(e.clone(), false, env.clone(), sys.clone()), e);
        assert_eq!(pick(None, false, env.clone(), sys.clone()), env);
        assert_eq!(pick(None, false, None, sys.clone()), sys);
        assert_eq!(pick(None, false, None, None), None);
        // 本机地址：即使有系统代理也不走（避免把回环流量绕一圈）
        assert_eq!(pick(None, true, None, sys), None);
    }
}
