//! 与界面无关的纯策略函数：地址规范化、目标文件名去重。
//!
//! 放在 **引擎**而不是应用层，是因为现在有两个调用方 —— 桌面界面（`src-tauri`）和命令行
//! `dl`（`engine/src/bin/dl.rs`）。这些函数不碰网络也不碰 Tauri，所以照样能单测。

use std::path::{Path, PathBuf};

use crate::util::sanitize_name;

/// 用户可能只粘了 `example.com/a.zip`。补上 https；写了别的协议则拒绝。
///
/// 关键是区分「协议名:」和「主机:端口」：`example.com:8080/x` 冒号后面是数字，那是端口。
/// 协议名按 RFC 3986 = ALPHA *( ALPHA / DIGIT / "+" / "-" / "." )。
pub fn normalize_url(raw: &str) -> Result<String, String> {
    let u = raw.trim();
    if u.is_empty() {
        return Err("先填下载地址".into());
    }
    let low = u.to_ascii_lowercase();
    if low.starts_with("http:") || low.starts_with("https:") {
        return Ok(u.to_string());
    }
    if let Some(i) = low.find(':') {
        let scheme = &low[..i];
        let after = low[i + 1..].chars().next();
        let scheme_like = scheme
            .chars()
            .next()
            .map(|c| c.is_ascii_alphabetic())
            .unwrap_or(false)
            && scheme
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'));
        let port_like = after.map(|c| c.is_ascii_digit()).unwrap_or(false);
        if scheme_like && !port_like {
            return Err("只支持 http / https 链接".into());
        }
    }
    Ok(format!("https://{u}"))
}

/// 目标文件已存在时，找一个不冲突的名字：`a.zip` -> `a(1).zip` -> `a(2).zip`。
/// 绝不覆盖用户已有的文件。
pub fn resolve_dest(dir: &Path, name: &str) -> PathBuf {
    // 只取文件名部分，避免服务器给的 Content-Disposition 里带路径
    let safe = Path::new(name)
        .file_name()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_else(|| "download.bin".to_string());
    let safe = sanitize_name(&safe);
    let first = dir.join(&safe);
    if !first.exists() {
        return first;
    }
    let p = Path::new(&safe);
    let stem = p
        .file_stem()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_else(|| safe.clone());
    let ext = p
        .extension()
        .map(|s| format!(".{}", s.to_string_lossy()))
        .unwrap_or_default();
    for i in 1..10_000u32 {
        let cand = dir.join(format!("{stem}({i}){ext}"));
        if !cand.exists() {
            return cand;
        }
    }
    dir.join(format!("{stem}(10000){ext}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmp(name: &str) -> PathBuf {
        let mut p = std::env::temp_dir();
        p.push(format!("dlengine_naming_{}_{}", std::process::id(), name));
        p
    }

    #[test]
    fn url_normalization() {
        // 正常链接
        assert_eq!(normalize_url("  https://a/b.zip ").unwrap(), "https://a/b.zip");
        assert_eq!(normalize_url("http://a/b").unwrap(), "http://a/b");
        // 只粘了域名 -> 补 https
        assert_eq!(normalize_url("a.com/b.zip").unwrap(), "https://a.com/b.zip");
        // 主机带端口不能被当成协议名
        assert_eq!(
            normalize_url("example.com:8080/a.zip").unwrap(),
            "https://example.com:8080/a.zip"
        );
        assert_eq!(
            normalize_url("localhost:9000/x").unwrap(),
            "https://localhost:9000/x"
        );
        // 其它协议必须拒掉（这里磁力链没有 "://"，早期版本会把 https:// 拼上去）
        assert!(normalize_url("").is_err());
        assert!(normalize_url("   ").is_err());
        assert!(normalize_url("ftp://a/b").is_err());
        assert!(normalize_url("magnet:?xt=urn:btih:x").is_err());
        assert!(normalize_url("ed2k://|file|x|1|h|/").is_err());
        assert!(normalize_url("file:///c:/x").is_err());
        // 误粘本地路径也要拒掉，而不是拼成 https://C:\...
        assert!(normalize_url(r"C:\Users\me\a.zip").is_err());
    }

    #[test]
    fn dest_dedup() {
        let dir = tmp("dedup");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        // 没有同名文件 -> 原样
        assert_eq!(resolve_dest(&dir, "a.zip"), dir.join("a.zip"));

        // 有一个同名 -> (1)
        std::fs::write(dir.join("a.zip"), b"x").unwrap();
        assert_eq!(resolve_dest(&dir, "a.zip"), dir.join("a(1).zip"));

        // 再来一个 -> (2)
        std::fs::write(dir.join("a(1).zip"), b"x").unwrap();
        assert_eq!(resolve_dest(&dir, "a.zip"), dir.join("a(2).zip"));

        // 没有扩展名
        std::fs::write(dir.join("noext"), b"x").unwrap();
        assert_eq!(resolve_dest(&dir, "noext"), dir.join("noext(1)"));

        // 多个点：只在最后一个点前插序号
        std::fs::write(dir.join("b.tar.gz"), b"x").unwrap();
        assert_eq!(resolve_dest(&dir, "b.tar.gz"), dir.join("b.tar(1).gz"));

        // 服务器给的带路径的名字只取文件名，防止目录穿越
        assert_eq!(resolve_dest(&dir, "../../evil.sh"), dir.join("evil.sh"));

        let _ = std::fs::remove_dir_all(&dir);
    }
}
