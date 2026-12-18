//! 纯函数：格式化、区间切分、头部解析。全部可单测。

/// 1536 -> "1.5KB"
pub fn human(n: u64) -> String {
    let mut v = n as f64;
    for u in ["B", "KB", "MB", "GB"] {
        if v < 1024.0 {
            return if u == "B" {
                format!("{:.0}{}", v, u)
            } else {
                format!("{:.1}{}", v, u)
            };
        }
        v /= 1024.0;
    }
    format!("{:.1}TB", v)
}

pub fn human_f(v: f64) -> String {
    if !v.is_finite() || v < 0.0 {
        return "?".to_string();
    }
    human(v as u64)
}

/// 78.0 -> "1分18秒"。算不出来就返回 "—"（不能显示 inf 小时或 nan秒）。
pub fn eta_text(secs: Option<f64>) -> String {
    let s = match secs {
        Some(s) if s.is_finite() && s >= 0.0 && s <= 1e9 => s as u64,
        _ => return "—".to_string(),
    };
    if s < 60 {
        format!("{}秒", s)
    } else if s < 3600 {
        format!("{}分{:02}秒", s / 60, s % 60)
    } else {
        format!("{}小时{:02}分", s / 3600, (s % 3600) / 60)
    }
}

/// 把 `[0, total)` 切成至多 n 个不重叠、无缝隙的**闭区间**。
pub fn split_ranges(total: u64, n: u64) -> Vec<(u64, u64)> {
    if total == 0 {
        return Vec::new();
    }
    let n = n.max(1).min(total);
    let step = total.div_ceil(n);
    let mut out = Vec::with_capacity(n as usize);
    let mut s = 0u64;
    while s < total {
        let e = (s + step - 1).min(total - 1);
        out.push((s, e));
        s = e + 1;
    }
    out
}

/// 校验一组区间确实无缝、无重叠地覆盖 `[0, total)`。自检与测试用。
///
/// 注意：运行期的二分会把新区间追加到末尾，所以区间**顺序是乱的**，
/// 这里必须先按起点排序再校验，不能假设输入有序。
pub fn ranges_cover(total: u64, rs: &[(u64, u64)]) -> bool {
    if total == 0 {
        return rs.is_empty();
    }
    if rs.is_empty() || rs.iter().any(|(s, e)| s > e) {
        return false;
    }
    let mut v = rs.to_vec();
    v.sort_by_key(|r| r.0);
    if v[0].0 != 0 || v[v.len() - 1].1 != total - 1 {
        return false;
    }
    v.windows(2).all(|w| w[1].0 == w[0].1 + 1)
}

/// 从 Content-Range 取总大小：`bytes 0-0/1234` 或 `bytes */1234`
pub fn total_from_content_range(cr: &str) -> Option<u64> {
    cr.rsplit('/').next()?.trim().parse::<u64>().ok()
}

fn percent_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' && i + 2 < b.len() {
            let hex = std::str::from_utf8(&b[i + 1..i + 3]).ok();
            if let Some(v) = hex.and_then(|h| u8::from_str_radix(h, 16).ok()) {
                out.push(v);
                i += 3;
                continue;
            }
        }
        out.push(b[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// 从 Content-Disposition 或 URL 猜文件名。
///
/// 返回的名字**保证是 Windows 能用的合法文件名**（见 [`sanitize_name`]）。
pub fn guess_name(url: &str, content_disposition: Option<&str>) -> String {
    if let Some(cd) = content_disposition {
        if let Some(name) = cd_filename(cd) {
            return name;
        }
    }
    // 手工拆 URL：scheme://host/path?query#frag
    let no_frag = url.split('#').next().unwrap_or(url);
    let no_query = no_frag.split('?').next().unwrap_or(no_frag);
    let path = match no_query.find("://") {
        Some(i) => match no_query[i + 3..].find('/') {
            Some(j) => &no_query[i + 3 + j..],
            None => "",
        },
        None => no_query,
    };
    let base = path.rsplit('/').next().unwrap_or("");
    let name = percent_decode(base);
    sanitize_name(&name)
}

/// 把服务器给的文件名清洗成 Windows 能用的名字。
///
/// 实测 hf-mirror 的 `Content-Disposition` 是
/// `...; filename="krea2_...safetensors";` —— 旧解析只去掉首尾引号、不去末尾分号，
/// 名字里就留下 `";`。**双引号是 Windows 非法字符**，建文件直接
/// `os error 123（文件名、目录名或卷标语法不正确）`。
///
/// 规则：非法字符换成 `_`，去掉控制字符，去掉末尾的点和空格（Windows 会静默去掉它们，
/// 导致"文件明明建了却找不到"），空名退回 `download.bin`。
pub fn sanitize_name(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for c in raw.chars() {
        if c.is_control() || matches!(c, '<' | '>' | ':' | '"' | '/' | '\\' | '|' | '?' | '*') {
            out.push('_');
        } else {
            out.push(c);
        }
    }
    let trimmed = out.trim().trim_end_matches(['.', ' ']).trim();
    if trimmed.is_empty() {
        "download.bin".to_string()
    } else {
        trimmed.to_string()
    }
}

/// 解析 `Content-Disposition` 里的文件名（RFC 6266）。
///
/// 优先普通 `filename=`（单层百分号编码），没有再退到 `filename*=UTF-8''...`。
/// 常见的脏写法都要能吃：引号里带 `;`、`\"` 转义、末尾残留分号、`UTF-8''` 前缀。
fn cd_filename(cd: &str) -> Option<String> {
    let lower = cd.to_ascii_lowercase();
    for (key, is_star) in [("filename=", false), ("filename*=", true)] {
        let Some(i) = lower.find(key) else {
            continue;
        };
        let rest = &cd[i + key.len()..];
        let value = if let Some(stripped) = rest.strip_prefix('"') {
            // 引号内允许出现 ';'，取到下一个引号为止
            match stripped.find('"') {
                Some(j) => &stripped[..j],
                None => stripped.trim_end_matches(';').trim(),
            }
        } else {
            rest.split(';').next().unwrap_or("").trim()
        };
        let mut v = value.trim();
        if is_star {
            // UTF-8''name —— 去掉 charset 前缀
            if let Some((_, r)) = v.split_once("''") {
                v = r;
            }
        }
        let v = v.trim_end_matches(';').trim();
        if v.is_empty() {
            continue;
        }
        let name = sanitize_name(&percent_decode(v));
        if !is_star {
            return Some(name);
        }
    }
    None
}

/// 校验并规整一个要放进请求头的值（`User-Agent`、`Cookie`）。
///
/// 返回值：`Ok(None)` = 空，不发这个头；`Ok(Some(v))` = 规整后的值；
/// `Err` = 含换行/控制字符。**这是信任边界**：这些值直接来自界面上用户粘贴的内容，
/// 换行会被 HTTP 当成"头结束"，也就是头注入（请求拆分），必须挡在引擎里。
pub fn clean_header_value(raw: &str) -> Result<Option<String>, String> {
    let v = raw.trim();
    if v.is_empty() {
        return Ok(None);
    }
    if let Some(c) = v.chars().find(|c| c.is_control()) {
        let name = match c {
            '\r' | '\n' => "换行".to_string(),
            _ => format!("控制字符 U+{:04X}", c as u32),
        };
        return Err(format!("含{name}"));
    }
    Ok(Some(v.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn human_formats() {
        assert_eq!(human(0), "0B");
        assert_eq!(human(1536), "1.5KB");
        assert_eq!(human(12 * 1024 * 1024), "12.0MB");
    }

    #[test]
    fn eta_boundaries() {
        assert_eq!(eta_text(Some(78.0)), "1分18秒");
        assert_eq!(eta_text(Some(3725.0)), "1小时02分");
        assert_eq!(eta_text(Some(9.0)), "9秒");
        assert_eq!(eta_text(None), "—");
        assert_eq!(eta_text(Some(f64::INFINITY)), "—");
        assert_eq!(eta_text(Some(f64::NAN)), "—");
        assert_eq!(eta_text(Some(-1.0)), "—");
    }

    #[test]
    fn split_covers_exactly() {
        for (total, n) in [
            (1000u64, 1u64),
            (1000, 3),
            (1000, 7),
            (999, 16),
            (5, 16),
            (1, 4),
            (12 * 1024 * 1024, 16),
        ] {
            let rs = split_ranges(total, n);
            assert!(ranges_cover(total, &rs), "total={total} n={n} rs={rs:?}");
        }
        assert!(split_ranges(0, 4).is_empty());
    }

    /// 运行期二分会把新区间追加到末尾，顺序是乱的 —— 校验必须容得下
    #[test]
    fn cover_check_tolerates_unsorted_split() {
        let rs = vec![(0u64, 499u64), (1000, 1499), (500, 999), (1500, 1999)];
        assert!(ranges_cover(2000, &rs), "乱序但无缝覆盖，应判通过");
        assert!(!ranges_cover(2000, &[(0, 499), (500, 999), (1500, 1999)]), "中间有洞");
        assert!(!ranges_cover(2000, &[(0, 999), (0, 999)]), "重叠");
        assert!(!ranges_cover(2000, &[(0, 1999), (0, 0)]), "多出一段");
    }

    #[test]
    fn content_range_total() {
        assert_eq!(total_from_content_range("bytes 0-0/1234"), Some(1234));
        assert_eq!(total_from_content_range("bytes */99"), Some(99));
        assert_eq!(total_from_content_range(""), None);
    }

    #[test]
    fn header_values_are_sanitized() {
        // 正常值：去掉首尾空白后原样通过
        assert_eq!(
            clean_header_value("  Mozilla/5.0 (X11)  ").unwrap(),
            Some("Mozilla/5.0 (X11)".to_string())
        );
        // 空 → 不发这个头（而不是发一个空头：实测阿里云镜像对空 UA 直接 403）
        assert_eq!(clean_header_value("   ").unwrap(), None);
        // 头注入：换行必须被拒（在引擎这一层挡，调用方漏了也拦得住）
        assert!(clean_header_value("dloader\r\nX-Injected: 1").is_err());
        assert!(clean_header_value("a\nb").is_err());
        assert!(clean_header_value("a\0b").is_err());
    }

    #[test]
    fn names() {
        assert_eq!(guess_name("https://h/a/b.bin?x=1", None), "b.bin");
        assert_eq!(guess_name("https://h/", None), "download.bin");
        assert_eq!(
            guess_name("https://h/x", Some("attachment; filename=\"真名.zip\"")),
            "真名.zip"
        );
        assert_eq!(guess_name("https://h/a%20b.txt", None), "a b.txt");
    }

    /// hf-mirror 的真实头：`filename="...";` —— 分号在引号外面。
    /// 旧解析只去首尾引号、不去末尾分号，名字里会留下 `";`（引号是 Windows 非法字符，
    /// 建文件报 os error 123）。
    #[test]
    fn content_disposition_with_trailing_semicolon() {
        let cd = "inline; filename*=UTF-8''krea2_%E6%9E%81-AURORAL-1.1.safetensors; \
                  filename=\"krea2_auroraNostalgia%28%E6%9E%81%E5%85%89%E6%97%A7%E6%A2%A6%29-AURORAL-1.1.safetensors\";";
        let n = guess_name("https://h/x", Some(cd));
        assert_eq!(
            n,
            "krea2_auroraNostalgia(极光旧梦)-AURORAL-1.1.safetensors"
        );
        assert!(!n.contains('"'), "名字里不能有引号");
        assert!(!n.ends_with(';'), "末尾不能残留分号");
    }

    /// 文件名里的 Windows 非法字符必须被清洗掉。
    #[test]
    fn sanitize_windows_invalid_names() {
        assert_eq!(sanitize_name("a\"b|c?.txt"), "a_b_c_.txt");
        assert_eq!(sanitize_name("dir\\name.txt"), "dir_name.txt");
        assert_eq!(sanitize_name("trailing. . "), "trailing");
        assert_eq!(sanitize_name(""), "download.bin");
        // 中文和括号是合法的，不能被误伤
        assert_eq!(sanitize_name("模型(旧梦).safetensors"), "模型(旧梦).safetensors");
    }
}
