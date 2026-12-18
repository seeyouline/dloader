//! 自动选源：把一个链接展开成**多个可尝试的来源**，按优先级排列。
//!
//! 动机（本机实测 2026-09-26）：`github.com` 本身**时通时不通**（连测 6 次：200、超时、超时、
//! 200、超时、超时），但它的官方后端（`codeload` / `raw` / `api`）和几个镜像前缀一直可用。
//! 也就是说"能不能下"原来是在赌运气 —— 而这个模块把"换路"变成确定性动作：引擎按顺序试候选，
//! 第一个能应答的就用它，剩下的交给多连接引擎。
//!
//! 纯函数，不碰网络，全部可单测。非 GitHub 链接只返回一个"原地址"候选，**行为完全不变**。

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Source {
    /// 日志里给用户看的短标签（"raw（官方后端）"这种）
    pub label: String,
    pub url: String,
}

impl Source {
    fn new(label: impl Into<String>, url: impl Into<String>) -> Source {
        Source {
            label: label.into(),
            url: url.into(),
        }
    }
}

/// 镜像前缀（实测都返回 206 且支持 Range）。顺序 = 先试哪个。
///
/// **2026-10-24 复测**（本机、同一条宽带，每个实例先跑 1MB 区间测单连接，再用 32 条连接测聚合）：
///
/// | 实例 | 单连接 | 聚合 | 备注 |
/// |---|---|---|---|
/// | gh-proxy.org | 135 KB/s | **3.5 MB/s**（32 连） | 今天最快，排第一 |
/// | gh-proxy.com | 68 KB/s | 1.3 MB/s（12 连） | 32 连时约 1/3 的分块要重试 |
/// | ghfile.geekertao.top | **191 KB/s** | 252 KB/s（12 连） | 单连接最强，但不随连接数涨 |
/// | ~~ghproxy.net~~ | 3 KB/s（21 秒才回第一个字节） | — | **已废弃，移出列表** |
///
/// 教训写在这里：这份清单**一定会腐烂**（`ghproxy.net` 就是从可用的第一名烂成 3KB/s 的）。
/// 所以它只负责给候选，能不能用由引擎现场筛（`source_alive`）+ 下载中按分块错开（见
/// `engine.rs` 的 `rotate_pick`）兜住。要加新实例，先按上表量一遍再排进去，别凭印象。
const PREFIXES: [(&str, &str); 3] = [
    ("gh-proxy.org", "https://gh-proxy.org/"),
    ("gh-proxy.com", "https://gh-proxy.com/"),
    ("ghfile.geekertao.top", "https://ghfile.geekertao.top/"),
];

const JSDELIVR: &str = "https://cdn.jsdelivr.net/gh/";

/// 把用户粘的链接展开成候选来源（按优先级）。
pub fn candidates(url: &str) -> Vec<Source> {
    let plain = || vec![Source::new("原地址", url.to_string())];
    let Some((scheme, host, segs)) = split(url) else {
        return plain();
    };
    if scheme != "http" && scheme != "https" {
        return plain();
    }
    match host.as_str() {
        "github.com" => github_com(url, &segs),
        "raw.githubusercontent.com" => raw_pasted(url, &segs),
        "codeload.github.com" => with_prefixes(url, "原地址"),
        // objects / api 的地址带签名或本身就是 API，不能套前缀
        _ => plain(),
    }
}

/// `github.com/...` 的各种页面：能不能下、该换成哪个官方后端
fn github_com(url: &str, segs: &[String]) -> Vec<Source> {
    let plain = vec![Source::new("原地址", url.to_string())];
    if segs.len() < 2 {
        return plain;
    }
    let (o, r) = (&segs[0], &segs[1]);
    match segs.get(2).map(|s| s.as_str()) {
        // 网页上"复制链接"拿到的多半是 blob 页 —— 真文件在 raw 上
        Some("blob") | Some("raw") if segs.len() >= 5 => {
            raw_candidates(o, r, &segs[3], &segs[4..].join("/"))
        }
        // 仓库页 / 目录页（包括段数不够的 blob）：换成官方打包口
        // （实测 `zip/HEAD` 直接可用，不用猜默认分支）
        None | Some("tree") | Some("blob") | Some("raw") => {
            archive_candidates(o, r, segs.get(3).map(|s| s.as_str()).unwrap_or("HEAD"))
        }
        // 老的 archive 链接：github.com 走不通，codeload 一直通
        Some("archive") if segs.len() >= 4 => {
            let ck = format!("https://codeload.github.com/{o}/{r}/archive/{}", segs[3..].join("/"));
            let mut v = vec![Source::new("codeload（官方后端）", ck.clone())];
            v.extend(prefix_all(&ck));
            v.push(Source::new("原地址", url.to_string()));
            v
        }
        // Release 文件：原站可能不通，镜像前缀实测可用且支持 Range
        Some("releases") if segs.get(3).map(|s| s.as_str()) == Some("download") => {
            let mut v = vec![Source::new("原地址", url.to_string())];
            v.extend(prefix_all(url));
            v
        }
        _ => plain,
    }
}

/// 单文件：官方 raw 优先（权威、支持 Range），jsdelivr 快做兜底，镜像垫底
fn raw_candidates(o: &str, r: &str, ref_: &str, path: &str) -> Vec<Source> {
    let raw = format!("https://raw.githubusercontent.com/{o}/{r}/{ref_}/{path}");
    let mut v = vec![
        Source::new("raw（官方后端）", raw.clone()),
        Source::new("jsdelivr CDN", format!("{JSDELIVR}{o}/{r}@{ref_}/{path}")),
    ];
    v.extend(prefix_all(&raw));
    v
}

/// 粘的就是 raw 地址
fn raw_pasted(url: &str, segs: &[String]) -> Vec<Source> {
    let mut v = vec![Source::new("原地址", url.to_string())];
    if segs.len() >= 4 {
        v.push(Source::new(
            "jsdelivr CDN",
            format!(
                "{JSDELIVR}{o}/{r}@{ref_}/{path}",
                o = segs[0],
                r = segs[1],
                ref_ = segs[2],
                path = segs[3..].join("/")
            ),
        ));
    }
    v.extend(prefix_all(url));
    v
}

/// 仓库压缩包：官方打包口 + 镜像（**不**把原地址放进候选 —— 那会下回来一个 HTML 网页）
fn archive_candidates(o: &str, r: &str, ref_: &str) -> Vec<Source> {
    let ck = format!("https://codeload.github.com/{o}/{r}/zip/{ref_}");
    let mut v = vec![Source::new("源码压缩包（codeload）", ck.clone())];
    v.extend(prefix_all(&ck));
    v
}

fn with_prefixes(url: &str, label: &str) -> Vec<Source> {
    let mut v = vec![Source::new(label, url.to_string())];
    v.extend(prefix_all(url));
    v
}

fn prefix_all(url: &str) -> Vec<Source> {
    PREFIXES
        .iter()
        .map(|(name, p)| Source::new(*name, format!("{p}{url}")))
        .collect()
}

/// `scheme://host/path...` → (scheme, host 小写无端口, 路径段)；query/fragment 丢掉
fn split(url: &str) -> Option<(String, String, Vec<String>)> {
    let (scheme, rest) = url.split_once("://")?;
    let rest = rest.split(['?', '#']).next().unwrap_or(rest);
    let (authority, path) = match rest.find('/') {
        Some(i) => (&rest[..i], &rest[i..]),
        None => (rest, ""),
    };
    let host = authority.rsplit('@').next().unwrap_or(authority);
    let host = host.split(':').next().unwrap_or(host).to_ascii_lowercase();
    let segs: Vec<String> = path
        .trim_start_matches('/')
        .split('/')
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string())
        .collect();
    Some((scheme.to_ascii_lowercase(), host, segs))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn urls(v: &[Source]) -> Vec<String> {
        v.iter().map(|s| s.url.clone()).collect()
    }

    /// 网页上"复制链接"拿到的 blob 地址 → 真文件在 raw 上（官方后端 + CDN + 镜像）
    #[test]
    fn blob_page_becomes_raw_file() {
        let c = candidates("https://github.com/vuejs/core/blob/main/package.json");
        assert_eq!(c[0].url, "https://raw.githubusercontent.com/vuejs/core/main/package.json");
        assert_eq!(c[1].url, "https://cdn.jsdelivr.net/gh/vuejs/core@main/package.json");
        assert_eq!(c[2].url, "https://gh-proxy.org/https://raw.githubusercontent.com/vuejs/core/main/package.json");
        assert_eq!(c.len(), 5, "raw / jsdelivr / 三个镜像");
    }

    /// 目录层级更深的 blob：路径要完整保留
    #[test]
    fn deep_blob_keeps_full_path() {
        let c = candidates("https://github.com/o/r/blob/v1.2.3/a/b/c.txt");
        assert_eq!(c[0].url, "https://raw.githubusercontent.com/o/r/v1.2.3/a/b/c.txt");
        assert_eq!(c[1].url, "https://cdn.jsdelivr.net/gh/o/r@v1.2.3/a/b/c.txt");
    }

    /// 仓库页：换成官方打包口，而且**不能**把网页本身当文件下
    #[test]
    fn repo_page_becomes_archive_and_never_the_html() {
        let c = candidates("https://github.com/vuejs/core");
        assert_eq!(c[0].url, "https://codeload.github.com/vuejs/core/zip/HEAD");
        assert!(
            !urls(&c).iter().any(|u| u == "https://github.com/vuejs/core"),
            "仓库页不能被当成待下文件：{:?}",
            urls(&c)
        );
        let t = candidates("https://github.com/vuejs/core/tree/v3.4.0");
        assert_eq!(t[0].url, "https://codeload.github.com/vuejs/core/zip/v3.4.0");
    }

    /// Release 文件：原站优先，但一定带上镜像兜底
    #[test]
    fn release_asset_has_mirror_fallbacks() {
        let c = candidates("https://github.com/cli/cli/releases/download/v2.40.0/gh.zip");
        assert_eq!(c[0].url, "https://github.com/cli/cli/releases/download/v2.40.0/gh.zip");
        assert_eq!(c[1].url, "https://gh-proxy.org/https://github.com/cli/cli/releases/download/v2.40.0/gh.zip");
        assert_eq!(c[2].url, "https://gh-proxy.com/https://github.com/cli/cli/releases/download/v2.40.0/gh.zip");
        assert_eq!(c[3].url, "https://ghfile.geekertao.top/https://github.com/cli/cli/releases/download/v2.40.0/gh.zip");
    }

    /// 粘 raw 地址：原样 + jsdelivr + 镜像；带上 query（`?raw=1`）时 query 要丢掉
    #[test]
    fn pasted_raw_and_query_is_dropped() {
        let c = candidates("https://raw.githubusercontent.com/o/r/main/x.bin?raw=1");
        assert_eq!(c[0].url, "https://raw.githubusercontent.com/o/r/main/x.bin?raw=1");
        assert_eq!(c[1].url, "https://cdn.jsdelivr.net/gh/o/r@main/x.bin");
    }

    /// 老的 archive 链接：github.com 走不通，codeload 一直通 → codeload 排第一
    #[test]
    fn old_archive_link_goes_to_codeload_first() {
        let c = candidates("https://github.com/vuejs/core/archive/refs/heads/main.zip");
        assert_eq!(c[0].url, "https://codeload.github.com/vuejs/core/archive/refs/heads/main.zip");
    }

    /// 非 GitHub 链接：**只有一个原地址**，行为与加这个功能之前完全一致
    #[test]
    fn non_github_is_untouched() {
        for u in [
            "https://mirrors.aliyun.com/ubuntu/ls-lR.gz",
            "http://127.0.0.1:8000/x.bin",
            "https://registry.npmmirror.com/vue",
        ] {
            let c = candidates(u);
            assert_eq!(c.len(), 1, "{u} 不该被改写");
            assert_eq!(c[0].url, u);
        }
    }

    /// 带签名/带凭据的地址绝不套前缀（套了就失效甚至泄露）
    #[test]
    fn signed_and_private_hosts_are_untouched() {
        let u = "https://objects.githubusercontent.com/github-production-release-asset/1/2?X-Amz-Signature=abc";
        assert_eq!(candidates(u).len(), 1);
        let o = "https://github.com/o/r/releases";
        assert_eq!(candidates(o).len(), 1, "Release 列表页不是文件，别乱换");
    }
}
