//! HLS（m3u8）播放列表解析。
//!
//! **纯函数**：给文本 + 它的地址 → 结构化结果，不碰网络，方便单测。
//!
//! 覆盖：
//! - master playlist 的清晰度列表（BANDWIDTH / RESOLUTION / CODECS）；
//! - media playlist 的分片列表（相对地址解析、EXTINF 时长）；
//! - AES-128 密钥（URI + IV；METHOD=NONE 复位）；
//! - EXT-X-MAP（fMP4 初始化段）、EXT-X-MEDIA-SEQUENCE、EXT-X-ENDLIST（点播/直播判定）。
//!
//! 不覆盖：SAMPLE-AES、DRM（Widevine 等）—— 遇到不支持的 METHOD **明确报错**，
//! 不静默当明文下（否则用户拿到的是损坏的视频）。

use std::collections::HashMap;

/// master playlist 里的一个清晰度。
#[derive(Debug, Clone, PartialEq)]
pub struct Variant {
    pub bandwidth: u64,
    pub resolution: Option<(u32, u32)>,
    pub codecs: Option<String>,
    pub url: String,
}

/// AES-128 密钥信息。`iv = None` 时按 RFC 8216 用媒体序号生成。
#[derive(Debug, Clone, PartialEq)]
pub struct Key {
    pub method: String,
    pub uri: String,
    pub iv: Option<[u8; 16]>,
}

/// media playlist 里的一个分片。
#[derive(Debug, Clone, PartialEq)]
pub struct Segment {
    pub url: String,
    pub duration: f32,
    /// 媒体序号（media sequence + 下标）：IV 缺省时用它生成 128 位大端 IV。
    pub sequence: u64,
    /// EXT-X-BYTERANGE：`(长度, 起始偏移)`。
    pub byte_range: Option<(u64, u64)>,
    /// 这个分片生效的密钥（播放途中可能换 key）。
    pub key: Option<Key>,
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct Playlist {
    /// true = master（清晰度列表）；false = media（分片列表）。
    pub is_master: bool,
    pub variants: Vec<Variant>,
    pub segments: Vec<Segment>,
    /// fMP4 初始化段（EXT-X-MAP）。
    pub map: Option<String>,
    /// 有 ENDLIST = 点播；没有 = 直播（清单会一直追加）。
    pub endlist: bool,
    pub target_duration: Option<f32>,
    pub media_sequence: u64,
}

/// 解析 m3u8 文本。`base_url` 是这份清单自己的地址（用来解析相对路径）。
pub fn parse_m3u8(text: &str, base_url: &str) -> Result<Playlist, String> {
    let mut lines = text.lines().map(|l| l.trim()).filter(|l| !l.is_empty());
    let first = lines.next().unwrap_or("");
    if !first.starts_with("#EXTM3U") {
        return Err("不是 m3u8 文件（缺少 #EXTM3U 头）".into());
    }

    let mut pl = Playlist::default();
    let mut pending_inf: Option<f32> = None;
    let mut pending_variant: Option<HashMap<String, String>> = None;
    let mut pending_range: Option<(u64, u64)> = None;
    let mut key: Option<Key> = None;
    let mut media_seq: u64 = 0;
    let mut seg_idx: u64 = 0;

    for line in lines {
        if let Some(rest) = line.strip_prefix("#EXT-X-STREAM-INF:") {
            pending_variant = Some(parse_attrs(rest));
            continue;
        }
        if let Some(rest) = line.strip_prefix("#EXTINF:") {
            let dur = rest.split(',').next().unwrap_or("").trim();
            pending_inf = Some(dur.parse().unwrap_or(0.0));
            continue;
        }
        if let Some(rest) = line.strip_prefix("#EXT-X-KEY:") {
            key = parse_key(&parse_attrs(rest), base_url)?;
            continue;
        }
        if let Some(rest) = line.strip_prefix("#EXT-X-MAP:") {
            let attrs = parse_attrs(rest);
            if let Some(uri) = attrs.get("URI") {
                pl.map = Some(resolve_url(base_url, uri));
            }
            continue;
        }
        if let Some(rest) = line.strip_prefix("#EXT-X-MEDIA-SEQUENCE:") {
            media_seq = rest.trim().parse().unwrap_or(0);
            pl.media_sequence = media_seq;
            continue;
        }
        if let Some(rest) = line.strip_prefix("#EXT-X-TARGETDURATION:") {
            pl.target_duration = rest.trim().parse().ok();
            continue;
        }
        if let Some(rest) = line.strip_prefix("#EXT-X-BYTERANGE:") {
            pending_range = parse_byte_range(rest);
            continue;
        }
        if line == "#EXT-X-ENDLIST" {
            pl.endlist = true;
            continue;
        }
        if line.starts_with('#') {
            continue; // 其它标签忽略
        }

        // URI 行
        if let Some(attrs) = pending_variant.take() {
            pl.is_master = true;
            pl.variants.push(Variant {
                bandwidth: attrs
                    .get("BANDWIDTH")
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(0),
                resolution: attrs.get("RESOLUTION").and_then(|v| parse_resolution(v)),
                codecs: attrs.get("CODECS").cloned(),
                url: resolve_url(base_url, line),
            });
        } else if let Some(dur) = pending_inf.take() {
            pl.segments.push(Segment {
                url: resolve_url(base_url, line),
                duration: dur,
                sequence: media_seq + seg_idx,
                byte_range: pending_range.take(),
                key: key.clone(),
            });
            seg_idx += 1;
        }
    }

    if pl.is_master {
        if pl.variants.is_empty() {
            return Err("master 清单里没有找到任何清晰度".into());
        }
    } else if pl.segments.is_empty() {
        return Err("m3u8 里没有找到任何分片".into());
    }
    Ok(pl)
}

/// 默认清晰度：带宽最高的那个。
pub fn best_variant(pl: &Playlist) -> Option<&Variant> {
    pl.variants.iter().max_by_key(|v| v.bandwidth)
}

/// 总时长（秒）。点播清单才有意义。
pub fn total_duration(pl: &Playlist) -> f32 {
    pl.segments.iter().map(|s| s.duration).sum()
}

/// 相对地址解析：`http(s)://` 原样、`//host/...` 补协议、`/...` 补主机、
/// 其它按 base 的目录拼，并规整 `.` / `..`。
pub fn resolve_url(base: &str, reference: &str) -> String {
    let reference = reference.trim();
    if reference.starts_with("http://") || reference.starts_with("https://") {
        return reference.to_string();
    }
    let Some((scheme, rest)) = base.split_once("://") else {
        return reference.to_string();
    };
    let (host, path) = match rest.find('/') {
        Some(i) => (&rest[..i], &rest[i..]),
        None => (rest, "/"),
    };
    if let Some(r) = reference.strip_prefix("//") {
        return format!("{scheme}://{r}");
    }
    if let Some(r) = reference.strip_prefix('/') {
        let joined = format!("/{r}");
        let (p, q) = split_query(&joined);
        return with_query(format!("{scheme}://{host}{}", normalize_path(p)), q);
    }
    let base_path = path.split('?').next().unwrap_or(path);
    let dir = match base_path.rfind('/') {
        Some(i) => &base_path[..=i],
        None => "/",
    };
    let joined = format!("{dir}{reference}");
    let (p, q) = split_query(&joined);
    with_query(
        format!("{scheme}://{host}{}", normalize_path(p)),
        q,
    )
}

fn split_query(s: &str) -> (&str, Option<&str>) {
    match s.split_once('?') {
        Some((p, q)) => (p, Some(q)),
        None => (s, None),
    }
}

fn normalize_path(p: &str) -> String {
    let mut out: Vec<&str> = Vec::new();
    for seg in p.split('/') {
        match seg {
            "" | "." => {}
            ".." => {
                out.pop();
            }
            s => out.push(s),
        }
    }
    format!("/{}", out.join("/"))
}

fn with_query(p: String, q: Option<&str>) -> String {
    match q {
        Some(q) => format!("{p}?{q}"),
        None => p,
    }
}

fn parse_resolution(s: &str) -> Option<(u32, u32)> {
    let (w, h) = s.split_once('x')?;
    Some((w.trim().parse().ok()?, h.trim().parse().ok()?))
}

/// `n[@o]`：长度 n、起始偏移 o（缺省 0）。
fn parse_byte_range(rest: &str) -> Option<(u64, u64)> {
    let rest = rest.split(',').next()?.trim();
    match rest.split_once('@') {
        Some((n, o)) => Some((n.trim().parse().ok()?, o.trim().parse().ok()?)),
        None => Some((rest.parse().ok()?, 0)),
    }
}

/// 解析 `KEY=VALUE,KEY="a,b"` 形式的属性串。
fn parse_attrs(s: &str) -> HashMap<String, String> {
    let mut out = HashMap::new();
    let mut cur = String::new();
    let mut in_quotes = false;
    let mut parts: Vec<String> = Vec::new();
    for c in s.chars() {
        match c {
            '"' => {
                in_quotes = !in_quotes;
                cur.push(c);
            }
            ',' if !in_quotes => parts.push(std::mem::take(&mut cur)),
            _ => cur.push(c),
        }
    }
    if !cur.trim().is_empty() {
        parts.push(cur);
    }
    for part in parts {
        if let Some((k, v)) = part.split_once('=') {
            let k = k.trim().to_string();
            let v = v.trim().trim_matches('"').to_string();
            out.insert(k, v);
        }
    }
    out
}

fn parse_key(attrs: &HashMap<String, String>, base_url: &str) -> Result<Option<Key>, String> {
    let method = attrs
        .get("METHOD")
        .map(|s| s.as_str())
        .unwrap_or("NONE");
    match method {
        "NONE" => Ok(None),
        "AES-128" => {
            let uri = attrs
                .get("URI")
                .ok_or_else(|| "AES-128 密钥缺少 URI".to_string())?;
            let iv = match attrs.get("IV") {
                Some(v) => Some(parse_iv(v)?),
                None => None,
            };
            Ok(Some(Key {
                method: method.to_string(),
                uri: resolve_url(base_url, uri),
                iv,
            }))
        }
        other => Err(format!(
            "不支持的 HLS 加密方式：{other}（只支持 AES-128 / 不加密）"
        )),
    }
}

fn parse_iv(s: &str) -> Result<[u8; 16], String> {
    let h = s.trim().trim_start_matches("0x").trim_start_matches("0X");
    if h.is_empty() || h.len() > 32 || !h.chars().all(|c| c.is_ascii_hexdigit()) {
        return Err(format!("IV 不是合法的十六进制：{s}"));
    }
    let padded = format!("{:0>32}", h);
    let mut out = [0u8; 16];
    for (i, slot) in out.iter_mut().enumerate() {
        *slot = u8::from_str_radix(&padded[i * 2..i * 2 + 2], 16)
            .map_err(|_| format!("IV 不是合法的十六进制：{s}"))?;
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn media_playlist_parses_segments_and_relative_urls() {
        let text = "#EXTM3U\n\
#EXT-X-VERSION:3\n\
#EXT-X-TARGETDURATION:4\n\
#EXT-X-MEDIA-SEQUENCE:10\n\
#EXTINF:4.0,\n\
seg-1.ts?token=a\n\
#EXTINF:3.5,\n\
../b/seg-2.ts\n\
#EXTINF:4.0,\n\
/abs/seg-3.ts\n\
#EXTINF:2.0,\n\
https://cdn.example/x/seg-4.ts\n\
#EXT-X-ENDLIST\n";
        let pl = parse_m3u8(text, "https://site.example/a/b/index.m3u8?sign=1").unwrap();
        assert!(!pl.is_master);
        assert!(pl.endlist);
        assert_eq!(pl.media_sequence, 10);
        assert_eq!(pl.target_duration, Some(4.0));
        assert_eq!(pl.segments.len(), 4);
        assert_eq!(pl.segments[0].url, "https://site.example/a/b/seg-1.ts?token=a");
        assert_eq!(pl.segments[1].url, "https://site.example/a/b/seg-2.ts");
        assert_eq!(pl.segments[2].url, "https://site.example/abs/seg-3.ts");
        assert_eq!(pl.segments[3].url, "https://cdn.example/x/seg-4.ts");
        assert_eq!(pl.segments[0].duration, 4.0);
        assert_eq!(pl.segments[0].sequence, 10);
        assert_eq!(pl.segments[3].sequence, 13);
        assert!((total_duration(&pl) - 13.5).abs() < 0.01);
    }

    #[test]
    fn master_playlist_lists_variants_and_best_is_highest_bandwidth() {
        let text = "#EXTM3U\n\
#EXT-X-STREAM-INF:BANDWIDTH=800000,RESOLUTION=640x360,CODECS=\"avc1.4d401e,mp4a.40.2\"\n\
low/index.m3u8\n\
#EXT-X-STREAM-INF:BANDWIDTH=2800000,RESOLUTION=1280x720\n\
hd/index.m3u8\n";
        let pl = parse_m3u8(text, "https://site.example/v/master.m3u8").unwrap();
        assert!(pl.is_master);
        assert_eq!(pl.variants.len(), 2);
        assert_eq!(pl.variants[0].bandwidth, 800_000);
        assert_eq!(pl.variants[0].resolution, Some((640, 360)));
        assert_eq!(
            pl.variants[0].codecs.as_deref(),
            Some("avc1.4d401e,mp4a.40.2"),
            "CODECS 里的逗号不能被当成分隔符"
        );
        assert_eq!(pl.variants[1].url, "https://site.example/v/hd/index.m3u8");
        let best = best_variant(&pl).unwrap();
        assert_eq!(best.bandwidth, 2_800_000);
    }

    #[test]
    fn aes_key_and_map_are_resolved() {
        let text = "#EXTM3U\n\
#EXT-X-KEY:METHOD=AES-128,URI=\"key.bin\",IV=0x00000000000000000000000000000001\n\
#EXT-X-MAP:URI=\"init.mp4\"\n\
#EXTINF:4.0,\n\
seg.ts\n";
        let pl = parse_m3u8(text, "https://site.example/a/index.m3u8").unwrap();
        let key = pl.segments[0].key.as_ref().unwrap();
        assert_eq!(key.method, "AES-128");
        assert_eq!(key.uri, "https://site.example/a/key.bin");
        assert_eq!(key.iv.unwrap()[15], 1);
        assert_eq!(pl.map.as_deref(), Some("https://site.example/a/init.mp4"));
    }

    #[test]
    fn key_none_resets_aes_and_simplet_aes_is_rejected() {
        let reset = "#EXTM3U\n\
#EXT-X-KEY:METHOD=AES-128,URI=\"k.bin\"\n\
#EXTINF:4.0,\n\
seg1.ts\n\
#EXT-X-KEY:METHOD=NONE\n\
#EXTINF:4.0,\n\
seg2.ts\n";
        let pl = parse_m3u8(reset, "https://x/").unwrap();
        assert!(pl.segments[0].key.is_some());
        assert!(pl.segments[1].key.is_none(), "METHOD=NONE 应该复位");

        let sample = "#EXTM3U\n#EXT-X-KEY:METHOD=SAMPLE-AES,URI=\"k.bin\"\n#EXTINF:4.0,\nseg.ts\n";
        let e = parse_m3u8(sample, "https://x/").unwrap_err();
        assert!(e.contains("SAMPLE-AES"));
    }

    #[test]
    fn not_a_playlist_is_rejected() {
        assert!(parse_m3u8("<html>not a playlist</html>", "https://x/").is_err());
        assert!(parse_m3u8("#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1\n", "https://x/").is_err());
    }

    #[test]
    fn url_resolution_edge_cases() {
        assert_eq!(
            resolve_url("https://a/b/c.m3u8", "//cdn.x/y.ts"),
            "https://cdn.x/y.ts"
        );
        assert_eq!(
            resolve_url("https://a/b/c.m3u8", "./d.ts"),
            "https://a/b/d.ts"
        );
        assert_eq!(
            resolve_url("https://a/b/c.m3u8", "../../d.ts"),
            "https://a/d.ts"
        );
        assert_eq!(
            resolve_url("https://a/b/c.m3u8?x=1", "d.ts"),
            "https://a/b/d.ts",
            "相对地址不应继承清单的查询串"
        );
    }
}
