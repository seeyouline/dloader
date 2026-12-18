//! 浏览器接管的"本地桥"：接收浏览器扩展交过来的下载任务。
//!
//! 为什么要本地桥：扩展不能直接调应用的内部接口，只能走一个本机端口。这里刻意用最朴素的
//! HTTP（`std::net`，不引框架），因为 spike 已实测：扩展往 127.0.0.1 发请求连 CORS 预检都不需要。
//!
//! **安全**（这一步不能省）：这个端口任何本机网页都能连，所以必须能区分"扩展发的"和
//! "某个网页偷偷发的"：
//!   1. 只绑 127.0.0.1，并再查一次来源地址是回环；
//!   2. **`Origin` 必须是 `chrome-extension://` 或 `moz-extension://`** —— 这个头由浏览器强制
//!      写入，网页**无法伪造**，所以它正好挡住"任何网站往桥里塞任务"；
//!   3. `Host` 必须是本机地址，挡住 DNS rebinding。
//!
//! 协议（给扩展看的）：
//!   `GET  /ping`  → `200 {"ok":true}`：扩展用来判断应用在不在
//!                   （**故意不带版本号**：应用版本只写在 tauri.conf.json 一处；
//!                     在这儿再放一份迟早会不一致 —— 第一版就是这么漂成 0.1.0 的）
//!   `POST /take`  → body 是 JSON `{"url","filename","referrer"}`；**应用接收成功才回 200**，
//!                   扩展收到 200 才去取消浏览器那条下载（收不到就不动，让浏览器照常下）

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;

/// 固定端口。扩展里写了同一个值（`extension/sw.js` 的 `BRIDGE`）—— 改一处要改两处。
pub const PORT: u16 = 41817;

/// 扩展交过来的任务
#[derive(Debug, Clone, PartialEq, serde::Deserialize)]
pub struct TakeRequest {
    pub url: String,
    #[serde(default)]
    pub filename: Option<String>,
    #[serde(default)]
    pub referrer: Option<String>,
    /// 这条下载在浏览器里的创建时间（毫秒时间戳）。
    ///
    /// 用来识别"浏览器恢复的旧下载"：Chrome 重启后会把没下完的记录重走一遍 `onCreated`，
    /// 那些链接的签名多半早过期了，接过来只会批量报错（见 `crate::take`）。
    /// **老版本扩展不传** → None，此时只能靠"忙不忙"判断。
    #[serde(default)]
    pub started_at: Option<u64>,
}

/// 这个请求是不是"浏览器扩展从本机发来的"。见文件头注释里的三条理由。
///
/// `require_extension_origin`：**写操作（交任务）必须为 true**；只读的 `/ping` 放宽一点 ——
/// 万一某个浏览器版本不给扩展请求带 `Origin`，也不能因此认定"应用没开"而彻底不接管。
/// 放宽是安全的：`/ping` 没有副作用，而且网页发起的跨站 **POST 一定带 Origin**，
/// 所以真正的写入口 `/take` 依然挡得住。
pub fn validate(
    remote: &SocketAddr,
    origin: Option<&str>,
    host: Option<&str>,
    require_extension_origin: bool,
) -> Result<(), String> {
    if !remote.ip().is_loopback() {
        return Err(format!("不是本机请求：{}", remote.ip()));
    }
    let from_extension = origin
        .map(|o| o.starts_with("chrome-extension://") || o.starts_with("moz-extension://"))
        .unwrap_or(false);
    if require_extension_origin && !from_extension {
        return Err(format!(
            "来源不是浏览器扩展（Origin={}）—— 网页无法伪造这个头，所以这里挡住了",
            origin.unwrap_or("(没带)")
        ));
    }
    let h = host.unwrap_or("").split(':').next().unwrap_or("").to_string();
    if !matches!(h.as_str(), "127.0.0.1" | "localhost" | "[::1]" | "::1") {
        return Err(format!("Host 不是本机：{h}"));
    }
    Ok(())
}

/// 一个极小的 HTTP 请求（我们只用到这几个字段）
struct Req {
    method: String,
    path: String,
    origin: Option<String>,
    host: Option<String>,
    body: String,
}

fn read_request(stream: &TcpStream) -> std::io::Result<Req> {
    let mut reader = BufReader::new(stream.try_clone()?);
    let mut line = String::new();
    reader.read_line(&mut line)?;
    let mut parts = line.split_whitespace();
    let method = parts.next().unwrap_or("").to_string();
    let path = parts.next().unwrap_or("/").to_string();

    let mut origin = None;
    let mut host = None;
    let mut len = 0usize;
    loop {
        let mut h = String::new();
        if reader.read_line(&mut h)? == 0 || h.trim().is_empty() {
            break;
        }
        let lower = h.to_ascii_lowercase();
        let value = h.split_once(':').map(|(_, v)| v.trim().to_string());
        if lower.starts_with("origin:") {
            origin = value;
        } else if lower.starts_with("host:") {
            host = value;
        } else if lower.starts_with("content-length:") {
            len = value.and_then(|v| v.parse().ok()).unwrap_or(0);
        }
    }
    let mut body = String::new();
    if len > 0 {
        let mut buf = vec![0u8; len.min(64 * 1024)];
        let n = reader.read(&mut buf)?;
        body = String::from_utf8_lossy(&buf[..n]).into_owned();
    }
    Ok(Req {
        method,
        path,
        origin,
        host,
        body,
    })
}

fn respond(stream: &mut TcpStream, status: &str, body: &str) {
    let bytes = body.as_bytes();
    let head = format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json; charset=utf-8\r\n\
         Content-Length: {}\r\nAccess-Control-Allow-Origin: *\r\n\
         Access-Control-Allow-Headers: content-type\r\nConnection: close\r\n\r\n",
        bytes.len()
    );
    let _ = stream.write_all(head.as_bytes());
    let _ = stream.write_all(bytes);
    let _ = stream.flush();
}

/// 收一个扩展交来的任务，返回给扩展的结论。
///
/// `on_take` 返回 `Ok(())` = 应用**真的接下了**这个任务（扩展才会去取消浏览器那条下载）；
/// 返回 `Err(原因)` = 没收下（扩展什么都不做，让浏览器照常下）。
pub type TakeHandler = Arc<dyn Fn(TakeRequest) -> Result<(), String> + Send + Sync + 'static>;

fn handle_conn(
    mut stream: TcpStream,
    peer: SocketAddr,
    on_take: &TakeHandler,
    log: &(dyn Fn(String) + Send + Sync),
) {
    let req = match read_request(&stream) {
        Ok(r) => r,
        Err(e) => {
            respond(&mut stream, "400 Bad Request", &format!("{{\"ok\":false,\"why\":\"{e}\"}}"));
            return;
        }
    };
    if req.method == "OPTIONS" {
        respond(&mut stream, "204 No Content", "");
        return;
    }
    let strict = req.path == "/take";
    if let Err(why) = validate(&peer, req.origin.as_deref(), req.host.as_deref(), strict) {
        // 只记"交任务被拒"：那是用户能感觉到的失败（浏览器没被接管），需要能查。
        // /ping 的拒绝（别的程序扫端口、网页试探）不记，免得刷屏。
        if strict {
            log(format!("浏览器接管：拒绝了一个来源不对的任务（{why}）"));
        }
        respond(
            &mut stream,
            "403 Forbidden",
            &format!("{{\"ok\":false,\"why\":{}}}", json_str(&why)),
        );
        return;
    }
    match (req.method.as_str(), req.path.as_str()) {
        ("GET", "/ping") => respond(&mut stream, "200 OK", "{\"ok\":true}"),
        ("POST", "/take") => match serde_json::from_str::<TakeRequest>(&req.body) {
            Ok(t) if !t.url.trim().is_empty() => match on_take(t) {
                Ok(()) => respond(&mut stream, "200 OK", "{\"ok\":true}"),
                Err(why) => respond(
                    &mut stream,
                    "409 Conflict",
                    &format!("{{\"ok\":false,\"why\":{}}}", json_str(&why)),
                ),
            },
            Ok(_) => respond(&mut stream, "400 Bad Request", "{\"ok\":false,\"why\":\"url 是空的\"}"),
            Err(e) => respond(
                &mut stream,
                "400 Bad Request",
                &format!("{{\"ok\":false,\"why\":{}}}", json_str(&format!("请求格式不对：{e}"))),
            ),
        },
        _ => respond(&mut stream, "404 Not Found", "{\"ok\":false,\"why\":\"没有这个接口\"}"),
    }
}

/// 最小的 JSON 字符串转义（只为了不引 serde_json 的 to_string 走一遍结构体）
fn json_str(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            c if (c as u32) < 0x20 => out.push(' '),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// 起桥。返回后桥在后台线程里跑；端口被占只打日志、不影响应用启动。
pub fn start(on_take: TakeHandler, log: Arc<dyn Fn(String) + Send + Sync + 'static>) {
    std::thread::spawn(move || {
        let listener = match TcpListener::bind(("127.0.0.1", PORT)) {
            Ok(l) => l,
            Err(e) => {
                log(format!(
                    "浏览器接管没起来：端口 {PORT} 被占用（{e}）—— 接管功能不可用，其它功能正常"
                ));
                return;
            }
        };
        log(format!("浏览器接管已就绪（本机端口 {PORT}）"));
        for stream in listener.incoming() {
            let Ok(stream) = stream else { continue };
            let Ok(peer) = stream.peer_addr() else { continue };
            let on_take = Arc::clone(&on_take);
            let log = Arc::clone(&log);
            std::thread::spawn(move || handle_conn(stream, peer, &on_take, log.as_ref()));
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn addr(ip: &str) -> SocketAddr {
        // 不能用 `format!("{ip}:50000").parse()`：IPv6 要写成 `[::1]:50000`，
        // 直接拼会报 AddrParseError
        SocketAddr::new(ip.parse::<std::net::IpAddr>().unwrap(), 50000)
    }

    /// 只有"浏览器扩展从本机发的"才放行 —— 这是这个地方唯一的安全边界
    #[test]
    fn bridge_only_accepts_local_extension_requests() {
        // 正常：扩展从本机来
        assert!(validate(&addr("127.0.0.1"), Some("chrome-extension://abc"), Some("127.0.0.1:41817"), true).is_ok());
        assert!(validate(&addr("::1"), Some("moz-extension://abc"), Some("localhost:41817"), true).is_ok());

        // 网页想塞任务：Origin 是网站 → 拒（而且这个头网页改不了，所以拒得掉）
        assert!(validate(&addr("127.0.0.1"), Some("https://evil.example"), Some("127.0.0.1"), true).is_err());
        assert!(validate(&addr("127.0.0.1"), None, Some("127.0.0.1"), true).is_err(), "交任务没带 Origin 要拒");
        // 冒充扩展但前缀不对
        assert!(validate(&addr("127.0.0.1"), Some("chrome-extensionx://a"), Some("127.0.0.1"), true).is_err());
        // 外部地址（虽然绑的是回环，这里是第二道）
        assert!(validate(&addr("192.168.1.9"), Some("chrome-extension://abc"), Some("127.0.0.1"), true).is_err());
        // DNS rebinding：Host 指向别的域名
        assert!(validate(&addr("127.0.0.1"), Some("chrome-extension://abc"), Some("evil.example"), true).is_err());
        // /ping 放宽：某浏览器不给扩展请求带 Origin 时，也不能因此认定"应用没开"
        assert!(validate(&addr("127.0.0.1"), None, Some("127.0.0.1"), false).is_ok());
        // 放宽只对只读接口；写接口永远是严格的（网页发的跨站 POST 一定带 Origin）
        assert!(validate(&addr("127.0.0.1"), Some("https://evil.example"), Some("127.0.0.1"), false).is_ok(), "ping 不看来源，但也没副作用");
    }

    #[test]
    fn take_request_parsing() {
        let t: TakeRequest =
            serde_json::from_str(r#"{"url":"https://a/b.zip","filename":"b.zip","referrer":"https://a/"}"#).unwrap();
        assert_eq!(t.url, "https://a/b.zip");
        assert_eq!(t.filename.as_deref(), Some("b.zip"));
        assert_eq!(t.referrer.as_deref(), Some("https://a/"));

        // 扩展只给 url 也得能用（少了字段不能报错）
        let t2: TakeRequest = serde_json::from_str(r#"{"url":"https://a/b.zip"}"#).unwrap();
        assert_eq!(t2.filename, None);
        assert_eq!(t2.started_at, None, "老版本扩展不传时间戳，解析不能失败");
        assert!(serde_json::from_str::<TakeRequest>("{").is_err());

        // 新版本扩展会带 started_at（浏览器里的创建时间，毫秒）
        let t3: TakeRequest =
            serde_json::from_str(r#"{"url":"https://a/b.zip","started_at":1760000000000}"#)
                .unwrap();
        assert_eq!(t3.started_at, Some(1_760_000_000_000));
    }

    #[test]
    fn json_escaping() {
        assert_eq!(json_str("a\"b\\c\nd"), "\"a\\\"b\\\\c\\nd\"");
    }
}
