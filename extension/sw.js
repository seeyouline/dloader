// 「下载器 · 浏览器接管」的 service worker。
//
// 干的事：你在浏览器里点下载 → 我们把这条下载拦下来，交给桌面版「下载器」去多连接下。
//
// 三条原则（都是 spike 实测踩出来的）：
//   1. **先交给应用、确认收下了，再去取消浏览器这条下载。** 顺序反了的话，应用万一没收下，
//      用户的文件就两头都没了。
//   2. **防自噬**：`byExtensionId` 在 onCreated 里是 null（连扩展自己发起的下载也是），
//      所以按**地址**自己记账，否则"我取消我自己的下载"。
//   3. **应用没开就什么都不做**，让浏览器照常下（不能因为我们的存在害用户下不了文件）。

const BRIDGE = "http://127.0.0.1:41817"; // 与 src-tauri/src/bridge.rs 的 PORT 必须一致
const PING_TTL_MS = 15000;

// 我们自己发起的下载（防自噬用）
const ownDownloads = new Set();

// ---- 只接管"从现在起"新点的下载 ----
//
// Chrome 重启 / 崩溃恢复时，会把没下完的下载**重新走一遍 onCreated**。那批历史记录的签名
// 多半早过期了，倒进应用就是"一堆任务 + 一堆报错"（2026-10-26 实测，用户被吓了一跳）。
// 所以这里卡一个时间闸门：早于扩展启动时刻的记录，一律不交。
const SINCE = Date.now();
// 1 秒内超过这么多条，判定为浏览器在回放历史，暂停接管一会儿（更稳的第二道）
const BURST_WINDOW_MS = 1000;
const BURST_MAX = 3;
const BURST_PAUSE_MS = 5000;
let recentTakes = [];
let pausedUntil = 0;
let skippedOld = 0;

function isHistorical(item) {
  if (item.state && item.state !== "in_progress") return true;
  const t = item.startTime ? Date.parse(item.startTime) : NaN;
  return Number.isFinite(t) && t < SINCE - 1000;
}

// ---- GitHub 直通通道：只把 GitHub 那几个域名导过去，其余流量 DIRECT ----
//
// 为什么必须带 `; DIRECT`：万一桌面程序没开着（或挂了），浏览器会**自动退回直连**，
// 不会因为装了我们这个扩展反而上不了 GitHub。这是安全网，别去掉。
const TUNNEL = "PROXY 127.0.0.1:41818";
const PAC = [
  "function FindProxyForURL(url, host) {",
  '  host = String(host).toLowerCase();',
  '  var isGithub = (host === "github.com" || host === "www.github.com" || host === "gist.github.com" || host === "api.github.com" ||',
  '                 host.slice(-11) === ".github.com" || host.slice(-22) === ".githubusercontent.com");',
  '  if (isGithub) { return "' + TUNNEL + '; DIRECT"; }',
  '  return "DIRECT";',
  "}",
].join("\n");

async function setGithubRoute(on) {
  try {
    if (on) {
      await chrome.proxy.settings.set({
        value: { mode: "pac_script", pacScript: { data: PAC } },
        scope: "regular",
      });
    } else {
      await chrome.proxy.settings.clear({ scope: "regular" });
    }
  } catch (e) {
    console.warn("[下载器] 设置 GitHub 通道失败：", e);
  }
}
// ---- 应用在不在？结果缓存一会儿，避免每次下载都先等一次探测 ----
let aliveUntil = 0;
let alive = false;

async function appAlive(force = false) {
  const now = Date.now();
  if (!force && now < aliveUntil) return alive;
  try {
    const ctrl = new AbortController();
    const timer = setTimeout(() => ctrl.abort(), 1200);
    const r = await fetch(BRIDGE + "/ping", { signal: ctrl.signal });
    clearTimeout(timer);
    alive = r.ok;
  } catch {
    alive = false;
  }
  aliveUntil = Date.now() + PING_TTL_MS;
  await refreshBadge();
  // 程序在跑就把 GitHub 通道接上，没跑就撤掉（PAC 里还有 "; DIRECT" 兜底）
  await setGithubRoute(alive);
  return alive;
}

// 工具栏图标上显示状态：● = 应用在线；○ = 没开（此时不接管，浏览器照常下）
async function refreshBadge() {
  try {
    await chrome.action.setBadgeText({ text: alive ? "●" : "" });
    await chrome.action.setBadgeBackgroundColor({ color: alive ? "#2e7d32" : "#9e9e9e" });
    await chrome.action.setTitle({
      title: alive
        ? "下载器：已连接，浏览器下载会自动接管"
        : "下载器：没检测到桌面程序在运行（浏览器会照常下载）",
    });
  } catch {
    /* 图标相关失败不影响接管 */
  }
}

/// 交给应用。返回 true = 应用收下了（这时才该取消浏览器那条下载）。
async function handoff(payload) {
  try {
    const r = await fetch(BRIDGE + "/take", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
    if (r.ok) return { ok: true };
    const text = await r.text().catch(() => "");
    return { ok: false, why: text || ("应用回了 " + r.status) };
  } catch (e) {
    alive = false;
    aliveUntil = 0;
    await refreshBadge();
    return { ok: false, why: String(e) };
  }
}

async function takeOver(item) {
  if (ownDownloads.has(item.url) || item.byExtensionId === chrome.runtime.id) {
    // 我们自己发起的（比如将来"应用让我下这个"），绝不能拦
    return;
  }
  if (isHistorical(item)) {
    skippedOld += 1;
    console.info(
      "[下载器] 跳过浏览器历史下载记录（本次已跳过 " + skippedOld + " 条）：",
      item.url
    );
    return;
  }
  const now = Date.now();
  if (now < pausedUntil) return; // 正在"暂停接管"窗口里
  recentTakes = recentTakes.filter((t) => now - t < BURST_WINDOW_MS);
  recentTakes.push(now);
  if (recentTakes.length > BURST_MAX) {
    pausedUntil = now + BURST_PAUSE_MS;
    console.warn("[下载器] 短时间内多条下载，疑似浏览器在恢复旧任务，暂停接管 5 秒");
    return;
  }
  if (!(await appAlive())) return; // 应用没开：什么都不做，别妨碍用户

  const res = await handoff({
    url: item.url,
    filename: item.filename || null,
    referrer: item.referrer || null,
    // 让应用也能自己判断"这条有多老"（应用侧是纵深防御，见 src-tauri/src/take.rs）
    started_at: item.startTime ? Date.parse(item.startTime) || null : null,
  });
  if (!res.ok) {
    // 应用没接下（比如它正在下别的），就**不动**这条下载，让浏览器正常下完
    console.warn("[下载器] 没能接管，交给浏览器继续：", res.why);
    return;
  }

  try {
    await chrome.downloads.cancel(item.id);
  } catch (e) {
    console.warn("[下载器] 取消浏览器那条下载失败：", e);
    return;
  }

  // 取消成功之后收拾现场：小的文件可能已经在取消前下完了，那就别删用户的文件
  try {
    const after = (await chrome.downloads.search({ id: item.id }))[0];
    if (after && after.state === "interrupted") {
      try {
        await chrome.downloads.removeFile(item.id); // 删掉半截文件，不留垃圾
      } catch {
        /* 文件可能还没建，忽略 */
      }
      await chrome.downloads.erase({ id: item.id }); // 列表里也不留"已取消"这一条
    }
  } catch (e) {
    console.warn("[下载器] 清理浏览器下载记录失败：", e);
  }
}

chrome.downloads.onCreated.addListener((item) => {
  takeOver(item);
});

// 兜底：在链接上右键 → 用下载器下载（不需要浏览器先开始下载）
chrome.runtime.onInstalled.addListener(() => {
  chrome.contextMenus.removeAll(() => {
    chrome.contextMenus.create({
      id: "dler-take-link",
      title: "用下载器下载这个链接",
      contexts: ["link"],
    });
  });
  appAlive(true);
});

chrome.contextMenus.onClicked.addListener(async (info) => {
  if (info.menuItemId !== "dler-take-link" || !info.linkUrl) return;
  if (!(await appAlive(true))) {
    await chrome.action.setBadgeText({ text: "!" });
    await chrome.action.setTitle({ title: "下载器：没检测到桌面程序在运行，先启动它再试" });
    return;
  }
  const res = await handoff({ url: info.linkUrl, referrer: info.pageUrl || null, filename: null });
  if (!res.ok) {
    await chrome.action.setBadgeText({ text: "!" });
    await chrome.action.setTitle({ title: "下载器没收下这个任务：" + (res.why || "") });
  }
});

chrome.runtime.onStartup.addListener(() => appAlive(true));
