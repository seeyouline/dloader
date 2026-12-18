// 免构建的前端：直接用 Tauri 注入的全局 API + Vue 的全局构建。
// 之所以不用打包器：这台机器上 pnpm 的链接阶段会静默死掉、vite 8（原生 rolldown）
// 会以 0xC0000409 崩溃。UI 只有一个窗口，不需要打包器。
const { createApp, ref, computed, onMounted, onUnmounted, nextTick, watch } = Vue;
const { invoke } = window.__TAURI__.core;
const { listen } = window.__TAURI__.event;

// 右侧事件面板的宽度约束。放**模块作用域**是刻意的：setup 一开始就要用它们恢复上次宽度，
// 而 setup 里的 const 在那时还处在暂时性死区（踩过：ReferenceError，界面直接白屏）。
const SIDE_MIN = 200;
const SIDE_DEFAULT = 320;
// 左侧至少留这么多，跟 .wrap 的 min-width 对齐
const MAIN_MIN = 430;

function loadSideW() {
  const n = Number(localStorage.getItem("dl-side-w"));
  return Number.isFinite(n) && n >= SIDE_MIN ? Math.min(n, 1600) : SIDE_DEFAULT;
}

// 曲线图的坐标标签要自己格式化（界面其它地方的格式化都由 Rust 侧给好字符串）
function humanBps(v) {
  let n = v;
  for (const u of ["B", "KB", "MB", "GB"]) {
    if (n < 1024) return (u === "B" ? n.toFixed(0) : n.toFixed(1)) + u;
    n /= 1024;
  }
  return n.toFixed(1) + "TB";
}

createApp({
  setup() {
    const url = ref("");
    const dir = ref("");
    const manualDir = ref(false);
    const directoryRules = ref([]);
    const rulesError = ref("");
    let directoryRequest = 0;
    async function previewDirectory() {
      const request = ++directoryRequest;
      if (manualDir.value) return;
      try {
        const chosen = await invoke("resolve_directory", { url: url.value || "https://example.invalid/", manual: null });
        if (request === directoryRequest && !manualDir.value) dir.value = chosen;
      } catch (_) {
        // 地址仍在输入时保持最近一次目录。
      }
    }
    watch([url, manualDir], previewDirectory);
    async function saveDirectoryRules() {
      rulesError.value = "";
      try {
        await invoke("save_directory_rules", { rules: directoryRules.value });
        const settings = await invoke("get_settings");
        directoryRules.value = settings.directoryRules || [];
        await previewDirectory();
        toast("保存目录规则已更新", "success");
      } catch (e) {
        rulesError.value = String(e);
      }
    }
    const proxy = ref("");
    const cookie = ref("");
    // 用户代理：默认"自动"。预设名交给 Rust 侧映射成具体串，避免同一串 UA 在两边各写一份。
    const uaPreset = ref("auto");
    const uaCustom = ref("");
    const UA_NOTES = {
      auto: "先试 Chrome，被拒就换 Firefox、再换 dloader —— 有些站点按版本号拉黑",
      chrome: "只用 Chrome 这一串",
      firefox: "只用 Firefox 这一串",
      dloader: "不伪装，自报身份（镜像站友好，少数站点只给浏览器 UA）",
    };
    const uaNote = computed(() => UA_NOTES[uaPreset.value] || "");
    // 送给后端的值：自动 = 空串，预设 = 预设名，自定义 = 用户自己那一串
    const uaParam = computed(() =>
      uaPreset.value === "auto" ? "" : uaPreset.value === "custom" ? uaCustom.value : uaPreset.value
    );
    const status = ref("就绪");
    const target = ref("");
    const prog = ref(null);
    const logs = ref([]);
    const busy = ref(false);
    /// 有续传存档时才显示「继续下载」（后端在 dl-done 里告诉我们）
    const batch = ref(false);
    const batchText = ref("");
    const adding = ref(false);
    const batchUrls = computed(() => [...new Set(batchText.value.split(/\r?\n/).map(s => s.trim()).filter(Boolean))]);
    // 多任务队列：任务列表 + 是否暂停（后端 dl-queue 事件同步过来）
    const jobs = ref([]);
    const paused = ref(false);
    const queueRecoveryNotice = ref("");
    const queueBackupWarning = ref("");
    // 设置面板 + 关窗行为（true = 收进托盘，false = 直接退出）
    const showSettings = ref(false);
    const settingsPanel = ref(null);
    let settingsTrigger;
    watch(showSettings, async (open) => {
      if (open) {
        settingsTrigger = document.activeElement;
        await nextTick();
        settingsPanel.value?.querySelector("button")?.focus();
      } else {
        settingsTrigger?.focus();
      }
    });
    function onSettingsKey(event) {
      if (event.key === "Escape") {
        showSettings.value = false;
        return;
      }
      if (event.key !== "Tab") return;
      const controls = [...settingsPanel.value.querySelectorAll("button:not(:disabled), input, select")];
      const first = controls[0];
      const last = controls.at(-1);
      if (event.shiftKey && document.activeElement === first) {
        event.preventDefault();
        last?.focus();
      } else if (!event.shiftKey && document.activeElement === last) {
        event.preventDefault();
        first?.focus();
      }
    }
    const closeToTray = ref(true);
    // 轻提示（右下角 toast）
    const toasts = ref([]);
    let toastSeq = 0;
    // 百分比数字滚动用的显示值
    const pct = ref(0);
    let pctRaf = 0;
    const reducedMotion = window.matchMedia("(prefers-reduced-motion: reduce)");
    const logBox = ref(null);
    const graph = ref(null);
    const graphWrap = ref(null);
    const cross = ref(null);
    /// 鼠标悬停时显示的"时间 + 速度"小浮窗
    const tip = ref({ show: false, x: 0, y: 0, text: "" });
    // 右侧"事件 / 日志"面板的宽度（px）。拖动分隔条改，存 localStorage，下次打开还是它。
    const sideW = ref(loadSideW());
    const dragging = ref(false);

    const lineBps = ref(0);
    const lineTesting = ref(false);
    const lineText = ref("宽带上限：未知");

    // 速度采样（画曲线用）。**保留全部点、不再抽稀** —— 曲线靠横向滚动条看历史，
    // 时间轴不再被压缩。只有极端长的下载（约 2.7 小时）才丢掉最早的一半，避免内存无限涨。
    const samples = ref([]); // { t: performance 秒, wall: Date.now(), v: B/s }
    let sampleGap = 0.5;
    let lastSample = 0;
    const MAX_SAMPLES = 20000;

    // 画布坐标 ↔ 采样点的换算表，每次重画时更新，鼠标悬停时用
    let geom = null;

    let unlisten = [];

    /// 「继续下载」要不要保留上一轮的日志（默认清空，续传时保留）
    let keepNextLogs = false;

    function addLog(s) {
      const t = new Date().toLocaleTimeString("zh-CN", { hour12: false });
      // 引擎把"报错详情"放在第二行：第一行给人看，第二行折进右边的 ▸ 里。
      // 这样事件区不会被一屏十几行的原始错误刷爆，想看细节随时点开。
      const nl = s.indexOf("\n");
      const short = nl >= 0 ? s.slice(0, nl) : s;
      const detail = nl >= 0 ? s.slice(nl + 1) : "";
      logs.value.push({ t, short, detail, open: false });
      if (logs.value.length > 500) logs.value.splice(0, logs.value.length - 500);
      nextTick(() => {
        if (logBox.value) logBox.value.scrollTop = logBox.value.scrollHeight;
      });
    }

    /// 悬停浮窗上的时间（墙上时钟）
    function clockOf(ms) {
      return new Date(ms).toLocaleTimeString("zh-CN", { hour12: false });
    }

    /// 轻提示：右下角滑入，3 秒自动消失
    function toast(text, kind = "info") {
      const id = ++toastSeq;
      toasts.value.push({ id, text, kind });
      setTimeout(() => {
        toasts.value = toasts.value.filter((t) => t.id !== id);
      }, 3200);
    }

    /// 百分比数字平滑滚动（避免 99.3 → 99.4 这种硬跳）
    function tweenPct(target) {
      cancelAnimationFrame(pctRaf);
      if (reducedMotion.matches) {
        pct.value = target;
        return;
      }
      const from = pct.value;
      const t0 = performance.now();
      const dur = 320;
      const tick = (now) => {
        const k = Math.min(1, (now - t0) / dur);
        const e = 1 - Math.pow(1 - k, 3);
        pct.value = from + (target - from) * e;
        if (k < 1) pctRaf = requestAnimationFrame(tick);
      };
      pctRaf = requestAnimationFrame(tick);
    }

    watch(
      () => (prog.value ? prog.value.ratio * 100 : 0),
      (to) => tweenPct(to)
    );

    const linePercent = computed(() => {
      const sp = prog.value && prog.value.speedBps;
      if (!lineBps.value || !sp) return null;
      return Math.min((sp / lineBps.value) * 100, 100).toFixed(0);
    });

    function addSample(speed) {
      const now = performance.now() / 1000;
      if (now - lastSample < sampleGap) return;
      lastSample = now;
      samples.value.push({ t: now, wall: Date.now(), v: speed });
      if (samples.value.length > MAX_SAMPLES) {
        samples.value = samples.value.slice(Math.floor(MAX_SAMPLES / 2));
        geom = null;
      }
      drawGraph();
    }

    // 曲线是唯一没法自动化验证的部分（画到 canvas 上，截图看不出对错），
    // 所以给它兜一层：真出错了要在日志里说出来，而不是让曲线悄悄消失。
    let graphErrLogged = false;

    function drawGraph() {
      try {
        drawGraphInner();
      } catch (e) {
        if (!graphErrLogged) {
          graphErrLogged = true;
          addLog("⚠ 速度曲线绘制失败（不影响下载）：" + e);
        }
      }
    }

    function drawGraphInner() {
      const c = graph.value;
      const wrap = graphWrap.value;
      if (!c) return;
      const dpr = window.devicePixelRatio || 1;
      const s = samples.value;
      const h = c.clientHeight || 140;
      const avail = (wrap && wrap.clientWidth) || 600;
      // 整段历史压缩铺满一屏：画布宽度 = 可视宽度，不横向滚动。
      // （试过"按时间增长 + 横向滚动"，画布会把左栏撑宽、把右边事件区挤扁 —— 不要了。）
      const plotW = Math.max(60, Math.round(avail - 2));
      const span = s.length > 1 ? s[s.length - 1].t - s[0].t : 0;

      if (c.style.width !== plotW + "px") c.style.width = plotW + "px";
      if (c.width !== Math.round(plotW * dpr) || c.height !== Math.round(h * dpr)) {
        c.width = Math.round(plotW * dpr);
        c.height = Math.round(h * dpr);
      }
      const g = c.getContext("2d");
      g.setTransform(dpr, 0, 0, dpr, 0, 0);
      g.clearRect(0, 0, plotW, h);

      // 十字线覆盖层跟主画布一样大
      const cv = cross.value;
      if (cv) {
        if (cv.width !== c.width || cv.height !== c.height) {
          cv.width = c.width;
          cv.height = c.height;
        }
        cv.style.width = plotW + "px";
        cv.style.height = h + "px";
      }

      if (s.length < 2) {
        geom = null;
        return;
      }

      const sx = 0;
      const vw = plotW;

      const t0 = s[0].t;
      const xOf = (i) => 2 + (s[i].t - t0) * ((plotW - 4) / Math.max(span, 1e-6));
      let peak = 0;
      for (const p of s) if (p.v > peak) peak = p.v;
      const base = (prog.value && prog.value.baseBps) || 0;
      // 顶部留余量：既给线留位置，也给左上角的文字留位置
      const top = Math.max(peak, base, 1) * 1.28;
      const yOf = (v) => h - (v / top) * (h - 10) - 5;
      geom = { plotW, h, span, t0, xOf, yOf, s };

      // 面积
      g.beginPath();
      s.forEach((p, i) => (i ? g.lineTo(xOf(i), yOf(p.v)) : g.moveTo(xOf(i), yOf(p.v))));
      g.lineTo(plotW, h);
      g.lineTo(0, h);
      g.closePath();
      const area = g.createLinearGradient(0, 0, 0, h);
      area.addColorStop(0, "rgba(106, 176, 255, 0.35)");
      area.addColorStop(1, "rgba(106, 176, 255, 0.02)");
      g.fillStyle = area;
      g.fill();

      // 折线
      g.beginPath();
      s.forEach((p, i) => (i ? g.lineTo(xOf(i), yOf(p.v)) : g.moveTo(xOf(i), yOf(p.v))));
      g.strokeStyle = "#83beff";
      g.lineWidth = 2;
      g.stroke();

      g.font = "11px 'Microsoft YaHei UI'";
      g.textAlign = "left";
      // 文字跟着横向滚动"贴"在可视区左边，滚到哪都看得见
      // 橙色虚线 = 单连接原速度（不加你能拿到多少）
      if (base > 0) {
        g.save();
        g.strokeStyle = "#efb576";
        g.lineWidth = 1;
        g.setLineDash([5, 4]);
        g.beginPath();
        g.moveTo(0, yOf(base));
        g.lineTo(plotW, yOf(base));
        g.stroke();
        g.restore();
        g.fillStyle = "#efb576";
        g.fillText("原速度 " + humanBps(base) + "/s", sx + 6, Math.max(yOf(base) - 4, 11));
      }
      // 绿色实线 = 峰值；倍数就是这两条线的比值，所以图上和文字永远对得上
      g.strokeStyle = "#73dabb";
      g.lineWidth = 1;
      g.beginPath();
      g.moveTo(0, yOf(peak));
      g.lineTo(plotW, yOf(peak));
      g.stroke();
      g.fillStyle = "#73dabb";
      g.fillText("峰值 " + humanBps(peak) + "/s", sx + 6, Math.min(yOf(peak) + 12, h - 4));

      if (base > 0) {
        g.fillStyle = "#83beff";
        g.font = "bold 13px 'Microsoft YaHei UI'";
        g.textAlign = "right";
        g.fillText("峰值 " + (peak / base).toFixed(1) + "×", sx + vw - 8, 16);
        g.textAlign = "left";
      }
    }

    // ---------------- 曲线上的十字线：鼠标位置 → 最近的采样点 ----------------
    function onHover(e) {
      const g = geom;
      const c = graph.value;
      const cv = cross.value;
      if (!g || !c || !cv || g.s.length < 2) return;
      const rect = c.getBoundingClientRect();
      const x = e.clientX - rect.left;
      const t = g.t0 + (x - 2) * (g.span / Math.max(g.plotW - 4, 1));
      let idx = 0;
      let best = Infinity;
      for (let i = 0; i < g.s.length; i++) {
        const d = Math.abs(g.s[i].t - t);
        if (d < best) {
          best = d;
          idx = i;
        }
      }
      const p = g.s[idx];
      const px = g.xOf(idx);
      const py = g.yOf(p.v);

      const dpr = window.devicePixelRatio || 1;
      const cg = cv.getContext("2d");
      cg.setTransform(dpr, 0, 0, dpr, 0, 0);
      cg.clearRect(0, 0, g.plotW, g.h);
      cg.strokeStyle = "rgba(232,234,237,0.45)";
      cg.lineWidth = 1;
      cg.setLineDash([3, 3]);
      cg.beginPath();
      cg.moveTo(px, 0);
      cg.lineTo(px, g.h);
      cg.stroke();
      cg.beginPath();
      cg.moveTo(0, py);
      cg.lineTo(g.plotW, py);
      cg.stroke();
      cg.setLineDash([]);
      cg.fillStyle = "#83beff";
      cg.beginPath();
      cg.arc(px, py, 3, 0, Math.PI * 2);
      cg.fill();

      const tx = Math.min(Math.max(px + 10, 4), Math.max(g.plotW - 190, 4));
      tip.value = { show: true, x: tx, y: 8, text: `${clockOf(p.wall)}   ${humanBps(p.v)}/s` };
    }

    function onHoverEnd() {
      tip.value = { show: false, x: 0, y: 0, text: "" };
      const g = geom;
      const cv = cross.value;
      if (!g || !cv) return;
      const cg = cv.getContext("2d");
      cg.setTransform(1, 0, 0, 1, 0, 0);
      cg.clearRect(0, 0, cv.width, cv.height);
    }

    /// 把当前输入加进队列（多任务）。
    ///
    /// 不再"有任务就拒绝"：后端会把任务排进队列，空闲时自动开始；
    /// 界面也不在这里清空进度区 —— 真正开始下载时后端会发 dl-started。
    async function start() {
      if (adding.value || lineTesting.value) return;
      const urls = batch.value ? batchUrls.value : [url.value.trim()];
      if (!urls.length || !urls[0]) return toast("请填写下载地址", "info");
      const options = { dir: dir.value, manualDir: manualDir.value, proxy: proxy.value, ua: uaParam.value };
      const failed = [];
      adding.value = true;
      try {
        for (const link of urls) {
          try {
            await invoke("enqueue", { ...options, url: link, cookie: batch.value ? "" : cookie.value });
          } catch (e) {
            failed.push(link);
            addLog("✗ 加入队列失败 " + e);
          }
        }
        if (batch.value) batchText.value = failed.join("\n");
        const count = urls.length - failed.length;
        if (count) {
          filter.value = "all";
          query.value = "";
          if (!failed.length) batch.value = false;
        }
        const msg = `已加入 ${count} 项` + (failed.length ? `，失败 ${failed.length} 项` : paused.value ? "（等待队列继续）" : "");
        if (!busy.value) status.value = msg;
        toast(msg, failed.length ? "error" : "info");
      } finally {
        adding.value = false;
      }
    }

    async function cancel() {
      // 立刻给反馈：真正停稳要等后台线程从 socket 上退出来（最长 30 秒），
      // 在那之前界面不能像"点了没反应"。
      status.value = "正在取消…";
      try {
        await invoke("cancel_download", { delete: false });
        addLog("! 已请求取消（保留已下载的部分）");
      } catch (e) {
        status.value = "取消失败";
        addLog("✗ " + e);
      }
    }

    /// 取消 + 删掉已经下好的部分（当作没下过）。
    /// 真正的删除在后台线程收尾时做 —— Windows 上文件被引擎占着的时候删不掉。
    async function cancelAndDelete() {
      if (!window.confirm("取消当前下载，并删除本次新建的临时文件？已有文件和以前的续传文件会保留。")) return;
      status.value = "正在取消…";
      try {
        await invoke("cancel_download", { delete: true });
        addLog("! 已请求取消，停稳后会删掉已下载的部分");
      } catch (e) {
        status.value = "取消失败";
        addLog("✗ " + e);
      }
    }

    // ---------------------------------------------------------------- 多任务队列
    const filter = ref("all");
    const expanded = ref(false);
    const query = ref("");
    const tabs = computed(() => [
      ["all", "全部"], ["running", "下载中"], ["pending", "等待"],
      ["done", "完成"], ["failed", "失败"], ["cancelled", "取消"]
    ].map(([id, label]) => ({
      id, label, count: id === "all" ? jobs.value.length : jobs.value.filter(j => j.state === id).length
    })));
    const hasFinished = computed(() => jobs.value.some(j => j.state === "done"));
    const priority = { running: 0, pending: 1 };
    const visibleJobs = computed(() => {
      const key = query.value.trim().toLowerCase();
      return jobs.value
        .filter(j => (filter.value === "all" || filter.value === j.state)
          && (!key || [j.name, j.dir, j.outputPath].some(s => s?.toLowerCase().includes(key))))
        .sort((a,b) => (priority[a.state] ?? 2) - (priority[b.state] ?? 2));
    });

    function stateText(s) {
      return (
        { pending: "排队中", running: "下载中", done: "完成", failed: "失败", cancelled: "已取消" }[s] ||
        s
      );
    }

    async function togglePause() {
      try {
        const next = !paused.value;
        await invoke("set_queue_paused", { paused: next });
        paused.value = next;
      } catch (e) {
        addLog("✗ " + e);
      }
    }

    async function clearFinished() {
      if (!window.confirm("清除所有已完成的下载记录？已下载的文件会保留。")) return;
      try {
        await invoke("clear_finished");
        toast("已清空完成的任务", "info");
      } catch (e) {
        addLog("✗ " + e);
      }
    }

    async function cancelJob(id) {
      try {
        await invoke("cancel_job", { id, delete: false });
      } catch (e) {
        addLog("✗ " + e);
      }
    }

    async function removeJob(id) {
      if (!window.confirm("移除这条下载记录？文件和续传数据会保留。")) return;
      try {
        await invoke("remove_job", { id });
      } catch (e) {
        addLog("✗ " + e);
      }
    }

    function historyInfo(job) {
      const parts = [];
      if (job.fileSize != null) parts.push(humanBps(job.fileSize));
      const time = job.finishedAt || job.startedAt || job.createdAt;
      if (time) parts.push(new Date(time).toLocaleString("zh-CN", { hour12: false }));
      if (job.fileAvailable === false) parts.push("文件已不在原位置");
      if (job.state === "done" && !job.outputPath) parts.push("旧记录未保存实际路径");
      return parts.join(" · ");
    }

    function historyTimes(job) {
      return [["添加", job.createdAt], ["开始", job.startedAt], ["结束", job.finishedAt]]
        .filter(([,time]) => time).map(([label,time]) => label + " " + new Date(time).toLocaleString("zh-CN", {hour12:false})).join("\n");
    }

    async function refreshHistory() {
      try {
        const result = await invoke("list_jobs");
        jobs.value = result.jobs || [];
      } catch (e) {
        addLog("刷新下载记录失败 " + e);
      }
    }

    async function openHistory(job, folder) {
      try {
        await invoke("open_history_file", { id: job.id, folder });
      } catch (e) {
        toast(String(e), "error");
      }
      await refreshHistory();
    }

    /// 插队：把**排队中**的任务挪到队首（下一个就跑，不打断正在下载的）
    async function promoteJob(id) {
      try {
        await invoke("promote_job", { id });
        toast("已插到队首", "info");
      } catch (e) {
        addLog("✗ " + e);
      }
    }

    /// 用这条任务**自己的**链接和目录重新入队（后端会带着它原来的代理/Cookie/UA）
    async function retryJob(j) {
      try {
        await invoke("retry_job", { id: j.id });
        query.value = "";
        filter.value = "all";
        toast(paused.value ? "已重新排队，队列暂停中" : "已重新排队", "info");
      } catch (e) {
        addLog("✗ " + e);
      }
    }

    /// 关窗行为：true = 收进托盘，false = 直接退出（后端持久化到 settings.json）
      async function saveCloseBehavior() {
        try {
          await invoke("set_close_to_tray", { enabled: closeToTray.value });
          toast("设置已保存", "success");
          addLog(
          closeToTray.value
            ? "设置：叉掉窗口后收进托盘，后台继续待命"
            : "设置：叉掉窗口将直接退出程序"
        );
      } catch (e) {
        addLog("✗ 保存设置失败：" + e);
      }
    }

    /// 问一次"现在 GitHub 通不通"：探一遍官方地址，结果打在日志里
    async function checkGithub() {
      try {
        const report = await invoke("check_github_route");
        addLog(report);
      } catch (e) {
        addLog("✗ 通道检测失败：" + e);
      }
    }

    async function browse() {
      try {
        const picked = await invoke("pick_folder", { current: dir.value });
        if (picked) {
          manualDir.value = true;
          dir.value = picked;
        }
      } catch (e) {
        addLog("✗ 选择目录失败：" + e);
      }
    }

    /// 一键粘贴：读系统剪贴板，填进指定输入框（url / dir）
    async function pasteInto(which) {
      try {
        const text = await invoke("read_clipboard");
        const v = (text || "").trim();
        if (!v) {
          toast("剪贴板里没有文本", "info");
          return;
        }
        if (which === "url") {
          url.value = v;
          toast("已粘贴链接", "success");
        } else {
          manualDir.value = true;
          dir.value = v;
          toast("已粘贴路径", "success");
        }
      } catch (e) {
        toast("读剪贴板失败，请手动粘贴", "error");
        addLog("✗ " + e);
      }
    }

    async function testLine() {
      try {
        await invoke("test_line", { proxy: proxy.value });
        lineTesting.value = true;
        lineText.value = "测速中…";
      } catch (e) {
        addLog("✗ " + e);
      }
    }

    async function openFolder() {
      if (!target.value) return;
      try {
        await invoke("reveal_in_folder", { path: target.value });
      } catch (e) {
        addLog("✗ 打不开文件夹：" + e);
      }
    }

    function onResize() {
      // 窗口被拖窄时，右侧面板要跟着收，否则左边会被压破 MAIN_MIN
      const max = sideMax();
      if (sideW.value > max) sideW.value = max;
      drawGraph();
    }

    // ---------------------------------------------------------------- 左右分栏
    /// 面板宽度的上限：左边至少留 MAIN_MIN，再留分隔条
    function sideMax() {
      return Math.max(SIDE_MIN + 40, window.innerWidth - (MAIN_MIN + 6));
    }
    /** 拖动时不用每像素重画曲线，攒到下一帧画一次就够 */
    let drawRaf = 0;
    function scheduleDraw() {
      if (drawRaf) return;
      drawRaf = requestAnimationFrame(() => {
        drawRaf = 0;
        drawGraph();
      });
    }

    function startDrag(e) {
      if (e.button !== 0) return;
      e.preventDefault();
      dragging.value = true;
      const startX = e.clientX;
      const startW = sideW.value;
      const move = (ev) => {
        // 面板在右侧：往左拖 = 变宽
        const w = startW - (ev.clientX - startX);
        sideW.value = Math.round(Math.min(sideMax(), Math.max(SIDE_MIN, w)));
        scheduleDraw();
      };
      const up = () => {
        dragging.value = false;
        window.removeEventListener("pointermove", move);
        window.removeEventListener("pointerup", up);
        localStorage.setItem("dl-side-w", String(sideW.value));
        scheduleDraw();
      };
      window.addEventListener("pointermove", move);
      window.addEventListener("pointerup", up);
    }
    function resetSide() {
      sideW.value = Math.min(SIDE_DEFAULT, sideMax());
      localStorage.setItem("dl-side-w", String(sideW.value));
      scheduleDraw();
    }
    function clearLogs() {
      logs.value = [];
    }

    onMounted(async () => {
      window.addEventListener("focus", refreshHistory);
      // 点击涟漪：委托到 document，所有按钮共用一个监听
      // 上次把侧栏拖得很宽、这次窗口更窄时，先收到能放下的宽度，避免顶出窗口
      sideW.value = Math.min(sideW.value, sideMax());
      try {
        const el = document.getElementById("app-ver");
        if (el) el.textContent = "v" + (await invoke("app_version"));
      } catch (e) {
        addLog("✗ 读版本号失败（不影响下载）：" + e);
      }

      try {
        dir.value = await invoke("default_dir");
      } catch (e) {
        addLog("✗ 取默认目录失败：" + e);
      }

      try {
        const s = await invoke("get_settings");
        closeToTray.value = !!s.closeToTray;
        directoryRules.value = s.directoryRules || [];
        await previewDirectory();
      } catch (e) {
        // 旧后端没有设置命令时保持默认（收进托盘）
      }

      unlisten.push(await listen("dl-log", (e) => addLog(e.payload)));
      // 多任务队列的实时快照（后端在入队/状态变化时推过来）
      unlisten.push(
        await listen("dl-queue", (e) => {
          const p = e.payload || {};
          jobs.value = p.jobs || [];
          paused.value = !!p.paused;
          queueRecoveryNotice.value = p.recoveryNotice || "";
          queueBackupWarning.value = p.backupWarning || "";
        })
      );
        try {
          const p = await invoke("list_jobs");
          jobs.value = p.jobs || [];
          paused.value = !!p.paused;
          queueRecoveryNotice.value = p.recoveryNotice || "";
          queueBackupWarning.value = p.backupWarning || "";
          if (jobs.value.length > 0) {
            addLog(`已从上次的队列恢复 ${jobs.value.length} 条任务`);
          }
        } catch (e) {
        // 旧后端没有队列命令时，不影响其它功能
      }
      // 任务开始了（不管是这里点的「开始下载」，还是浏览器接管进来的）：
      // 界面必须切到「忙碌」态，否则取消键是灰的、进度区不刷新。
      unlisten.push(
        await listen("dl-started", () => {
          busy.value = true;
          status.value = "正在连接…";
          prog.value = null;
          target.value = "";
          samples.value = [];
          drawGraph();
        })
      );
      unlisten.push(
        await listen("dl-resolved", (e) => {
          target.value = e.payload;
          addLog("保存到 " + e.payload);
        })
      );
      unlisten.push(
        await listen("dl-progress", (e) => {
          prog.value = e.payload;
          const p = e.payload;
          const left = Math.max(0, (p.total || 0) - (p.done || 0));
          // 尾段别只写"下载中"：说清楚还剩多少，免得看着 99.9% 以为卡死
          if (left > 0 && p.ratio >= 0.99) {
            const leftText =
              left >= 1048576
                ? `${(left / 1048576).toFixed(1)} MB`
                : `${Math.max(1, Math.round(left / 1024))} KB`;
            status.value = `正在收尾（剩 ${leftText}）`;
          } else {
            status.value = "下载中";
          }
          addSample(e.payload.speedBps);
        })
      );
      unlisten.push(
        await listen("dl-done", (e) => {
          busy.value = false;
          const p = e.payload || {};
            if (p.ok) {
              status.value = "完成";
              addLog("✓ 完成");
              toast("下载完成", "success");
            } else if (p.cancelled) {
            status.value = "已取消";
            addLog("已取消");
            // 「取消」= 保留已下载的部分（这是主线功能），所以可以接着下
            // "取消并删除"真的删掉了：进度卡必须清空，
            // 否则屏幕上还写着"已下载 31.6MB"，其实文件已经没了 —— 那是在骗人。
            if (p.deleted) {
              prog.value = null;
              target.value = "";
              samples.value = [];
              drawGraph();
            }
            } else {
              status.value = p.resumable ? "已中止（可继续）" : "失败";
              addLog("✗ " + (p.message || "结束"));
              toast("下载失败，详情看日志", "error");
            }
        })
      );
      unlisten.push(
        await listen("dl-linetick", (e) => {
          lineTesting.value = true;
          lineText.value = `测速中… 已拉 ${e.payload.downloadedText}  ${e.payload.currentText}`;
        })
      );
      unlisten.push(
        await listen("dl-line", (e) => {
          lineTesting.value = false;
          const p = e.payload || {};
          if (p.bps) {
            lineBps.value = p.bps;
            lineText.value = `宽带上限 ≈ ${p.bpsText}（${p.mbps.toFixed(0)} Mbps）`;
          } else {
            lineBps.value = 0;
            lineText.value = "宽带上限：测速失败";
          }
        })
      );

      window.addEventListener("resize", onResize);
      nextTick(drawGraph);
    });

    onUnmounted(() => {
      window.removeEventListener("focus", refreshHistory);
      unlisten.forEach((f) => f && f());
      window.removeEventListener("resize", onResize);
      if (drawRaf) cancelAnimationFrame(drawRaf);
    });

    return {
      url,
      dir,
      manualDir, directoryRules, rulesError, saveDirectoryRules, previewDirectory,
      proxy,
      cookie,
      uaPreset,
      uaCustom,
      uaNote,
      status,
      target,
      prog,
      logs,
      busy,
      jobs,
      historyInfo, historyTimes, refreshHistory, openHistory,
      paused,
      queueRecoveryNotice,
      queueBackupWarning,
      toasts,
      pct,
      showSettings, settingsPanel, onSettingsKey, samples,
      closeToTray,
      saveCloseBehavior,
      hasFinished,
      stateText,
      togglePause,
      clearFinished,
      cancelJob,
      removeJob,
      promoteJob,
      retryJob,
      logBox,
      graph,
      graphWrap,
      cross,
      tip,
      onHover,
      onHoverEnd,
      sideW,
      dragging,
      startDrag,
      resetSide,
      clearLogs,
      lineText,
      lineTesting,
      linePercent,
      start,
      batch, batchText, batchUrls, adding,
      filter, query, tabs, visibleJobs, expanded,
      checkGithub,
      cancel,
      cancelAndDelete,
      browse,
      pasteInto,
      testLine,
      openFolder,
    };
  },
}).mount("#app");
