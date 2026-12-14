(() => {
  // 可直接在此填入 Cloud Run 地址，留空则可在网页右上角「设置」中填写
  const DEFAULT_API_URL = "";
  const STORAGE_KEY = "gcp_monitor_settings_v1";
  const CACHE_PREFIX = "gcp_monitor_cache_v1_";
  const DISMISSED_WARNINGS_KEY = "gcp_monitor_dismissed_warnings_v1";

  const state = {
    settings: loadSettings(),
    month: getCurrentMonth(),
    data: null,
    activeTab: "overview",
    freeTierGroup: "全部",
    deferredPrompt: null,
    sessionDismissedWarnings: new Set(),
    persistedDismissedWarnings: loadDismissedWarnings(),
    visibleWarnings: [],
  };

  let currentAbortController = null;
  let latestRequestSeq = 0;
  let lastFocusedEl = null;

  function getCurrentMonth() {
    const d = new Date();
    return `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, "0")}`;
  }

  function loadSettings() {
    try {
      const raw = localStorage.getItem(STORAGE_KEY);
      if (raw) {
        return {
          apiBaseUrl: DEFAULT_API_URL,
          apiKey: "",
          demoMode: false,
          theme: "dark",
          ...JSON.parse(raw),
        };
      }
    } catch (_) {}
    return { apiBaseUrl: DEFAULT_API_URL, apiKey: "", demoMode: false, theme: "dark" };
  }

  function saveSettings(next) {
    state.settings = { ...state.settings, ...next };
    localStorage.setItem(STORAGE_KEY, JSON.stringify(state.settings));
    applyTheme(state.settings.theme);
  }

  function getCacheKey(month) {
    const scope = (state.settings.apiBaseUrl || "").trim().replace(/\/+$/, "") || "same-origin";
    return `${CACHE_PREFIX}${scope}_${month}`;
  }

  function loadCachedOverview(month) {
    try {
      const raw = localStorage.getItem(getCacheKey(month));
      return raw ? JSON.parse(raw) : null;
    } catch (_) {
      return null;
    }
  }

  function saveCachedOverview(month, data) {
    try {
      localStorage.setItem(getCacheKey(month), JSON.stringify(data));
    } catch (_) {}
  }

  function loadDismissedWarnings() {
    try {
      const raw = localStorage.getItem(DISMISSED_WARNINGS_KEY);
      const arr = raw ? JSON.parse(raw) : [];
      return Array.isArray(arr) ? arr.filter((x) => typeof x === "string") : [];
    } catch (_) {
      return [];
    }
  }

  function saveDismissedWarnings() {
    try {
      const capped = state.persistedDismissedWarnings.slice(-30);
      state.persistedDismissedWarnings = capped;
      localStorage.setItem(DISMISSED_WARNINGS_KEY, JSON.stringify(capped));
    } catch (_) {}
  }

  function isWarningDismissed(text) {
    return state.sessionDismissedWarnings.has(text) || state.persistedDismissedWarnings.includes(text);
  }

  function dismissWarning(text) {
    if (!text) return;
    state.sessionDismissedWarnings.add(text);
    if (!/无法连接|刷新失败|API Key/i.test(text) && !state.persistedDismissedWarnings.includes(text)) {
      state.persistedDismissedWarnings.push(text);
      saveDismissedWarnings();
    }
  }

  function applyTheme(theme) {
    document.documentElement.setAttribute("data-theme", theme === "light" ? "light" : "dark");
    const metaTheme = document.querySelector('meta[name="theme-color"]');
    if (metaTheme) metaTheme.setAttribute("content", theme === "light" ? "#f1f5f9" : "#0b1120");
  }

  function fmtMoney(val, currency = "USD") {
    const num = Number(val || 0);
    const sign = num < 0 ? "-" : "";
    const abs = Math.abs(num).toFixed(2);
    const sym = currency === "USD" ? "$" : currency === "CNY" ? "¥" : `${currency} `;
    return `${sign}${sym}${abs}`;
  }

  function fmtNum(val) {
    const n = Number(val || 0);
    if (Math.abs(n) >= 1_000_000) return `${(n / 1_000_000).toFixed(2)}M`;
    if (Math.abs(n) >= 10_000) return n.toLocaleString("zh-CN", { maximumFractionDigits: 1 });
    return n.toLocaleString("zh-CN", { maximumFractionDigits: 2 });
  }

  function formatRelativeAgo(isoStr) {
    if (!isoStr) return "";
    const ts = Date.parse(isoStr);
    if (Number.isNaN(ts)) return "";
    const diffSec = Math.max(0, Math.floor((Date.now() - ts) / 1000));
    if (diffSec < 60) return "刚刚";
    const rtf =
      typeof Intl !== "undefined" && typeof Intl.RelativeTimeFormat === "function"
        ? new Intl.RelativeTimeFormat("zh-CN", { numeric: "always" })
        : null;
    const fmtUnit = (n, unit, zhUnit) => (rtf ? rtf.format(-n, unit) : `${n}${zhUnit}前`);
    if (diffSec < 3600) return fmtUnit(Math.floor(diffSec / 60), "minute", "分钟");
    if (diffSec < 86400) return fmtUnit(Math.floor(diffSec / 3600), "hour", "小时");
    return fmtUnit(Math.floor(diffSec / 86400), "day", "天");
  }

  function formatExactTime(isoStr) {
    if (!isoStr) return "";
    const ts = Date.parse(isoStr);
    if (Number.isNaN(ts)) return "";
    return new Date(ts).toLocaleString("zh-CN");
  }

  function setSourceTag(elId, text, variant) {
    const el = document.getElementById(elId);
    if (!el) return;
    if (!text) {
      el.textContent = "";
      el.className = "src-tag hidden";
      return;
    }
    el.textContent = text;
    el.className = `src-tag ${variant}`;
  }

  function buildApiUrl(path) {
    const base = (state.settings.apiBaseUrl || "").trim().replace(/\/+$/, "");
    return base ? `${base}${path}` : `.${path}`;
  }

  function buildHeaders() {
    const headers = { Accept: "application/json" };
    if (state.settings.apiKey) {
      headers["X-API-Key"] = state.settings.apiKey;
    }
    return headers;
  }

  function buildLocalFallbackDemo(month) {
    const [y, m] = month.split("-").map(Number);
    const daysInMonth = new Date(y, m, 0).getDate();
    const now = new Date();
    const elapsed = y === now.getFullYear() && m === now.getMonth() + 1 ? Math.max(1, now.getDate()) : daysInMonth;
    const scale = elapsed / daysInMonth;

    const daily = [];
    let grossSum = 0;
    let freeSum = 0;
    let promoSum = 0;
    let sudSum = 0;

    for (let d = 1; d <= elapsed; d++) {
      const wave = 1 + 0.16 * (((d * 7) % 5) - 2) / 2;
      const g = +(1.75 * wave).toFixed(2);
      const fc = +(-Math.min(g * 0.4, 0.7)).toFixed(2);
      const pc = +(-Math.min((g + fc) * 0.45, 0.5)).toFixed(2);
      const sc = d % 3 === 0 ? -0.08 : -0.04;
      const c = +(fc + pc + sc).toFixed(2);
      const n = +Math.max(0, g + c).toFixed(2);
      grossSum += g;
      freeSum += fc;
      promoSum += pc;
      sudSum += sc;
      const ceGross = +(g * 0.45).toFixed(2);
      const ceCred = +(c * 0.42).toFixed(2);
      const netGross = +(g * 0.25).toFixed(2);
      const netCred = +(c * 0.20).toFixed(2);
      const crGross = +(g - ceGross - netGross).toFixed(2);
      const crCred = +(c - ceCred - netCred).toFixed(2);
      daily.push({
        date: `${y}-${String(m).padStart(2, "0")}-${String(d).padStart(2, "0")}`,
        gross: g,
        credits: c,
        net: n,
        details: [
          {
            service: "Compute Engine",
            sku: "Spot Preemptible E2 Core (Singapore)",
            usage: 16,
            unit: "vCPU-h",
            gross: ceGross,
            credits: ceCred,
            net: +Math.max(0, ceGross + ceCred).toFixed(2),
          },
          {
            service: "Networking",
            sku: "External IP Charge on Standard VM",
            usage: 24,
            unit: "h",
            gross: netGross,
            credits: netCred,
            net: +Math.max(0, netGross + netCred).toFixed(2),
          },
          {
            service: "Cloud Run",
            sku: "Cloud Run CPU Allocation",
            usage: 2400,
            unit: "vCPU-s",
            gross: crGross,
            credits: crCred,
            net: +Math.max(0, crGross + crCred).toFixed(2),
          },
        ],
      });
    }

    const totalCredits = +(freeSum + promoSum + sudSum).toFixed(2);
    const totalGross = +grossSum.toFixed(2);
    const totalNet = +Math.max(0, totalGross + totalCredits).toFixed(2);

    const ft = (key, name, group, used, limit, unit, note, source = "bigquery") => {
      const pct = +((used / limit) * 100).toFixed(1);
      return {
        key, name, group, used, limit, unit, percent: pct,
        status: pct >= 100 ? "exceeded" : pct >= 80 ? "warning" : "ok",
        note, source,
      };
    };

    return {
      meta: {
        project_id: "local-preview",
        billing_period: month,
        currency: "USD",
        data_source: "demo",
        bigquery_configured: true,
        bq_last_updated: new Date(now.getTime() - 2 * 3600 * 1000).toISOString(),
        cr_specs_exact: true,
        is_current_month: y === now.getFullYear() && m === now.getMonth() + 1,
        last_updated: now.toISOString(),
        warnings: [
          "当前显示前端内置演示数据。点击右上角「设置」填入你的 Cloud Run 函数地址与 API Key 即可连接真实 GCP 数据。",
        ],
      },
      summary: {
        gross_cost: totalGross,
        credits_total: totalCredits,
        net_cost: totalNet,
        credits_breakdown: {
          free_tier: +freeSum.toFixed(2),
          promotion: +promoSum.toFixed(2),
          sustained_use: +sudSum.toFixed(2),
          committed_use: 0,
          other: 0,
        },
        days_elapsed: elapsed,
        days_in_month: daysInMonth,
        projected_net: +((totalNet / elapsed) * daysInMonth).toFixed(2),
      },
      daily_trend: daily,
      services: [
        {
          service: "Compute Engine",
          category: "compute",
          gross: +(totalGross * 0.45).toFixed(2),
          credits: +(totalCredits * 0.42).toFixed(2),
          net: +Math.max(0, totalGross * 0.45 + totalCredits * 0.42).toFixed(2),
          usage_summary: `${elapsed * 24} 实例小时 · e2-micro / Spot`,
          skus: [
            { sku: "E2 Instance Core (e2-micro Always Free)", usage: elapsed * 24, unit: "h", gross: +(totalGross * 0.22).toFixed(2), credits: +(-totalGross * 0.22).toFixed(2), net: 0 },
            { sku: "Spot Preemptible E2 Core (Singapore)", usage: +(elapsed * 16).toFixed(1), unit: "vCPU-h", gross: +(totalGross * 0.15).toFixed(2), credits: +(totalCredits * 0.12).toFixed(2), net: +Math.max(0, totalGross * 0.15 + totalCredits * 0.12).toFixed(2) },
            { sku: "Storage PD Capacity", usage: +(30 * scale).toFixed(1), unit: "GiB-mo", gross: +(totalGross * 0.08).toFixed(2), credits: +(-totalGross * 0.08).toFixed(2), net: 0 },
          ],
        },
        {
          service: "Networking",
          category: "network",
          gross: +(totalGross * 0.25).toFixed(2),
          credits: +(totalCredits * 0.18).toFixed(2),
          net: +Math.max(0, totalGross * 0.25 + totalCredits * 0.18).toFixed(2),
          usage_summary: `标准层级出站 ${(18.2 * scale).toFixed(2)} / 200 GiB`,
          skus: [
            { sku: "Internet Egress via Standard Tier", usage: +(18.2 * scale).toFixed(2), unit: "GiB", gross: +(totalGross * 0.18).toFixed(2), credits: +(-totalGross * 0.18).toFixed(2), net: 0 },
            { sku: "External IP Charge on Standard VM", usage: elapsed * 24, unit: "h", gross: +(totalGross * 0.07).toFixed(2), credits: +(totalCredits * 0.06).toFixed(2), net: +Math.max(0, totalGross * 0.07 + totalCredits * 0.06).toFixed(2) },
          ],
        },
        {
          service: "Cloud Run",
          category: "cloud_run",
          gross: +(totalGross * 0.16).toFixed(2),
          credits: +(totalCredits * 0.22).toFixed(2),
          net: 0,
          usage_summary: `${Math.round(480000 * scale).toLocaleString()} 次请求 · ${Math.round(72000 * scale).toLocaleString()} vCPU-秒`,
          skus: [
            { sku: "Cloud Run Requests", usage: Math.round(480000 * scale), unit: "requests", gross: +(totalGross * 0.04).toFixed(2), credits: +(-totalGross * 0.04).toFixed(2), net: 0 },
            { sku: "Cloud Run CPU Allocation", usage: Math.round(72000 * scale), unit: "vCPU-s", gross: +(totalGross * 0.08).toFixed(2), credits: +(-totalGross * 0.08).toFixed(2), net: 0 },
            { sku: "Cloud Run Memory Allocation", usage: Math.round(132000 * scale), unit: "GiB-s", gross: +(totalGross * 0.04).toFixed(2), credits: +(-totalGross * 0.04).toFixed(2), net: 0 },
          ],
        },
        {
          service: "Cloud Storage",
          category: "storage",
          gross: +(totalGross * 0.09).toFixed(2),
          credits: +(totalCredits * 0.12).toFixed(2),
          net: 0,
          usage_summary: `3.84 GiB 存储 · ${Math.round(14200 * scale).toLocaleString()} 次操作`,
          skus: [
            { sku: "Standard Storage US Regional", usage: 3.84, unit: "GiB-mo", gross: +(totalGross * 0.05).toFixed(2), credits: +(-totalGross * 0.05).toFixed(2), net: 0 },
            { sku: "Class A & B Operations", usage: Math.round(16100 * scale), unit: "ops", gross: +(totalGross * 0.04).toFixed(2), credits: +(-totalGross * 0.04).toFixed(2), net: 0 },
          ],
        },
      ],
      categories: {
        network: {
          gross: +(totalGross * 0.25).toFixed(2),
          credits: +(totalCredits * 0.18).toFixed(2),
          net: +Math.max(0, totalGross * 0.25 + totalCredits * 0.18).toFixed(2),
          metrics: [
            { label: "Standard Tier 出站", value: `${(18.2 * scale).toFixed(2)} / 200 GiB` },
            { label: "静态外部 IP", value: "1 个" },
          ],
        },
        storage: {
          gross: +(totalGross * 0.09).toFixed(2),
          credits: +(totalCredits * 0.12).toFixed(2),
          net: 0,
          metrics: [
            { label: "Cloud Storage 存储", value: "3.84 GiB" },
            { label: "永久性磁盘 (PD)", value: `${(30 * scale).toFixed(1)} GiB-月` },
            { label: "Artifact Registry", value: "0.42 GiB" },
          ],
        },
        cloud_run: {
          gross: +(totalGross * 0.16).toFixed(2),
          credits: +(totalCredits * 0.22).toFixed(2),
          net: 0,
          metrics: [
            { label: "请求总数", value: `${Math.round(480000 * scale).toLocaleString()} 次` },
            { label: "vCPU 消耗", value: `${Math.round(72000 * scale).toLocaleString()} vCPU-秒` },
            { label: "内存消耗", value: `${Math.round(132000 * scale).toLocaleString()} GiB-秒` },
          ],
        },
        compute: {
          gross: +(totalGross * 0.45).toFixed(2),
          credits: +(totalCredits * 0.42).toFixed(2),
          net: +Math.max(0, totalGross * 0.45 + totalCredits * 0.42).toFixed(2),
          metrics: [
            { label: "e2-micro 运行时长", value: `${elapsed * 24} 小时` },
            { label: "Spot VM 算力", value: `${(elapsed * 16).toFixed(1)} vCPU-小时` },
            { label: "抵扣金额", value: fmtMoney(totalCredits * 0.42) },
          ],
        },
      },
      free_tier: [
        ft("cloud_run_requests", "Cloud Run 请求数", "Cloud Run", Math.round(480000 * scale), 2000000, "次", "每月 200 万次免费请求", "monitoring"),
        ft("cloud_run_cpu", "Cloud Run vCPU 时长", "Cloud Run", Math.round(72000 * scale), 180000, "vCPU-秒", "每月 180,000 vCPU-秒", "monitoring"),
        ft("cloud_run_mem", "Cloud Run 内存时长", "Cloud Run", Math.round(132000 * scale), 360000, "GiB-秒", "每月 360,000 GiB-秒", "monitoring"),
        ft("gcs_storage", "Cloud Storage 标准存储", "存储", 3.84, 5.0, "GiB-月", "US 区域每月免费 5 GiB", "bigquery"),
        ft("gcs_class_a", "Cloud Storage Class A 操作", "存储", Math.round(1950 * scale), 5000, "次", "写入/列举每月免费 5,000 次", "monitoring"),
        ft("gcs_class_b", "Cloud Storage Class B 操作", "存储", Math.round(14200 * scale), 50000, "次", "读取/下载每月免费 50,000 次", "monitoring"),
        ft("gce_e2_micro", "Compute Engine e2-micro", "计算", elapsed * 24, 744, "小时", "US 区域每月 1 台免费", "monitoring"),
        ft("gce_pd", "Compute Engine 标准磁盘", "存储", +(30.0 * scale).toFixed(1), 30.0, "GiB-月", "30 GiB 标准永久性磁盘（按月折算）", "bigquery"),
        ft("network_egress_na", "标准层级出站流量 (Standard Tier)", "网络", +(18.2 * scale).toFixed(2), 200.0, "GiB", "Standard Tier 每月每区域免费 200 GiB（Premium 为 1 GiB）", "monitoring"),
        ft("artifact_registry", "Artifact Registry 镜像存储", "存储", 0.42, 0.5, "GiB", "每月 0.5 GiB 免费存储", "bigquery"),
        ft("bigquery_queries", "BigQuery 查询扫描量", "数据", +(0.12 * scale).toFixed(2), 1.0, "TiB", "每月 1 TiB 免费查询", "monitoring"),
        ft("cloud_logging", "Cloud Logging 日志摄取", "运维", +(6.4 * scale).toFixed(1), 50.0, "GiB", "每项目每月前 50 GiB 免费", "monitoring"),
      ],
      api_usage: {
        total_requests: Math.round(128400 * scale),
        total_errors: Math.round(42 * scale),
        services: [
          { service: "run.googleapis.com", requests: Math.round(64200 * scale), errors: Math.round(12 * scale) },
          { service: "storage.googleapis.com", requests: Math.round(31800 * scale), errors: Math.round(5 * scale) },
          { service: "compute.googleapis.com", requests: Math.round(18400 * scale), errors: Math.round(18 * scale) },
          { service: "monitoring.googleapis.com", requests: Math.round(9200 * scale), errors: 0 },
          { service: "bigquery.googleapis.com", requests: Math.round(4800 * scale), errors: Math.round(7 * scale) },
        ],
      },
    };
  }

  async function fetchOverview(forceRefresh = false) {
    const refreshBtn = document.getElementById("refreshBtn");
    const targetMonth = state.month;
    const seq = ++latestRequestSeq;

    if (currentAbortController) {
      currentAbortController.abort();
    }
    const controller = new AbortController();
    currentAbortController = controller;
    let timedOut = false;
    const timeoutId = setTimeout(() => {
      timedOut = true;
      controller.abort();
    }, 25000);

    refreshBtn.disabled = true;
    refreshBtn.classList.add("is-loading");

    // 优先秒开当前月份本地缓存，后台静默同步最新数据
    if (!forceRefresh && !state.settings.demoMode) {
      const cached = loadCachedOverview(targetMonth);
      if (cached) {
        state.data = cached;
        renderAll();
      } else if (state.data && state.data.meta?.billing_period !== targetMonth) {
        state.data = null;
      }
    }

    try {
      if (state.settings.demoMode) {
        state.data = buildLocalFallbackDemo(targetMonth);
        renderAll();
        return;
      }

      const qs = new URLSearchParams({ month: targetMonth });
      if (forceRefresh) qs.set("refresh", "1");
      const url = buildApiUrl(`/api/overview?${qs.toString()}`);

      const res = await fetch(url, {
        headers: buildHeaders(),
        signal: controller.signal,
      });
      if (seq !== latestRequestSeq) return;

      if (!res.ok) {
        const text = await res.text();
        throw new Error(`HTTP ${res.status}: ${text.slice(0, 120)}`);
      }
      const data = await res.json();
      if (seq !== latestRequestSeq) return;

      state.data = data;
      saveCachedOverview(targetMonth, data);
      renderAll();
    } catch (err) {
      if (err?.name === "AbortError" && !timedOut) {
        return;
      }
      if (seq !== latestRequestSeq) return;

      const errMsg = timedOut ? "请求超时 (25s)" : err.message;
      const existingSameMonth =
        state.data &&
        state.data.meta?.data_source !== "demo" &&
        state.data.meta?.billing_period === targetMonth;
      if (existingSameMonth) {
        state.data = {
          ...state.data,
          meta: {
            ...state.data.meta,
            warnings: [`刷新失败 (${errMsg})，当前显示上次缓存数据。`],
          },
        };
        renderAll();
        return;
      }
      const fallback = buildLocalFallbackDemo(targetMonth);
      if (state.settings.apiBaseUrl) {
        fallback.meta.warnings = [
          `无法连接后端 (${errMsg})，当前临时展示演示数据。请检查 Cloud Run 地址、CORS 与 API Key。`,
        ];
      }
      state.data = fallback;
      renderAll();
    } finally {
      clearTimeout(timeoutId);
      if (seq === latestRequestSeq) {
        refreshBtn.disabled = false;
        refreshBtn.classList.remove("is-loading");
      }
    }
  }

  function renderFreshnessBar(d) {
    const bar = document.getElementById("freshnessBar");
    const lineEl = document.getElementById("freshnessLine");
    const detailsEl = document.getElementById("freshnessDetails");
    if (!bar || !lineEl || !detailsEl) return;

    const meta = d.meta || {};
    const src = meta.data_source || "";
    const bqTs = meta.bq_last_updated;
    const bqConfigured = meta.bigquery_configured !== false;
    const isCurrent = meta.is_current_month ?? (meta.billing_period === getCurrentMonth());
    const crExact = meta.cr_specs_exact !== false;
    const ago = formatRelativeAgo(bqTs);
    const exact = formatExactTime(bqTs);
    const bqTitle = exact ? ` title="最近导出时间：${escapeHtml(exact)}"` : "";

    let bqText = "";
    let lineHtml = "";
    let liveDesc = "";
    let bqDesc = "";
    let estDesc = "";

    if (src === "demo") {
      bqText = ago ? `演示数据（模拟 BigQuery 更新于 ${ago}）` : "演示模式";
      lineHtml = `
        <span class="freshness-bq"${bqTitle}>${escapeHtml(bqText)}</span>
        <span class="freshness-sep">·</span>
        <span><span class="src-tag src-bq">账单</span> 费用/SKU</span>
        <span class="freshness-sep">·</span>
        <span><span class="src-tag src-live">实时</span> 免费额度/API</span>
        <span class="freshness-sep">·</span>
        <span><span class="src-tag src-est">预估</span> 本月预计</span>
      `;
      liveDesc = "演示模式模拟的累计型免费额度与 API 调用次数。";
      bqDesc = `演示模式模拟的费用总览、日趋势、服务与 SKU 明细${exact ? `（模拟导出：${exact}）` : ""}。`;
      estDesc = "本月预计净费用（按已过天数线性推算）。";
    } else if (src === "bigquery+monitoring") {
      bqText = ago ? `BigQuery 更新于 ${ago}` : "BigQuery 账单同步中（存在数小时延迟）";
      const estSummary = (isCurrent ? "本月预计" : "无（历史月已结算）") + (!crExact ? "、Cloud Run默认规格" : "");
      lineHtml = `
        <span class="freshness-bq"${bqTitle}>${escapeHtml(bqText)}</span>
        <span class="freshness-sep">·</span>
        <span><span class="src-tag src-bq">账单</span> 费用/分类/SKU</span>
        <span class="freshness-sep">·</span>
        <span><span class="src-tag src-live">实时</span> API调用与当月免费额度</span>
        <span class="freshness-sep">·</span>
        <span><span class="src-tag src-est">预估</span> ${escapeHtml(estSummary)}</span>
      `;
      liveDesc = isCurrent
        ? "GCP API 实时访问次数，以及当月累计型免费额度（取实时监控与 BigQuery 较大值，含 Cloud Monitoring 实时指标）。"
        : "GCP API 访问次数与 BigQuery 未覆盖的监控补全项。";
      bqDesc = `实付净费用、原价、抵扣、每日趋势、资源分类费用、服务与 SKU 明细${exact ? `（最近导出：${exact}）` : ""}。`;
      estDesc =
        (isCurrent ? "本月预计净费用（按已过小时数线性推算）" : "历史月份已结算，无月度线性预估") +
        (!crExact ? "；Cloud Run vCPU/内存时长因缺少 roles/run.viewer 按默认规格估算。" : "。");
    } else if (src === "bigquery") {
      bqText = ago ? `BigQuery 更新于 ${ago}` : "BigQuery 账单同步中（存在数小时延迟）";
      const estSummary = isCurrent ? "本月预计" : "无（历史月已结算）";
      lineHtml = `
        <span class="freshness-bq"${bqTitle}>${escapeHtml(bqText)}</span>
        <span class="freshness-sep">·</span>
        <span><span class="src-tag src-bq">账单</span> 费用与用量</span>
        <span class="freshness-sep">·</span>
        <span><span class="src-tag src-est">预估</span> ${escapeHtml(estSummary)}</span>
      `;
      liveDesc = "当前暂无 Cloud Monitoring 实时指标返回，所有用量均来自 BigQuery 账单导出。";
      bqDesc = `费用总览、每日趋势、分类用量、免费额度、服务与 SKU 明细${exact ? `（最近导出：${exact}）` : ""}。`;
      estDesc = isCurrent ? "本月预计净费用（按已过小时数线性推算）。" : "历史月份已结算，无预估项。";
    } else {
      bqText = bqConfigured ? "BigQuery 本月暂未同步" : "未配置 BigQuery 账单";
      lineHtml = `
        <span class="freshness-bq">${escapeHtml(bqText)}</span>
        <span class="freshness-sep">·</span>
        <span><span class="src-tag src-live">实时</span> 资源用量/免费额度/API</span>
        <span class="freshness-sep">·</span>
        <span><span class="src-tag src-est">预估</span> 全部费用与本月预计（公开价，不含赠金）</span>
      `;
      liveDesc = "Cloud Monitoring 指标（VM 运行时长、出站流量、Cloud Run 请求与容器时长、GCS 存储/操作、日志摄取、BigQuery 扫描量、API 调用次数）与实时资源配置。";
      bqDesc = bqConfigured
        ? "当前账期 BigQuery 导出表暂无记录，待 Google 导出完成后自动切回精确账单。"
        : "未配置 BILLING_BQ_TABLE，当前不读取 BigQuery 精确账单。";
      estDesc =
        "全部原价、抵扣、实付费用、服务与 SKU 费用明细及本月预计净费用均按 GCP 公开单价估算（不含赠金/促销抵扣）" +
        (!crExact ? "；Cloud Run vCPU/内存因缺少 roles/run.viewer 按默认规格估算" : "") +
        (!isCurrent ? "；历史月份磁盘配置按当前存量回推估算" : "") +
        "。";
    }

    lineEl.innerHTML = lineHtml;
    detailsEl.innerHTML = `
      <div class="freshness-detail-row">
        <span class="freshness-detail-label"><span class="src-tag src-live">实时数据</span></span>
        <span>${escapeHtml(liveDesc)}</span>
      </div>
      <div class="freshness-detail-row">
        <span class="freshness-detail-label"><span class="src-tag src-bq">BigQuery 账单</span></span>
        <span>${escapeHtml(bqDesc)}</span>
      </div>
      <div class="freshness-detail-row">
        <span class="freshness-detail-label"><span class="src-tag src-est">预估 / 推算</span></span>
        <span>${escapeHtml(estDesc)}</span>
      </div>
    `;
    bar.classList.remove("hidden");
  }

  function renderBanners(warnings) {
    const bannerBox = document.getElementById("bannerContainer");
    const visible = (warnings || []).filter((w) => !isWarningDismissed(w));
    state.visibleWarnings = visible;

    if (visible.length > 0) {
      bannerBox.classList.remove("hidden");
      bannerBox.innerHTML = visible
        .map((w, idx) => {
          const needsConfig = /演示|无法连接|刷新失败|API Key|未配置/i.test(w);
          const actionBtn = needsConfig
            ? `<button type="button" class="link-btn" data-action="open-settings">配置后端</button>`
            : "";
          return `
          <div class="banner">
            <span class="banner-text">${escapeHtml(w)}</span>
            <div class="banner-actions">
              ${actionBtn}
              <button type="button" class="banner-close" data-action="dismiss-banner" data-warning-idx="${idx}" aria-label="关闭提醒" title="关闭提醒">✕</button>
            </div>
          </div>`;
        })
        .join("");
    } else {
      bannerBox.classList.add("hidden");
      bannerBox.innerHTML = "";
    }
  }

  function renderAll() {
    const d = state.data;
    if (!d) return;
    const cur = d.meta?.currency || "USD";

    document.getElementById("projectBadge").textContent = d.meta?.project_id || "未配置项目";
    const srcEl = document.getElementById("sourceBadge");
    const srcMap = {
      "bigquery+monitoring": ["BigQuery + 监控", "chip-ok"],
      bigquery: ["BigQuery 账单", "chip-ok"],
      monitoring_estimate: ["实时监控估算", "chip-warn"],
      monitoring_only: ["仅监控指标", "chip-warn"],
      demo: ["演示模式", "chip-info"],
    };
    const [srcText, srcClass] = srcMap[d.meta?.data_source] || [d.meta?.data_source || "未知", "chip-muted"];
    srcEl.textContent = srcText;
    srcEl.className = `chip ${srcClass}`;

    renderFreshnessBar(d);
    renderBanners(d.meta?.warnings || []);

    const src = d.meta?.data_source || "";
    const isBq = src === "bigquery+monitoring" || src === "bigquery";
    const isEst = src === "monitoring_estimate" || src === "monitoring_only";
    const isDemo = src === "demo";
    const isCurrent = d.meta?.is_current_month ?? (d.meta?.billing_period === getCurrentMonth());

    const [costTagText, costTagCls] = isEst ? ["预估", "src-est"] : isDemo ? ["演示", "src-demo"] : ["账单", "src-bq"];
    setSourceTag("kpiNetTag", costTagText, costTagCls);
    setSourceTag("kpiGrossTag", costTagText, costTagCls);
    setSourceTag("kpiCreditsTag", costTagText, costTagCls);

    const [ftTagText, ftTagCls] =
      src === "bigquery+monitoring"
        ? ["实时+账单", "src-live"]
        : isEst
          ? ["实时", "src-live"]
          : isDemo
            ? ["演示", "src-demo"]
            : ["账单", "src-bq"];
    setSourceTag("kpiFreeTag", ftTagText, ftTagCls);

    setSourceTag(
      "dailyChartTag",
      isBq ? "账单" : isDemo ? "演示" : "待同步",
      isBq ? "src-bq" : isDemo ? "src-demo" : "src-est"
    );
    setSourceTag(
      "servicesTag",
      isEst ? "公开价预估" : isDemo ? "演示" : "账单",
      isEst ? "src-est" : isDemo ? "src-demo" : "src-bq"
    );

    const s = d.summary || {};
    const cb = s.credits_breakdown || {};
    document.getElementById("kpiNet").textContent = fmtMoney(s.net_cost, cur);
    document.getElementById("kpiProjected").textContent =
      isCurrent || isEst
        ? `本月预计 ${fmtMoney(s.projected_net, cur)}（预估）`
        : `全月实付 ${fmtMoney(s.projected_net, cur)}`;
    document.getElementById("kpiGross").textContent = fmtMoney(s.gross_cost, cur);
    document.getElementById("kpiDays").textContent = `已统计 ${s.days_elapsed || 0} / ${s.days_in_month || 30} 天`;
    document.getElementById("kpiCredits").textContent = fmtMoney(s.credits_total, cur);
    document.getElementById("kpiCreditsSub").textContent =
      `免费抵扣 ${fmtMoney(cb.free_tier, cur)} · 赠金 ${fmtMoney(cb.promotion, cur)}`;

    const ft = d.free_tier || [];
    const exceeded = ft.filter((x) => x.status === "exceeded").length;
    const warning = ft.filter((x) => x.status === "warning").length;
    const okCount = ft.length - exceeded - warning;
    document.getElementById("kpiFreeHealth").textContent =
      exceeded > 0 ? `${exceeded} 项超额` : warning > 0 ? `${warning} 项预警` : `${okCount}/${ft.length} 正常`;
    document.getElementById("kpiFreeSub").textContent = `正常 ${okCount} · 预警 ${warning} · 超额 ${exceeded}`;

    const ts = d.meta?.last_updated ? new Date(d.meta.last_updated).toLocaleString("zh-CN") : "刚刚";
    document.getElementById("lastUpdated").textContent = `上次同步：${ts}`;

    renderDailyChart(d.daily_trend || [], cur);
    renderCreditsBreakdown(cb, cur);
    renderTopFreeTier(ft);
    renderFreeTierFull(ft);
    renderCategories(d.categories || {}, cur, d.meta || {});
    renderApiUsage(d.api_usage || null);
    renderServices(d.services || [], cur);
  }

  function renderDailyChart(rows, cur) {
    const box = document.getElementById("dailyChart");
    const tip = document.getElementById("chartTooltip");
    if (!rows.length) {
      box.innerHTML = `<div class="empty-state">暂无按日账单趋势（BigQuery 同步当月数据后自动展示）</div>`;
      tip.textContent = "";
      return;
    }

    const maxVal = Math.max(...rows.map((r) => Math.max(r.gross, r.net, Math.abs(r.credits))), 0.01);
    const padL = 48;
    const padR = 14;
    const padT = 16;
    const padB = 28;
    const chartH = 180;
    const totalH = padT + chartH + padB;

    const containerW = Math.max(320, Math.floor(box.clientWidth || 960));
    const plotW = containerW - padL - padR;
    const slotW = plotW / rows.length;
    const barW = Math.max(6, Math.min(36, Math.floor(slotW * 0.62)));

    const yTicks = [0, 0.5, 1].map((f) => {
      const y = padT + chartH * (1 - f);
      const label = fmtMoney(maxVal * f, cur);
      return `
        <line x1="${padL}" y1="${y}" x2="${containerW - padR}" y2="${y}" stroke="currentColor" stroke-opacity="0.12" stroke-dasharray="3,3"/>
        <text x="${padL - 8}" y="${y + 4}" text-anchor="end" fill="currentColor" fill-opacity="0.55" font-size="11">${label}</text>
      `;
    });

    const bars = rows.map((r, i) => {
      const centerX = padL + i * slotW + slotW / 2;
      const x = centerX - barW / 2;
      const grossH = (Math.max(0, r.gross) / maxVal) * chartH;
      const netVal = Math.max(0, r.net);
      const netH = (netVal / maxVal) * chartH;
      const grossY = padT + chartH - grossH;
      const netY = padT + chartH - netH;
      const creditH = Math.max(0, grossH - netH);
      const dayLabel = rows.length <= 12 ? r.date.slice(5) : r.date.slice(8);
      const showLabel = rows.length <= 20 || i % 2 === 0 || i === rows.length - 1;

      const slotX = padL + i * slotW;
      return `
        <g class="chart-bar-group" data-idx="${i}" tabindex="0" role="button" aria-label="${escapeHtml(r.date)} 原价 ${fmtMoney(r.gross, cur)} 实付 ${fmtMoney(r.net, cur)}">
          <rect class="bar-hit-bg" x="${slotX}" y="${padT}" width="${slotW}" height="${chartH + padB}" rx="6"/>
          <rect x="${x}" y="${grossY}" width="${barW}" height="${Math.max(2, grossH)}" rx="4" fill="#64748b" fill-opacity="0.35"/>
          ${creditH > 0.5 ? `<rect x="${x}" y="${grossY}" width="${barW}" height="${creditH}" rx="4" fill="var(--accent)" fill-opacity="0.72"/>` : ""}
          ${netH > 0 ? `<rect x="${x}" y="${netY}" width="${barW}" height="${Math.max(2, netH)}" rx="4" fill="var(--primary)"/>` : ""}
          ${showLabel ? `<text x="${centerX}" y="${totalH - 8}" text-anchor="middle" fill="currentColor" fill-opacity="0.65" font-size="11">${dayLabel}</text>` : ""}
        </g>
      `;
    });

    box.innerHTML = `
      <svg viewBox="0 0 ${containerW} ${totalH}" style="width:100%;height:auto;display:block;">
        ${yTicks.join("")}
        ${bars.join("")}
      </svg>
    `;

    const groups = Array.from(box.querySelectorAll(".chart-bar-group"));
    const showDay = (idx) => {
      const r = rows[idx];
      if (!r) return;
      groups.forEach((g, gIdx) => g.classList.toggle("active", gIdx === idx));

      const details = Array.isArray(r.details) ? r.details : [];
      const detailsHtml = details.length
        ? `<div class="day-detail-list">
            ${details
              .map(
                (item) => `
              <div class="day-detail-row">
                <div class="day-detail-main">
                  <span class="day-detail-svc">${escapeHtml(item.service)}</span>
                  <span class="day-detail-sku">${escapeHtml(item.sku)}</span>
                  ${item.usage ? `<span class="day-detail-usage">${fmtNum(item.usage)} ${escapeHtml(item.unit || "")}</span>` : ""}
                </div>
                <div class="day-detail-costs">
                  <span>原价 ${fmtMoney(item.gross, cur)}</span>
                  <span class="num-credit">抵扣 ${fmtMoney(item.credits, cur)}</span>
                  <strong class="num-net">实付 ${fmtMoney(item.net, cur)}</strong>
                </div>
              </div>`
              )
              .join("")}
          </div>`
        : "";

      tip.innerHTML = `
        <div class="day-detail-panel">
          <div class="day-detail-head">
            <strong>${escapeHtml(r.date)}</strong>
            <div class="day-detail-nums">
              <span>原价 <strong>${fmtMoney(r.gross, cur)}</strong></span>
              <span>抵扣 <strong class="num-credit">${fmtMoney(r.credits, cur)}</strong></span>
              <span>实付 <strong class="num-net">${fmtMoney(r.net, cur)}</strong></span>
            </div>
          </div>
          ${detailsHtml}
        </div>
      `;
    };
    showDay(rows.length - 1);

    groups.forEach((g) => {
      const idx = Number(g.getAttribute("data-idx"));
      g.addEventListener("mouseenter", () => showDay(idx));
      g.addEventListener("click", () => showDay(idx));
      g.addEventListener("focus", () => showDay(idx));
      g.addEventListener("keydown", (e) => {
        if (e.key === "Enter" || e.key === " ") {
          e.preventDefault();
          showDay(idx);
        }
      });
    });
  }

  function renderCreditsBreakdown(cb, cur) {
    const el = document.getElementById("creditsBreakdown");
    const items = [
      ["Always Free 免费额度抵扣", cb.free_tier || 0],
      ["赠金 / 试用金 / 促销抵扣", cb.promotion || 0],
      ["持续使用折扣 (SUD)", cb.sustained_use || 0],
      ["承诺使用折扣 (CUD)", cb.committed_use || 0],
      ["其他抵扣", cb.other || 0],
    ];
    el.innerHTML = items
      .map(
        ([label, val]) => `
        <div class="credit-row">
          <span>${label}</span>
          <strong>${fmtMoney(val, cur)}</strong>
        </div>`
      )
      .join("");
  }

  function quotaSourceBadge(source) {
    if (source === "monitoring") return `<span class="src-tag src-live">实时</span>`;
    if (source === "bigquery") return `<span class="src-tag src-bq">账单</span>`;
    if (source === "estimated") return `<span class="src-tag src-est">预估</span>`;
    return "";
  }

  function quotaCardHtml(item) {
    const barW = Math.min(100, Math.max(0, item.percent));
    const srcBadge = quotaSourceBadge(item.source);
    return `
      <div class="quota-item">
        <div class="quota-top">
          <span class="quota-name">${escapeHtml(item.name)}</span>
          <span class="quota-pct ${item.status}">${item.percent}%</span>
        </div>
        <div class="progress-track">
          <div class="progress-fill ${item.status}" style="width:${barW}%"></div>
        </div>
        <div class="quota-meta">
          <span>已用 ${fmtNum(item.used)} / ${fmtNum(item.limit)} ${escapeHtml(item.unit)}</span>
          <span class="quota-tags">${srcBadge}<span class="chip chip-muted">${escapeHtml(item.group)}</span></span>
        </div>
        <div class="quota-note">${escapeHtml(item.note)}</div>
      </div>
    `;
  }

  function renderTopFreeTier(list) {
    const top5 = [...list].sort((a, b) => b.percent - a.percent).slice(0, 5);
    const el = document.getElementById("topFreeTier");
    if (!top5.length) {
      el.innerHTML = `<div class="empty-state">暂无免费额度数据</div>`;
      return;
    }
    el.innerHTML = top5.map(quotaCardHtml).join("");
  }

  function renderFreeTierFull(list) {
    const groups = ["全部", ...Array.from(new Set(list.map((i) => i.group)))];
    const filtersEl = document.getElementById("freeTierFilters");
    filtersEl.innerHTML = groups
      .map(
        (g) =>
          `<button class="pill ${state.freeTierGroup === g ? "active" : ""}" data-group="${escapeHtml(g)}">${escapeHtml(g)}</button>`
      )
      .join("");

    filtersEl.querySelectorAll(".pill").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.freeTierGroup = btn.getAttribute("data-group");
        renderFreeTierFull(list);
      });
    });

    const filtered =
      state.freeTierGroup === "全部"
        ? list
        : list.filter((i) => i.group === state.freeTierGroup);

    const grid = document.getElementById("freeTierGrid");
    grid.innerHTML = filtered.map(quotaCardHtml).join("") || `<div class="empty-state">无匹配项</div>`;
  }

  function renderCategories(cats, cur, meta = {}) {
    const defs = [
      ["network", "网络 (Networking)", "出站流量 / 静态 IP / NAT"],
      ["storage", "存储 (Storage & Disk)", "Cloud Storage / PD / 镜像"],
      ["cloud_run", "Cloud Run 无服务器", "请求数 / vCPU / 内存"],
      ["compute", "计算 (Compute Engine)", "e2-micro / Spot VM / 实例"],
    ];
    const src = meta.data_source || "";
    const isEst = src === "monitoring_estimate" || src === "monitoring_only";
    const isDemo = src === "demo";
    const catSrcTag = isEst
      ? `<span class="src-tag src-est">实时+预估</span>`
      : isDemo
        ? `<span class="src-tag src-demo">演示</span>`
        : `<span class="src-tag src-bq">账单</span>`;
    const grid = document.getElementById("categoryGrid");
    grid.innerHTML = defs
      .map(([key, title, sub]) => {
        const c = cats[key] || { gross: 0, credits: 0, net: 0, metrics: [] };
        return `
          <article class="cat-card">
            <div class="cat-head">
              <div>
                <div class="cat-title">${title}</div>
                <div class="card-sub">${sub}</div>
              </div>
              <div class="cat-head-badges">
                ${catSrcTag}
                <span class="chip ${c.net > 0 ? "chip-info" : "chip-ok"}">实付 ${fmtMoney(c.net, cur)}</span>
              </div>
            </div>
            <div class="cat-costs">
              <div><span>原价</span><strong>${fmtMoney(c.gross, cur)}</strong></div>
              <div><span>抵扣</span><strong class="num-credit">${fmtMoney(c.credits, cur)}</strong></div>
              <div><span>实付</span><strong>${fmtMoney(c.net, cur)}</strong></div>
            </div>
            <div class="cat-metrics">
              ${(c.metrics || [])
                .map(
                  (m) => `
                  <div class="cat-metric-row">
                    <span>${escapeHtml(m.label)}</span>
                    <strong>${escapeHtml(m.value)}</strong>
                  </div>`
                )
                .join("")}
            </div>
          </article>
        `;
      })
      .join("");
  }

  function renderApiUsage(apiUsage) {
    const totalEl = document.getElementById("apiTotalBadge");
    const errEl = document.getElementById("apiErrorBadge");
    const listEl = document.getElementById("apiUsageList");
    if (!totalEl || !errEl || !listEl) return;

    const total = Number(apiUsage?.total_requests || 0);
    const errors = Number(apiUsage?.total_errors || 0);
    const services = Array.isArray(apiUsage?.services) ? apiUsage.services : [];

    totalEl.textContent = `总计 ${fmtNum(total)} 次`;
    if (errors > 0) {
      errEl.textContent = `异常 ${fmtNum(errors)} 次`;
      errEl.className = `chip ${errors / Math.max(1, total) > 0.05 ? "chip-danger" : "chip-warn"}`;
      errEl.classList.remove("hidden");
    } else {
      errEl.classList.add("hidden");
    }

    if (!services.length) {
      listEl.innerHTML = `<div class="empty-state">暂无 API 调用监控数据</div>`;
      return;
    }

    const maxReq = Math.max(...services.map((s) => Number(s.requests || 0)), 1);
    listEl.innerHTML = services
      .map((s) => {
        const req = Number(s.requests || 0);
        const err = Number(s.errors || 0);
        const pct = Math.max(2, Math.round((req / maxReq) * 100));
        return `
          <div class="api-row">
            <div class="api-row-top">
              <span class="api-name">${escapeHtml(s.service)}</span>
              <span class="api-counts">
                ${err > 0 ? `<span class="chip chip-warn">异常 ${fmtNum(err)}</span>` : ""}
                <strong>${fmtNum(req)} 次</strong>
              </span>
            </div>
            <div class="api-bar-track">
              <div class="api-bar-fill" style="width:${pct}%"></div>
            </div>
          </div>
        `;
      })
      .join("");
  }

  function renderServices(services, cur) {
    const el = document.getElementById("servicesList");
    if (!services.length) {
      el.innerHTML = `<div class="empty-state">暂无服务费用明细（请确认 BigQuery 账单导出表已有本月数据）</div>`;
      return;
    }

    el.innerHTML = services
      .map(
        (svc, idx) => `
        <div class="service-item ${idx === 0 ? "open" : ""}">
          <button class="service-summary" type="button" aria-expanded="${idx === 0 ? "true" : "false"}">
            <div>
              <div class="service-title">${escapeHtml(svc.service)}</div>
              <div class="service-sub">${escapeHtml(svc.usage_summary || "")}</div>
            </div>
            <div class="service-nums">
              <span>原价 ${fmtMoney(svc.gross, cur)}</span>
              <span class="num-credit">抵扣 ${fmtMoney(svc.credits, cur)}</span>
              <span class="num-net">实付 ${fmtMoney(svc.net, cur)}</span>
            </div>
          </button>
          <div class="sku-drawer">
            <table class="sku-table">
              <thead>
                <tr>
                  <th>SKU 名称</th>
                  <th>用量</th>
                  <th>原价</th>
                  <th>抵扣</th>
                  <th>实付</th>
                </tr>
              </thead>
              <tbody>
                ${(svc.skus || [])
                  .map(
                    (sku) => `
                    <tr>
                      <td>${escapeHtml(sku.sku)}</td>
                      <td>${fmtNum(sku.usage)} ${escapeHtml(sku.unit || "")}</td>
                      <td>${fmtMoney(sku.gross, cur)}</td>
                      <td class="num-credit">${fmtMoney(sku.credits, cur)}</td>
                      <td class="num-net">${fmtMoney(sku.net, cur)}</td>
                    </tr>`
                  )
                  .join("")}
              </tbody>
            </table>
          </div>
        </div>
      `
      )
      .join("");

    el.querySelectorAll(".service-summary").forEach((btn) => {
      btn.addEventListener("click", () => {
        const item = btn.closest(".service-item");
        const isOpen = item.classList.toggle("open");
        btn.setAttribute("aria-expanded", String(isOpen));
      });
    });
  }

  function escapeHtml(str) {
    return String(str ?? "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  function switchTab(tabName) {
    state.activeTab = tabName;
    document.querySelectorAll(".tab").forEach((t) => {
      const active = t.getAttribute("data-tab") === tabName;
      t.classList.toggle("active", active);
      t.setAttribute("aria-selected", String(active));
    });
    document.querySelectorAll(".tab-panel").forEach((p) => {
      p.classList.toggle("active", p.id === `tab-${tabName}`);
    });
    if (tabName === "overview" && state.data) {
      renderDailyChart(state.data.daily_trend || [], state.data.meta?.currency || "USD");
    }
  }

  function openSettings() {
    lastFocusedEl = document.activeElement;
    document.getElementById("apiBaseUrlInput").value = state.settings.apiBaseUrl || "";
    document.getElementById("apiKeyInput").value = state.settings.apiKey || "";
    document.getElementById("demoModeInput").checked = Boolean(state.settings.demoMode);
    const resEl = document.getElementById("testResult");
    resEl.classList.add("hidden");
    resEl.textContent = "";
    document.getElementById("settingsModal").classList.remove("hidden");
    document.getElementById("apiBaseUrlInput").focus();
  }

  function closeSettings() {
    const modal = document.getElementById("settingsModal");
    if (modal.classList.contains("hidden")) return;
    modal.classList.add("hidden");
    if (lastFocusedEl && typeof lastFocusedEl.focus === "function") {
      lastFocusedEl.focus();
      lastFocusedEl = null;
    }
  }

  async function testConnection() {
    const resEl = document.getElementById("testResult");
    const base = document.getElementById("apiBaseUrlInput").value.trim().replace(/\/+$/, "");
    const key = document.getElementById("apiKeyInput").value.trim();
    const url = base ? `${base}/health` : "./health";

    resEl.className = "test-result";
    resEl.textContent = "正在连接 Cloud Run 后端...";
    resEl.classList.remove("hidden");

    const controller = new AbortController();
    const timeoutId = setTimeout(() => controller.abort(), 10000);

    try {
      const headers = key ? { "X-API-Key": key } : {};
      const r = await fetch(url, { headers, signal: controller.signal });
      if (r.status === 401) {
        throw new Error("API Key 无效 (HTTP 401)");
      }
      if (!r.ok) throw new Error(`HTTP ${r.status}`);
      const json = await r.json();
      if (json.auth_enabled && json.authenticated === false) {
        resEl.className = "test-result warn";
        resEl.textContent = "后端已连通，但已开启鉴权，请填写正确的 API Key 后重试。";
        return;
      }
      resEl.className = "test-result ok";
      resEl.textContent = `连接成功！项目：${json.project_id || "未设置"} · BigQuery 账单：${json.bigquery_configured ? "已配置" : "未配置"}`;
    } catch (err) {
      resEl.className = "test-result err";
      const msg = err?.name === "AbortError" ? "连接超时 (10s)" : err.message;
      resEl.textContent = `连接失败：${msg}`;
    } finally {
      clearTimeout(timeoutId);
    }
  }

  function initPWA() {
    if ("serviceWorker" in navigator) {
      navigator.serviceWorker.register("./sw.js").catch(() => {});
    }
    const installBtn = document.getElementById("installBtn");
    window.addEventListener("beforeinstallprompt", (e) => {
      e.preventDefault();
      state.deferredPrompt = e;
      installBtn.classList.remove("hidden");
    });
    installBtn.addEventListener("click", async () => {
      if (!state.deferredPrompt) return;
      state.deferredPrompt.prompt();
      await state.deferredPrompt.userChoice;
      state.deferredPrompt = null;
      installBtn.classList.add("hidden");
    });
  }

  function init() {
    applyTheme(state.settings.theme);

    const monthPicker = document.getElementById("monthPicker");
    monthPicker.value = state.month;
    monthPicker.addEventListener("change", () => {
      if (monthPicker.value) {
        state.month = monthPicker.value;
        fetchOverview(false);
      }
    });

    document.getElementById("bannerContainer").addEventListener("click", (e) => {
      if (e.target.closest('[data-action="open-settings"]')) {
        openSettings();
        return;
      }
      const dismissBtn = e.target.closest('[data-action="dismiss-banner"]');
      if (dismissBtn) {
        const idx = Number(dismissBtn.getAttribute("data-warning-idx"));
        const text = state.visibleWarnings[idx];
        dismissWarning(text);
        renderBanners(state.data?.meta?.warnings || []);
      }
    });

    document.querySelectorAll(".tab").forEach((t) => {
      t.addEventListener("click", () => switchTab(t.getAttribute("data-tab")));
    });

    document.querySelectorAll("[data-jump]").forEach((btn) => {
      btn.addEventListener("click", () => switchTab(btn.getAttribute("data-jump")));
    });

    document.getElementById("refreshBtn").addEventListener("click", () => fetchOverview(true));
    document.getElementById("settingsBtn").addEventListener("click", openSettings);
    document.getElementById("openSettingsFooter").addEventListener("click", openSettings);
    document.getElementById("themeBtn").addEventListener("click", () => {
      saveSettings({ theme: state.settings.theme === "dark" ? "light" : "dark" });
    });

    document.querySelectorAll('[data-close="modal"]').forEach((el) => {
      el.addEventListener("click", closeSettings);
    });

    document.addEventListener("keydown", (e) => {
      if (e.key === "Escape") {
        closeSettings();
      }
    });

    document.getElementById("testConnBtn").addEventListener("click", testConnection);

    document.getElementById("settingsForm").addEventListener("submit", (e) => {
      e.preventDefault();
      saveSettings({
        apiBaseUrl: document.getElementById("apiBaseUrlInput").value.trim(),
        apiKey: document.getElementById("apiKeyInput").value.trim(),
        demoMode: document.getElementById("demoModeInput").checked,
      });
      closeSettings();
      fetchOverview(true);
    });

    let resizeTimer = null;
    window.addEventListener("resize", () => {
      clearTimeout(resizeTimer);
      resizeTimer = setTimeout(() => {
        if (state.data && state.activeTab === "overview") {
          renderDailyChart(state.data.daily_trend || [], state.data.meta?.currency || "USD");
        }
      }, 150);
    });

    initPWA();
    fetchOverview(false);
    setInterval(() => {
      if (state.data) renderFreshnessBar(state.data);
    }, 60000);
  }

  document.addEventListener("DOMContentLoaded", init);
})();
