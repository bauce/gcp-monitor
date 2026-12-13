from __future__ import annotations

import calendar
import json
import os
import re
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from typing import Any

import functions_framework

# ===== 环境变量（在 Cloud Run 函数配置页设置）=====
GCP_PROJECT_ID = os.getenv("GCP_PROJECT_ID", "").strip()
BILLING_BQ_TABLE = os.getenv("BILLING_BQ_TABLE", "").strip()  # project.dataset.gcp_billing_export_v1_XXXXXX
API_KEY = os.getenv("API_KEY", "").strip()                    # 留空则不校验密钥
CORS_ORIGINS = os.getenv("CORS_ORIGINS", "*").strip() or "*"
DEFAULT_CURRENCY = os.getenv("DEFAULT_CURRENCY", "USD").strip() or "USD"
FILTER_BY_PROJECT = os.getenv("FILTER_BY_PROJECT", "false").lower() in ("1", "true", "yes")
CACHE_TTL_SECONDS = int(os.getenv("CACHE_TTL_SECONDS", "600"))

MONTH_RE = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")
TABLE_RE = re.compile(r"^[A-Za-z0-9_\-]+\.[A-Za-z0-9_]+\.[A-Za-z0-9_]+$")

# 内存缓存：{month: (expire_ts, payload)}
_CACHE: dict[str, tuple[float, dict[str, Any]]] = {}

ALWAYS_FREE_QUOTAS = [
    ("cloud_run_requests", "Cloud Run 请求数", "Cloud Run", 2_000_000, "次", "每月 200 万次免费请求"),
    ("cloud_run_cpu", "Cloud Run vCPU 时长", "Cloud Run", 180_000, "vCPU-秒", "每月 180,000 vCPU-秒（Tier 1）"),
    ("cloud_run_mem", "Cloud Run 内存时长", "Cloud Run", 360_000, "GiB-秒", "每月 360,000 GiB-秒（Tier 1）"),
    ("gcs_storage", "Cloud Storage 标准存储", "存储", 5.0, "GiB-月", "US 区域每月免费 5 GiB"),
    ("gcs_class_a", "Cloud Storage Class A", "存储", 5_000, "次", "写入/列举每月免费 5,000 次"),
    ("gcs_class_b", "Cloud Storage Class B", "存储", 50_000, "次", "读取/下载每月免费 50,000 次"),
    ("gce_e2_micro", "Compute Engine e2-micro", "计算", 744.0, "小时", "US 区域每月 1 台免费（744 小时）"),
    ("gce_pd", "Compute Engine 标准磁盘", "存储", 30.0, "GiB-月", "30 GiB 标准永久性磁盘（按月折算）"),
    ("network_egress_na", "标准层级出站流量 (Standard Tier)", "网络", 200.0, "GiB", "Standard Tier 每月每区域免费 200 GiB（Premium 为 1 GiB）"),
    ("artifact_registry", "Artifact Registry 存储", "存储", 0.5, "GiB", "每月 0.5 GiB 免费存储"),
    ("bigquery_queries", "BigQuery 查询扫描量", "数据", 1.0, "TiB", "每月 1 TiB 免费查询"),
    ("cloud_logging", "Cloud Logging 日志摄取", "运维", 50.0, "GiB", "每项目每月前 50 GiB 免费"),
]


def _cors_headers(request) -> dict[str, str]:
    origin = request.headers.get("Origin", "")
    allowed = [o.strip() for o in CORS_ORIGINS.split(",") if o.strip()]
    allow_origin = "*" if "*" in allowed else (origin if origin in allowed else (allowed[0] if allowed else "*"))
    return {
        "Access-Control-Allow-Origin": allow_origin,
        "Access-Control-Allow-Methods": "GET, OPTIONS",
        "Access-Control-Allow-Headers": "Content-Type, X-API-Key, Authorization",
        "Access-Control-Max-Age": "3600",
        "Content-Type": "application/json; charset=utf-8",
    }


def _json_resp(payload: dict[str, Any], status: int, headers: dict[str, str]):
    return (json.dumps(payload, ensure_ascii=False), status, headers)


def _classify(svc: str, sku: str = "") -> str:
    s, k = svc.lower(), sku.lower()
    if "cloud run" in s:
        return "cloud_run"
    if any(w in s or w in k for w in ("network", "egress", "data transfer", "external ip", "nat", "cdn", "dns")):
        return "network"
    if any(w in s or w in k for w in ("storage", "persistent disk", "storage pd", "artifact registry")):
        return "storage"
    if any(w in s for w in ("compute engine", "kubernetes", "gke")):
        return "compute"
    return "other"


def _query_bigquery(month: str) -> dict[str, Any] | None:
    """单次 BigQuery SQL 同时汇总日趋势、抵扣分类、服务/SKU 用量（使用 pricing_unit 与太平洋时间）。"""
    from google.cloud import bigquery

    if not TABLE_RE.match(BILLING_BQ_TABLE):
        raise ValueError("BILLING_BQ_TABLE 格式应为 project.dataset.table")

    inv_month = month.replace("-", "")
    year, mon = map(int, month.split("-"))
    days_in_month = calendar.monthrange(year, mon)[1]

    client = bigquery.Client(project=GCP_PROJECT_ID or None)
    proj_where = "AND project.id = @pid" if (FILTER_BY_PROJECT and GCP_PROJECT_ID) else ""
    params = [bigquery.ScalarQueryParameter("m", "STRING", inv_month)]
    if FILTER_BY_PROJECT and GCP_PROJECT_ID:
        params.append(bigquery.ScalarQueryParameter("pid", "STRING", GCP_PROJECT_ID))
    cfg = bigquery.QueryJobConfig(query_parameters=params)

    sql = f"""
        SELECT
          FORMAT_DATE('%Y-%m-%d', DATE(usage_start_time, 'America/Los_Angeles')) AS d,
          ANY_VALUE(currency) AS cur,
          IFNULL(service.description, 'Unknown') AS svc,
          IFNULL(sku.description, 'Unknown') AS sku,
          ANY_VALUE(IFNULL(usage.pricing_unit, usage.unit)) AS unit,
          ROUND(SUM(IFNULL(usage.amount_in_pricing_units, usage.amount)), 6) AS amt,
          ROUND(SUM(cost), 6) AS gross,
          ROUND(SUM(IFNULL((SELECT SUM(c.amount) FROM UNNEST(credits) c), 0)), 6) AS cred,
          ROUND(SUM(IFNULL((SELECT SUM(IF(UPPER(c.type) LIKE '%FREE_TIER%', c.amount, 0)) FROM UNNEST(credits) c), 0)), 6) AS c_free,
          ROUND(SUM(IFNULL((SELECT SUM(IF(UPPER(c.type) LIKE '%PROMOTION%' OR UPPER(c.type) LIKE '%CREDIT%', c.amount, 0)) FROM UNNEST(credits) c), 0)), 6) AS c_promo,
          ROUND(SUM(IFNULL((SELECT SUM(IF(UPPER(c.type) LIKE '%SUSTAINED%', c.amount, 0)) FROM UNNEST(credits) c), 0)), 6) AS c_sud,
          ROUND(SUM(IFNULL((SELECT SUM(IF(UPPER(c.type) LIKE '%COMMITTED%', c.amount, 0)) FROM UNNEST(credits) c), 0)), 6) AS c_cud
        FROM `{BILLING_BQ_TABLE}`
        WHERE invoice.month = @m {proj_where}
        GROUP BY d, svc, sku
        ORDER BY d ASC
    """
    rows = list(client.query(sql, job_config=cfg).result())
    if not rows:
        return None

    currency = DEFAULT_CURRENCY
    daily_map: dict[str, dict[str, float]] = defaultdict(lambda: {"gross": 0.0, "credits": 0.0})
    sku_map: dict[tuple[str, str], dict[str, Any]] = {}
    cb = {"free_tier": 0.0, "promotion": 0.0, "sustained_use": 0.0, "committed_use": 0.0, "other": 0.0}
    total_gross = 0.0
    total_cred = 0.0

    for r in rows:
        if r.cur:
            currency = r.cur
        g = float(r.gross or 0.0)
        c = float(r.cred or 0.0)
        cf = float(r.c_free or 0.0)
        cp = float(r.c_promo or 0.0)
        cs = float(r.c_sud or 0.0)
        cc = float(r.c_cud or 0.0)
        co = c - (cf + cp + cs + cc)

        total_gross += g
        total_cred += c
        cb["free_tier"] += cf
        cb["promotion"] += cp
        cb["sustained_use"] += cs
        cb["committed_use"] += cc
        cb["other"] += co

        daily_map[r.d]["gross"] += g
        daily_map[r.d]["credits"] += c

        key = (r.svc, r.sku)
        item = sku_map.setdefault(
            key,
            {"svc": r.svc, "sku": r.sku, "unit": r.unit or "", "amt": 0.0, "gross": 0.0, "cred": 0.0},
        )
        item["amt"] += float(r.amt or 0.0)
        item["gross"] += g
        item["cred"] += c

    daily_trend = [
        {
            "date": d,
            "gross": round(v["gross"], 2),
            "credits": round(v["credits"], 2),
            "net": round(v["gross"] + v["credits"], 2),
        }
        for d, v in sorted(daily_map.items())
    ]

    for k in cb:
        cb[k] = round(cb[k], 2)

    svc_map: dict[str, dict[str, Any]] = {}
    cat_tot = defaultdict(lambda: {"gross": 0.0, "credits": 0.0, "net": 0.0, "metrics": []})
    ft_usage: dict[str, float] = defaultdict(float)

    for item in sorted(sku_map.values(), key=lambda x: x["gross"], reverse=True):
        svc, sku, unit = item["svc"], item["sku"], item["unit"]
        u_amt, g, c = item["amt"], item["gross"], item["cred"]
        n = g + c

        cat = _classify(svc, sku)
        cat_tot[cat]["gross"] += g
        cat_tot[cat]["credits"] += c
        cat_tot[cat]["net"] += n
        if len(cat_tot[cat]["metrics"]) < 4 and (u_amt > 0 or g > 0):
            cat_tot[cat]["metrics"].append({"label": sku[:32], "value": f"{u_amt:,.2f} {unit}".strip()})

        svc_entry = svc_map.setdefault(svc, {
            "service": svc, "category": _classify(svc),
            "gross": 0.0, "credits": 0.0, "net": 0.0, "usage_summary": "", "skus": [],
        })
        svc_entry["gross"] += g
        svc_entry["credits"] += c
        svc_entry["net"] += n
        svc_entry["skus"].append({
            "sku": sku, "usage": round(u_amt, 3), "unit": unit,
            "gross": round(g, 2), "credits": round(c, 2), "net": round(n, 2),
        })

        sl, kl, ul = svc.lower(), sku.lower(), unit.lower()
        if "cloud run" in sl:
            if "request" in kl:
                ft_usage["cloud_run_requests"] += u_amt * (1_000_000 if "million" in ul else 1)
            elif "cpu" in kl:
                ft_usage["cloud_run_cpu"] += u_amt
            elif "memory" in kl:
                ft_usage["cloud_run_mem"] += u_amt
        elif "cloud storage" in sl:
            if "standard storage" in kl:
                ft_usage["gcs_storage"] += u_amt
            elif "class a" in kl:
                ft_usage["gcs_class_a"] += u_amt * (10_000 if "10000" in ul or "10k" in ul else 1000 if "1000" in ul else 1)
            elif "class b" in kl:
                ft_usage["gcs_class_b"] += u_amt * (10_000 if "10000" in ul or "10k" in ul else 1000 if "1000" in ul else 1)
        elif "compute engine" in sl:
            if "storage pd capacity" in kl and not any(x in kl for x in ("ssd", "balanced", "extreme", "hyperdisk")):
                ft_usage["gce_pd"] += u_amt
            elif "e2" in kl and "micro" in kl and "core" in kl:
                ft_usage["gce_e2_micro"] += u_amt
            elif "e2 instance core" in kl and "preemptible" not in kl and "spot" not in kl:
                ft_usage["gce_e2_micro"] += u_amt / 0.25
        elif "standard tier" in kl and ("egress" in kl or "data transfer out" in kl):
            ft_usage["network_egress_na"] += u_amt / (1024**3) if ul in ("byte", "bytes") else u_amt
        elif "artifact registry" in sl and "storage" in kl:
            ft_usage["artifact_registry"] += u_amt
        elif "bigquery" in sl and "analysis" in kl:
            ft_usage["bigquery_queries"] += u_amt / 1024.0 if "gib" in ul else u_amt
        elif "logging" in sl and "log volume" in kl:
            ft_usage["cloud_logging"] += u_amt

    services = []
    for s in svc_map.values():
        s["gross"], s["credits"], s["net"] = round(s["gross"], 2), round(s["credits"], 2), round(s["net"], 2)
        s["usage_summary"] = f"{len(s['skus'])} 个 SKU"
        services.append(s)
    services.sort(key=lambda x: x["gross"], reverse=True)

    categories = {
        k: {
            "gross": round(cat_tot[k]["gross"], 2),
            "credits": round(cat_tot[k]["credits"], 2),
            "net": round(cat_tot[k]["net"], 2),
            "metrics": cat_tot[k]["metrics"] or [{"label": "本月暂无计费记录", "value": "0"}],
        }
        for k in ("network", "storage", "cloud_run", "compute")
    }

    days_elapsed = max(1, len(daily_trend))
    total_net = round(total_gross + total_cred, 2)
    return {
        "currency": currency,
        "summary": {
            "gross_cost": round(total_gross, 2),
            "credits_total": round(total_cred, 2),
            "net_cost": total_net,
            "credits_breakdown": cb,
            "days_elapsed": days_elapsed,
            "days_in_month": days_in_month,
            "projected_net": round((total_net / days_elapsed) * days_in_month, 2) if daily_trend else 0.0,
        },
        "daily_trend": daily_trend,
        "services": services,
        "categories": categories,
        "ft_usage": dict(ft_usage),
    }


def _query_monitoring(month: str) -> tuple[dict[str, float], list[str]]:
    """使用服务端按天聚合（86400s）并行拉取 Cloud Monitoring 当月实时指标，速度提升 5~10 倍。"""
    usage: dict[str, float] = {}
    warnings: list[str] = []
    if not GCP_PROJECT_ID:
        return usage, ["未配置 GCP_PROJECT_ID，跳过 Cloud Monitoring 查询。"]

    year, mon = map(int, month.split("-"))
    start = datetime(year, mon, 1, tzinfo=timezone.utc)
    end = min(datetime(year, mon, calendar.monthrange(year, mon)[1], 23, 59, 59, tzinfo=timezone.utc), datetime.now(timezone.utc))
    if start >= end:
        return usage, warnings

    try:
        from google.cloud import monitoring_v3
        client = monitoring_v3.MetricServiceClient()
    except Exception as exc:
        return usage, [f"Cloud Monitoring 初始化失败: {exc}"]

    specs = [
        ("cloud_run_requests", "run.googleapis.com/request_count", False, 1.0),
        ("cloud_run_cpu", "run.googleapis.com/container/billable_instance_time", False, 1.0),
        ("gcs_storage", "storage.googleapis.com/storage/total_bytes", True, 1.0 / (1024**3)),
        ("gce_e2_micro", "compute.googleapis.com/instance/uptime", False, 1.0 / 3600.0),
        ("network_egress_na", "compute.googleapis.com/instance/network/sent_bytes_count", False, 1.0 / (1024**3)),
        ("cloud_logging", "logging.googleapis.com/billing/bytes_ingested", False, 1.0 / (1024**3)),
    ]
    interval = monitoring_v3.TimeInterval({"start_time": start, "end_time": end})

    def _fetch_one(spec):
        key, metric, is_gauge, factor = spec
        agg = monitoring_v3.Aggregation(
            {
                "alignment_period": {"seconds": 86400},
                "per_series_aligner": (
                    monitoring_v3.Aggregation.Aligner.ALIGN_MEAN
                    if is_gauge
                    else monitoring_v3.Aggregation.Aligner.ALIGN_SUM
                ),
            }
        )
        series = client.list_time_series(
            request={
                "name": f"projects/{GCP_PROJECT_ID}",
                "filter": f'metric.type = "{metric}"',
                "interval": interval,
                "aggregation": agg,
                "view": monitoring_v3.ListTimeSeriesRequest.TimeSeriesView.FULL,
            }
        )
        total = 0.0
        for ts in series:
            pts = ts.points[:1] if is_gauge else ts.points
            for pt in pts:
                total += float(pt.value.int64_value or pt.value.double_value or 0.0)
        return key, round(total * factor, 3), None

    with ThreadPoolExecutor(max_workers=6) as pool:
        for spec, fut in [(s, pool.submit(_fetch_one, s)) for s in specs]:
            try:
                k, val, _ = fut.result(timeout=15)
                usage[k] = val
            except Exception as exc:
                warnings.append(f"读取监控指标 {spec[1]} 失败: {type(exc).__name__}")

    return usage, warnings


def _build_free_tier(bq_u: dict[str, float], mon_u: dict[str, float]) -> list[dict[str, Any]]:
    items = []
    for key, name, group, limit, unit, note in ALWAYS_FREE_QUOTAS:
        used = round(bq_u[key], 2) if bq_u.get(key, 0) > 0 else round(mon_u.get(key, 0.0), 2)
        pct = round((used / limit) * 100, 1) if limit > 0 else 0.0
        status = "exceeded" if pct >= 100 else ("warning" if pct >= 80 else "ok")
        items.append({"key": key, "name": name, "group": group, "used": used, "limit": limit, "unit": unit, "percent": pct, "status": status, "note": note})
    return items


def _build_monitoring_estimate(month: str, mon_u: dict[str, float], free_tier: list[dict[str, Any]], warnings: list[str]) -> dict[str, Any]:
    """当 BigQuery 尚无当月数据时，按 Cloud Monitoring 实时用量 + GCP 公开单价估算原价、免费抵扣与净费用。"""
    now = datetime.now(timezone.utc)
    year, mon = map(int, month.split("-"))
    days_in_month = calendar.monthrange(year, mon)[1]
    days_elapsed = max(1, now.day if (year == now.year and mon == now.month) else days_in_month)

    # 公开参考单价（USD）与免费额度
    vm_h = mon_u.get("gce_e2_micro", 0.0)
    vm_gross = round(vm_h * 0.0084, 2)
    vm_cred = round(-min(vm_h, 744.0) * 0.0084, 2)

    egress_gib = mon_u.get("network_egress_na", 0.0)
    net_gross = round(egress_gib * 0.085, 2)
    net_cred = round(-min(egress_gib, 200.0) * 0.085, 2)

    gcs_gib = mon_u.get("gcs_storage", 0.0)
    gcs_gross = round(gcs_gib * 0.020 * (days_elapsed / days_in_month), 2)
    gcs_cred = round(-min(gcs_gib, 5.0) * 0.020 * (days_elapsed / days_in_month), 2)

    cr_req = mon_u.get("cloud_run_requests", 0.0)
    cr_cpu = mon_u.get("cloud_run_cpu", 0.0)
    cr_gross = round((cr_req / 1_000_000.0) * 0.40 + cr_cpu * 0.000024, 2)
    cr_cred = round(-(min(cr_req, 2_000_000.0) / 1_000_000.0) * 0.40 - min(cr_cpu, 180_000.0) * 0.000024, 2)

    log_gib = mon_u.get("cloud_logging", 0.0)
    log_gross = round(log_gib * 0.50, 2)
    log_cred = round(-min(log_gib, 50.0) * 0.50, 2)

    total_gross = round(vm_gross + net_gross + gcs_gross + cr_gross + log_gross, 2)
    total_cred = round(vm_cred + net_cred + gcs_cred + cr_cred + log_cred, 2)
    total_net = round(max(0.0, total_gross + total_cred), 2)

    services = [
        {
            "service": "Compute Engine (监控估算)",
            "category": "compute",
            "gross": vm_gross, "credits": vm_cred, "net": round(max(0.0, vm_gross + vm_cred), 2),
            "usage_summary": f"实例运行 {vm_h:.1f} 小时（参考 e2-micro 单价）",
            "skus": [{"sku": "Instance Uptime (Estimated)", "usage": round(vm_h, 2), "unit": "hours", "gross": vm_gross, "credits": vm_cred, "net": round(max(0.0, vm_gross + vm_cred), 2)}],
        },
        {
            "service": "Networking (监控估算)",
            "category": "network",
            "gross": net_gross, "credits": net_cred, "net": round(max(0.0, net_gross + net_cred), 2),
            "usage_summary": f"网卡出站 {egress_gib:.2f} GiB（含内网，按 Standard Tier 估算）",
            "skus": [{"sku": "VM Network Egress (Estimated)", "usage": round(egress_gib, 2), "unit": "GiB", "gross": net_gross, "credits": net_cred, "net": round(max(0.0, net_gross + net_cred), 2)}],
        },
        {
            "service": "Cloud Run (监控估算)",
            "category": "cloud_run",
            "gross": cr_gross, "credits": cr_cred, "net": round(max(0.0, cr_gross + cr_cred), 2),
            "usage_summary": f"{int(cr_req):,} 次请求 · {int(cr_cpu):,} 秒",
            "skus": [
                {"sku": "Cloud Run Requests (Estimated)", "usage": int(cr_req), "unit": "requests", "gross": round((cr_req / 1_000_000.0) * 0.40, 2), "credits": round(-(min(cr_req, 2_000_000.0) / 1_000_000.0) * 0.40, 2), "net": 0.0},
                {"sku": "Cloud Run Instance Time (Estimated)", "usage": int(cr_cpu), "unit": "s", "gross": round(cr_cpu * 0.000024, 2), "credits": round(-min(cr_cpu, 180_000.0) * 0.000024, 2), "net": 0.0},
            ],
        },
        {
            "service": "Cloud Storage (监控估算)",
            "category": "storage",
            "gross": gcs_gross, "credits": gcs_cred, "net": round(max(0.0, gcs_gross + gcs_cred), 2),
            "usage_summary": f"存储总量 {gcs_gib:.2f} GiB",
            "skus": [{"sku": "GCS Total Bytes (Estimated)", "usage": round(gcs_gib, 2), "unit": "GiB", "gross": gcs_gross, "credits": gcs_cred, "net": round(max(0.0, gcs_gross + gcs_cred), 2)}],
        },
    ]

    warnings.insert(0, "当前账期 BigQuery 暂未同步，以下为基于 Cloud Monitoring 实时用量与公开单价的估算费用；BigQuery 同步后将自动切回精确账单。")

    return {
        "meta": {
            "project_id": GCP_PROJECT_ID or "unconfigured",
            "billing_period": month,
            "currency": DEFAULT_CURRENCY,
            "data_source": "monitoring_estimate",
            "last_updated": now.isoformat(),
            "warnings": warnings,
        },
        "summary": {
            "gross_cost": total_gross,
            "credits_total": total_cred,
            "net_cost": total_net,
            "credits_breakdown": {
                "free_tier": total_cred,
                "promotion": 0.0, "sustained_use": 0.0, "committed_use": 0.0, "other": 0.0,
            },
            "days_elapsed": days_elapsed,
            "days_in_month": days_in_month,
            "projected_net": round((total_net / days_elapsed) * days_in_month, 2),
        },
        "daily_trend": [],
        "services": [s for s in services if s["gross"] > 0 or s["usage_summary"]],
        "categories": {
            "network": {"gross": net_gross, "credits": net_cred, "net": round(max(0.0, net_gross + net_cred), 2), "metrics": [{"label": "VM 网卡发送流量", "value": f"{egress_gib:.2f} GiB"}]},
            "storage": {"gross": gcs_gross, "credits": gcs_cred, "net": round(max(0.0, gcs_gross + gcs_cred), 2), "metrics": [{"label": "GCS 存储总量", "value": f"{gcs_gib:.2f} GiB"}]},
            "cloud_run": {"gross": cr_gross, "credits": cr_cred, "net": round(max(0.0, cr_gross + cr_cred), 2), "metrics": [{"label": "Cloud Run 请求数", "value": f"{int(cr_req):,} 次"}, {"label": "计费实例时长", "value": f"{int(cr_cpu):,} 秒"}]},
            "compute": {"gross": vm_gross, "credits": vm_cred, "net": round(max(0.0, vm_gross + vm_cred), 2), "metrics": [{"label": "VM 实时运行时长", "value": f"{vm_h:.1f} 小时"}]},
        },
        "free_tier": free_tier,
    }


@functions_framework.http
def gcp_monitor(request):
    """Cloud Run Function 入口函数（并发查询 + 内存缓存 + 监控实时估算兜底）。"""
    headers = _cors_headers(request)

    if request.method == "OPTIONS":
        return ("", 204, headers)

    path = (request.path or "/").rstrip("/")
    if path.endswith("/health"):
        return _json_resp({
            "status": "ok",
            "project_id": GCP_PROJECT_ID or None,
            "bigquery_configured": bool(BILLING_BQ_TABLE),
            "auth_enabled": bool(API_KEY),
            "cache_ttl_seconds": CACHE_TTL_SECONDS,
        }, 200, headers)

    if API_KEY:
        auth = request.headers.get("Authorization", "")
        token = request.headers.get("X-API-Key") or (auth[7:].strip() if auth.lower().startswith("bearer ") else "")
        if token != API_KEY:
            return _json_resp({"error": "Invalid API key"}, 401, headers)

    month = (request.args.get("month") or datetime.now(timezone.utc).strftime("%Y-%m")).strip()
    if not MONTH_RE.match(month):
        return _json_resp({"error": "month 格式应为 YYYY-MM"}, 400, headers)

    force_refresh = request.args.get("refresh", "").lower() in ("1", "true", "yes")
    now_ts = time.time()
    if not force_refresh and CACHE_TTL_SECONDS > 0:
        cached = _CACHE.get(month)
        if cached and cached[0] > now_ts:
            return _json_resp(cached[1], 200, headers)

    warnings: list[str] = []
    bq_data = None
    mon_usage: dict[str, float] = {}

    # 并行执行 BigQuery（单条 SQL）与 Cloud Monitoring 查询
    with ThreadPoolExecutor(max_workers=2) as pool:
        bq_fut = pool.submit(_query_bigquery, month) if BILLING_BQ_TABLE else None
        mon_fut = pool.submit(_query_monitoring, month)

        if bq_fut is not None:
            try:
                bq_data = bq_fut.result(timeout=25)
            except Exception as exc:
                warnings.append(f"BigQuery 查询失败: {exc}")

        try:
            mon_usage, mon_warn = mon_fut.result(timeout=20)
            warnings.extend(mon_warn)
        except Exception as exc:
            warnings.append(f"Cloud Monitoring 查询超时: {type(exc).__name__}")

    free_tier = _build_free_tier((bq_data or {}).get("ft_usage", {}), mon_usage)

    if bq_data:
        payload = {
            "meta": {
                "project_id": GCP_PROJECT_ID or "unknown",
                "billing_period": month,
                "currency": bq_data["currency"],
                "data_source": "bigquery+monitoring" if mon_usage else "bigquery",
                "last_updated": datetime.now(timezone.utc).isoformat(),
                "warnings": warnings,
            },
            "summary": bq_data["summary"],
            "daily_trend": bq_data["daily_trend"],
            "services": bq_data["services"],
            "categories": bq_data["categories"],
            "free_tier": free_tier,
        }
    else:
        payload = _build_monitoring_estimate(month, mon_usage, free_tier, warnings)

    if CACHE_TTL_SECONDS > 0:
        _CACHE[month] = (time.time() + CACHE_TTL_SECONDS, payload)

    return _json_resp(payload, 200, headers)


# 兼容 GCP 控制台默认入口名 hello_http
hello_http = gcp_monitor
