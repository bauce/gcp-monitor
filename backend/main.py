from __future__ import annotations

import calendar
import json
import os
import re
from collections import defaultdict
from datetime import datetime, timezone
from typing import Any

import functions_framework
from google.cloud import bigquery, monitoring_v3

# ===== 环境变量（在 Cloud Run 函数配置页设置）=====
GCP_PROJECT_ID = os.getenv("GCP_PROJECT_ID", "").strip()
BILLING_BQ_TABLE = os.getenv("BILLING_BQ_TABLE", "").strip()  # project.dataset.gcp_billing_export_v1_XXXXXX
API_KEY = os.getenv("API_KEY", "").strip()                    # 留空则不校验密钥
CORS_ORIGINS = os.getenv("CORS_ORIGINS", "*").strip() or "*"
DEFAULT_CURRENCY = os.getenv("DEFAULT_CURRENCY", "USD").strip() or "USD"

MONTH_RE = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")
TABLE_RE = re.compile(r"^[A-Za-z0-9_\-]+\.[A-Za-z0-9_]+\.[A-Za-z0-9_]+$")

ALWAYS_FREE_QUOTAS = [
    ("cloud_run_requests", "Cloud Run 请求数", "Cloud Run", 2_000_000, "次", "每月 200 万次免费请求"),
    ("cloud_run_cpu", "Cloud Run vCPU 时长", "Cloud Run", 180_000, "vCPU-秒", "每月 180,000 vCPU-秒（Tier 1）"),
    ("cloud_run_mem", "Cloud Run 内存时长", "Cloud Run", 360_000, "GiB-秒", "每月 360,000 GiB-秒（Tier 1）"),
    ("gcs_storage", "Cloud Storage 标准存储", "存储", 5.0, "GiB-月", "US 区域每月免费 5 GiB"),
    ("gcs_class_a", "Cloud Storage Class A", "存储", 5_000, "次", "写入/列举每月免费 5,000 次"),
    ("gcs_class_b", "Cloud Storage Class B", "存储", 50_000, "次", "读取/下载每月免费 50,000 次"),
    ("gce_e2_micro", "Compute Engine e2-micro", "计算", 744.0, "小时", "US 区域每月 1 台免费"),
    ("gce_pd", "Compute Engine 标准磁盘", "存储", 30.0, "GiB-月", "30 GiB 标准永久性磁盘"),
    ("network_egress_na", "北美出站流量", "网络", 1.0, "GiB", "每月 1 GiB（不含中国大陆与澳大利亚）"),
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
    if any(w in s or w in k for w in ("network", "egress", "external ip", "nat", "cdn", "dns")):
        return "network"
    if any(w in s or w in k for w in ("storage", "persistent disk", "storage pd", "artifact registry")):
        return "storage"
    if any(w in s for w in ("compute engine", "kubernetes", "gke")):
        return "compute"
    return "other"


def _credit_bucket(ctype: str | None) -> str:
    t = (ctype or "").upper()
    if "FREE_TIER" in t:
        return "free_tier"
    if "PROMOTION" in t or "CREDIT" in t:
        return "promotion"
    if "SUSTAINED" in t:
        return "sustained_use"
    if "COMMITTED" in t:
        return "committed_use"
    return "other"


def _query_bigquery(month: str) -> dict[str, Any]:
    if not TABLE_RE.match(BILLING_BQ_TABLE):
        raise ValueError("BILLING_BQ_TABLE 格式应为 project.dataset.table")

    inv_month = month.replace("-", "")
    year, mon = map(int, month.split("-"))
    days_in_month = calendar.monthrange(year, mon)[1]
    client = bigquery.Client(project=GCP_PROJECT_ID or None)
    cfg = bigquery.QueryJobConfig(
        query_parameters=[bigquery.ScalarQueryParameter("m", "STRING", inv_month)]
    )

    daily_rows = list(client.query(f"""
        SELECT FORMAT_DATE('%Y-%m-%d', DATE(usage_start_time, 'UTC')) AS d,
               ANY_VALUE(currency) AS cur,
               ROUND(SUM(cost), 4) AS gross,
               ROUND(SUM(IFNULL((SELECT SUM(c.amount) FROM UNNEST(credits) c), 0)), 4) AS cred
        FROM `{BILLING_BQ_TABLE}` WHERE invoice.month = @m
        GROUP BY d ORDER BY d ASC
    """, job_config=cfg).result())

    credit_rows = list(client.query(f"""
        SELECT c.type AS ctype, ROUND(SUM(c.amount), 4) AS amt
        FROM `{BILLING_BQ_TABLE}`, UNNEST(credits) AS c
        WHERE invoice.month = @m GROUP BY ctype
    """, job_config=cfg).result())

    sku_rows = list(client.query(f"""
        SELECT IFNULL(service.description, 'Unknown') AS svc,
               IFNULL(sku.description, 'Unknown') AS sku,
               ANY_VALUE(usage.unit) AS unit,
               ROUND(SUM(usage.amount), 4) AS amt,
               ROUND(SUM(cost), 4) AS gross,
               ROUND(SUM(IFNULL((SELECT SUM(c.amount) FROM UNNEST(credits) c), 0)), 4) AS cred
        FROM `{BILLING_BQ_TABLE}` WHERE invoice.month = @m
        GROUP BY svc, sku ORDER BY gross DESC
    """, job_config=cfg).result())

    currency = DEFAULT_CURRENCY
    daily_trend, total_gross, total_cred = [], 0.0, 0.0
    for r in daily_rows:
        if r.cur:
            currency = r.cur
        g, c = float(r.gross or 0), float(r.cred or 0)
        total_gross += g
        total_cred += c
        daily_trend.append({"date": r.d, "gross": round(g, 2), "credits": round(c, 2), "net": round(g + c, 2)})

    cb = {"free_tier": 0.0, "promotion": 0.0, "sustained_use": 0.0, "committed_use": 0.0, "other": 0.0}
    for r in credit_rows:
        b = _credit_bucket(r.ctype)
        cb[b] = round(cb[b] + float(r.amt or 0), 2)

    svc_map: dict[str, dict[str, Any]] = {}
    cat_tot = defaultdict(lambda: {"gross": 0.0, "credits": 0.0, "net": 0.0, "metrics": []})
    ft_usage: dict[str, float] = defaultdict(float)

    for r in sku_rows:
        g, c, u_amt = float(r.gross or 0), float(r.cred or 0), float(r.amt or 0)
        n = g + c
        unit = r.unit or ""
        cat = _classify(r.svc, r.sku)
        cat_tot[cat]["gross"] += g
        cat_tot[cat]["credits"] += c
        cat_tot[cat]["net"] += n
        if len(cat_tot[cat]["metrics"]) < 4 and (u_amt > 0 or g > 0):
            cat_tot[cat]["metrics"].append({"label": r.sku[:32], "value": f"{u_amt:,.2f} {unit}".strip()})

        svc_entry = svc_map.setdefault(r.svc, {
            "service": r.svc, "category": _classify(r.svc),
            "gross": 0.0, "credits": 0.0, "net": 0.0, "usage_summary": "", "skus": []
        })
        svc_entry["gross"] += g
        svc_entry["credits"] += c
        svc_entry["net"] += n
        svc_entry["skus"].append({
            "sku": r.sku, "usage": round(u_amt, 3), "unit": unit,
            "gross": round(g, 2), "credits": round(c, 2), "net": round(n, 2),
        })

        sl, kl, ul = r.svc.lower(), r.sku.lower(), unit.lower()
        if "cloud run" in sl:
            if "request" in kl: ft_usage["cloud_run_requests"] += u_amt
            elif "cpu" in kl: ft_usage["cloud_run_cpu"] += u_amt
            elif "memory" in kl: ft_usage["cloud_run_mem"] += u_amt
        elif "cloud storage" in sl:
            if "standard storage" in kl: ft_usage["gcs_storage"] += u_amt / (1024**3 * 2_592_000) if "byte-seconds" in ul else u_amt
            elif "class a" in kl: ft_usage["gcs_class_a"] += u_amt
            elif "class b" in kl: ft_usage["gcs_class_b"] += u_amt
        elif "compute engine" in sl:
            if "e2" in kl and "micro" in kl and "hour" in ul: ft_usage["gce_e2_micro"] += u_amt
            elif "storage pd capacity" in kl and "standard" in kl: ft_usage["gce_pd"] += u_amt / (1024**3 * 2_592_000) if "byte-seconds" in ul else u_amt
        elif "egress" in kl:
            ft_usage["network_egress_na"] += u_amt / (1024**3) if ul == "bytes" else u_amt
        elif "artifact registry" in sl and "storage" in kl:
            ft_usage["artifact_registry"] += u_amt / (1024**3 * 2_592_000) if "byte-seconds" in ul else u_amt
        elif "bigquery" in sl and "analysis" in kl:
            ft_usage["bigquery_queries"] += u_amt / (1024**4) if ul == "bytes" else u_amt
        elif "logging" in sl and "log volume" in kl:
            ft_usage["cloud_logging"] += u_amt / (1024**3) if ul == "bytes" else u_amt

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
    usage, warnings = {}, []
    if not GCP_PROJECT_ID:
        return usage, ["未配置 GCP_PROJECT_ID，跳过 Cloud Monitoring 查询。"]

    year, mon = map(int, month.split("-"))
    start = datetime(year, mon, 1, tzinfo=timezone.utc)
    end = min(datetime(year, mon, calendar.monthrange(year, mon)[1], 23, 59, 59, tzinfo=timezone.utc), datetime.now(timezone.utc))
    if start >= end:
        return usage, warnings

    try:
        client = monitoring_v3.MetricServiceClient()
    except Exception as exc:
        return usage, [f"Cloud Monitoring 初始化失败: {exc}"]

    specs = [
        ("cloud_run_requests", "run.googleapis.com/request_count", False, 1.0),
        ("cloud_run_cpu", "run.googleapis.com/container/billable_instance_time", False, 1.0),
        ("gcs_storage", "storage.googleapis.com/storage/total_bytes", True, 1.0 / (1024**3)),
        ("network_egress_na", "compute.googleapis.com/instance/network/sent_bytes_count", False, 1.0 / (1024**3)),
        ("cloud_logging", "logging.googleapis.com/billing/bytes_ingested", False, 1.0 / (1024**3)),
    ]
    interval = monitoring_v3.TimeInterval({"start_time": start, "end_time": end})
    for key, metric, is_gauge, factor in specs:
        try:
            series = client.list_time_series(request={
                "name": f"projects/{GCP_PROJECT_ID}",
                "filter": f'metric.type = "{metric}"',
                "interval": interval,
                "view": monitoring_v3.ListTimeSeriesRequest.TimeSeriesView.FULL,
            })
            total = 0.0
            for ts in series:
                for pt in (ts.points[:1] if is_gauge else ts.points):
                    total += float(pt.value.int64_value or pt.value.double_value or 0.0)
            usage[key] = round(total * factor, 3)
        except Exception as exc:
            warnings.append(f"读取监控指标 {metric} 失败: {type(exc).__name__}")
    return usage, warnings


def _build_free_tier(bq_u: dict[str, float], mon_u: dict[str, float]) -> list[dict[str, Any]]:
    items = []
    for key, name, group, limit, unit, note in ALWAYS_FREE_QUOTAS:
        used = round(bq_u[key], 2) if bq_u.get(key, 0) > 0 else round(mon_u.get(key, 0.0), 2)
        pct = round((used / limit) * 100, 1) if limit > 0 else 0.0
        status = "exceeded" if pct >= 100 else ("warning" if pct >= 80 else "ok")
        items.append({"key": key, "name": name, "group": group, "used": used, "limit": limit, "unit": unit, "percent": pct, "status": status, "note": note})
    return items


@functions_framework.http
def gcp_monitor(request):
    """Cloud Run Function 入口函数（按需触发，无请求时自动缩容为 0）。"""
    headers = _cors_headers(request)

    # 处理浏览器 CORS 预检请求
    if request.method == "OPTIONS":
        return ("", 204, headers)

    # 1. 健康检查 (/health)
    path = (request.path or "/").rstrip("/")
    if path.endswith("/health"):
        return _json_resp({
            "status": "ok",
            "project_id": GCP_PROJECT_ID or None,
            "bigquery_configured": bool(BILLING_BQ_TABLE),
            "auth_enabled": bool(API_KEY),
        }, 200, headers)

    # 2. API Key 校验
    if API_KEY:
        auth = request.headers.get("Authorization", "")
        token = request.headers.get("X-API-Key") or (auth[7:].strip() if auth.lower().startswith("bearer ") else "")
        if token != API_KEY:
            return _json_resp({"error": "Invalid API key"}, 401, headers)

    # 3. 账期参数（默认当月）
    month = (request.args.get("month") or datetime.now(timezone.utc).strftime("%Y-%m")).strip()
    if not MONTH_RE.match(month):
        return _json_resp({"error": "month 格式应为 YYYY-MM"}, 400, headers)

    warnings: list[str] = []
    bq_data = None
    if BILLING_BQ_TABLE:
        try:
            bq_data = _query_bigquery(month)
        except Exception as exc:
            warnings.append(f"BigQuery 查询失败: {exc}")
    else:
        warnings.append("未配置 BILLING_BQ_TABLE，暂仅展示 Cloud Monitoring 实时用量。")

    mon_usage, mon_warn = _query_monitoring(month)
    warnings.extend(mon_warn)
    free_tier = _build_free_tier((bq_data or {}).get("ft_usage", {}), mon_usage)

    now = datetime.now(timezone.utc)
    if bq_data:
        return _json_resp({
            "meta": {
                "project_id": GCP_PROJECT_ID or "unknown",
                "billing_period": month,
                "currency": bq_data["currency"],
                "data_source": "bigquery+monitoring" if mon_usage else "bigquery",
                "last_updated": now.isoformat(),
                "warnings": warnings,
            },
            "summary": bq_data["summary"],
            "daily_trend": bq_data["daily_trend"],
            "services": bq_data["services"],
            "categories": bq_data["categories"],
            "free_tier": free_tier,
        }, 200, headers)

    year, mon = map(int, month.split("-"))
    days_in_month = calendar.monthrange(year, mon)[1]
    return _json_resp({
        "meta": {
            "project_id": GCP_PROJECT_ID or "unconfigured",
            "billing_period": month,
            "currency": DEFAULT_CURRENCY,
            "data_source": "monitoring_only",
            "last_updated": now.isoformat(),
            "warnings": warnings,
        },
        "summary": {
            "gross_cost": 0.0, "credits_total": 0.0, "net_cost": 0.0,
            "credits_breakdown": {"free_tier": 0.0, "promotion": 0.0, "sustained_use": 0.0, "committed_use": 0.0, "other": 0.0},
            "days_elapsed": now.day if (year == now.year and mon == now.month) else days_in_month,
            "days_in_month": days_in_month, "projected_net": 0.0,
        },
        "daily_trend": [],
        "services": [],
        "categories": {
            "network": {"gross": 0.0, "credits": 0.0, "net": 0.0, "metrics": [{"label": "Compute 出站流量", "value": f"{mon_usage.get('network_egress_na', 0):.2f} GiB"}]},
            "storage": {"gross": 0.0, "credits": 0.0, "net": 0.0, "metrics": [{"label": "GCS 存储总量", "value": f"{mon_usage.get('gcs_storage', 0):.2f} GiB"}]},
            "cloud_run": {"gross": 0.0, "credits": 0.0, "net": 0.0, "metrics": [{"label": "Cloud Run 请求数", "value": f"{int(mon_usage.get('cloud_run_requests', 0)):,} 次"}]},
            "compute": {"gross": 0.0, "credits": 0.0, "net": 0.0, "metrics": [{"label": "提示", "value": "配置 BILLING_BQ_TABLE 获取完整费用"}]},
        },
        "free_tier": free_tier,
    }, 200, headers)
