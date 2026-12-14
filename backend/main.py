from __future__ import annotations

import calendar
import hmac
import json
import logging
import os
import re
import threading
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from typing import Any

import functions_framework


def _parse_int_env(name: str, default: int, minimum: int = 0) -> int:
    raw = os.getenv(name, "").strip()
    if not raw:
        return default
    try:
        return max(minimum, int(raw))
    except ValueError:
        logging.warning("Invalid integer for env %s=%r, using default %d", name, raw, default)
        return default


# ===== 环境变量（在 Cloud Run 函数配置页设置）=====
GCP_PROJECT_ID = os.getenv("GCP_PROJECT_ID", "").strip()
BILLING_BQ_TABLE = os.getenv("BILLING_BQ_TABLE", "").strip()  # project.dataset.gcp_billing_export_v1_XXXXXX
API_KEY = os.getenv("API_KEY", "").strip()                    # 留空则不校验密钥
CORS_ORIGINS = os.getenv("CORS_ORIGINS", "*").strip() or "*"
DEFAULT_CURRENCY = os.getenv("DEFAULT_CURRENCY", "USD").strip() or "USD"
FILTER_BY_PROJECT = os.getenv("FILTER_BY_PROJECT", "false").lower() in ("1", "true", "yes")
CACHE_TTL_SECONDS = _parse_int_env("CACHE_TTL_SECONDS", 600, minimum=0)
CACHE_MAX_ENTRIES = 24

MONTH_RE = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")
TABLE_RE = re.compile(r"^[A-Za-z0-9_\-]+\.[A-Za-z0-9_]+\.[A-Za-z0-9_]+$")

# 内存缓存：{month: (expire_ts, payload)}
_CACHE: dict[str, tuple[float, dict[str, Any]]] = {}
_CACHE_LOCK = threading.Lock()
_CLIENT_LOCK = threading.Lock()

_BQ_CLIENT: Any = None
_MON_CLIENT: Any = None
_COMPUTE_SESSION: Any = None
_LOGGING_SESSION: Any = None
_CLOUD_RO_SESSION: Any = None

FREE_E2_REGIONS = {"us-west1", "us-central1", "us-east1"}

# 公开参考单价（USD，以 us-central1 为基准，其他区域按系数微调）
VM_HOURLY_USD = {
    "e2-micro": 0.0084,
    "e2-small": 0.0168,
    "e2-medium": 0.0335,
    "e2-standard-2": 0.0670,
    "e2-standard-4": 0.1340,
    "e2-standard-8": 0.2680,
    "e2-highmem-2": 0.0904,
    "e2-highmem-4": 0.1808,
    "e2-highmem-8": 0.3616,
    "e2-highcpu-2": 0.0495,
    "e2-highcpu-4": 0.0990,
    "e2-highcpu-8": 0.1980,
    "n2-standard-2": 0.0971,
    "n2-standard-4": 0.1942,
    "n2-standard-8": 0.3884,
    "n2-highmem-2": 0.1310,
    "n2-highmem-4": 0.2620,
    "n2-highcpu-2": 0.0717,
    "n2-highcpu-4": 0.1434,
    "n2d-standard-2": 0.0845,
    "n2d-standard-4": 0.1690,
    "n2d-standard-8": 0.3380,
    "t2d-standard-1": 0.0422,
    "t2d-standard-2": 0.0845,
    "t2d-standard-4": 0.1690,
    "t2a-standard-1": 0.0385,
    "t2a-standard-2": 0.0770,
    "t2a-standard-4": 0.1540,
    "c3-standard-4": 0.2088,
    "c3-standard-8": 0.4176,
    "c3d-standard-4": 0.1835,
    "c3d-standard-8": 0.3670,
    "n4-standard-2": 0.0947,
    "n4-standard-4": 0.1894,
    "f1-micro": 0.0076,
    "g1-small": 0.0257,
}

DISK_MONTHLY_USD_PER_GIB = {
    "pd-standard": 0.04,
    "pd-balanced": 0.10,
    "pd-ssd": 0.17,
    "pd-extreme": 0.125,
    "hyperdisk-balanced": 0.08,
}

ALWAYS_FREE_QUOTAS = [
    ("cloud_run_requests", "Cloud Run 请求数", "Cloud Run", 2_000_000, "次", "每月 200 万次免费请求"),
    ("cloud_run_cpu", "Cloud Run vCPU 时长", "Cloud Run", 180_000, "vCPU-秒", "每月 180,000 vCPU-秒（Tier 1）"),
    ("cloud_run_mem", "Cloud Run 内存时长", "Cloud Run", 360_000, "GiB-秒", "每月 360,000 GiB-秒（Tier 1）"),
    ("gcs_storage", "Cloud Storage 标准存储", "存储", 5.0, "GiB-月", "US 区域每月免费 5 GiB"),
    ("gcs_class_a", "Cloud Storage Class A", "存储", 5_000, "次", "写入/列举每月免费 5,000 次"),
    ("gcs_class_b", "Cloud Storage Class B", "存储", 50_000, "次", "读取/下载每月免费 50,000 次"),
    ("gce_e2_micro", "Compute Engine e2-micro", "计算", 744.0, "小时", "us-west1/us-central1/us-east1 每月 1 台免费"),
    ("gce_pd", "Compute Engine 标准磁盘", "存储", 30.0, "GiB-月", "30 GiB pd-standard 免费（Balanced/SSD 不免费）"),
    ("network_egress_na", "标准层级出站流量 (Standard Tier)", "网络", 200.0, "GiB", "Standard Tier 每月每区域免费 200 GiB（Premium 为 1 GiB）"),
    ("artifact_registry", "Artifact Registry 存储", "存储", 0.5, "GiB", "每月 0.5 GiB 免费存储"),
    ("bigquery_queries", "BigQuery 查询扫描量", "数据", 1.0, "TiB", "每月 1 TiB 免费查询"),
    ("cloud_logging", "Cloud Logging 日志摄取", "运维", 50.0, "GiB", "每项目每月前 50 GiB 免费"),
]

# 当月累计型指标（BigQuery 有延迟，合并当月视图时取 BigQuery 与实时监控的较大值）
CUMULATIVE_FREE_TIER_KEYS = {
    "cloud_run_requests",
    "cloud_run_cpu",
    "cloud_run_mem",
    "gcs_class_a",
    "gcs_class_b",
    "gce_e2_micro",
    "network_egress_na",
    "bigquery_queries",
    "cloud_logging",
}


def _cache_get(month: str, now_ts: float) -> dict[str, Any] | None:
    with _CACHE_LOCK:
        entry = _CACHE.get(month)
        if not entry:
            return None
        if entry[0] <= now_ts:
            _CACHE.pop(month, None)
            return None
        return entry[1]


def _cache_set(month: str, payload: dict[str, Any], ttl: int, now_ts: float | None = None) -> None:
    if ttl <= 0:
        return
    ts = now_ts if now_ts is not None else time.time()
    with _CACHE_LOCK:
        expired = [k for k, (exp, _) in _CACHE.items() if exp <= ts]
        for k in expired:
            _CACHE.pop(k, None)
        _CACHE[month] = (ts + ttl, payload)
        while len(_CACHE) > CACHE_MAX_ENTRIES:
            oldest_key = min(_CACHE, key=lambda k: _CACHE[k][0])
            _CACHE.pop(oldest_key, None)


def _get_bq_client():
    global _BQ_CLIENT
    if _BQ_CLIENT is None:
        with _CLIENT_LOCK:
            if _BQ_CLIENT is None:
                from google.cloud import bigquery
                _BQ_CLIENT = bigquery.Client(project=GCP_PROJECT_ID or None)
    return _BQ_CLIENT


def _get_monitoring_client():
    global _MON_CLIENT
    if _MON_CLIENT is None:
        with _CLIENT_LOCK:
            if _MON_CLIENT is None:
                from google.cloud import monitoring_v3
                _MON_CLIENT = monitoring_v3.MetricServiceClient()
    return _MON_CLIENT


def _get_compute_session():
    global _COMPUTE_SESSION
    if _COMPUTE_SESSION is None:
        with _CLIENT_LOCK:
            if _COMPUTE_SESSION is None:
                import google.auth
                from google.auth.transport.requests import AuthorizedSession
                creds, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/compute.readonly"])
                _COMPUTE_SESSION = AuthorizedSession(creds)
    return _COMPUTE_SESSION


def _get_logging_session():
    global _LOGGING_SESSION
    if _LOGGING_SESSION is None:
        with _CLIENT_LOCK:
            if _LOGGING_SESSION is None:
                import google.auth
                from google.auth.transport.requests import AuthorizedSession
                creds, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/logging.read"])
                _LOGGING_SESSION = AuthorizedSession(creds)
    return _LOGGING_SESSION


def _get_cloud_ro_session():
    global _CLOUD_RO_SESSION
    if _CLOUD_RO_SESSION is None:
        with _CLIENT_LOCK:
            if _CLOUD_RO_SESSION is None:
                import google.auth
                from google.auth.transport.requests import AuthorizedSession
                # Cloud Run Admin API v2 对只读接口也要求 cloud-platform scope，实际只读权限由 IAM 角色控制
                creds, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
                _CLOUD_RO_SESSION = AuthorizedSession(creds)
    return _CLOUD_RO_SESSION


def _extract_gcp_error(resp: Any) -> tuple[str, str]:
    """从 GCP REST 错误响应中提取 reason/status 与简短描述。"""
    try:
        err = (resp.json() or {}).get("error") or {}
    except Exception:
        return "", ""
    if not isinstance(err, dict):
        return "", ""
    reason = ""
    for detail in err.get("details") or []:
        if isinstance(detail, dict) and detail.get("reason"):
            reason = str(detail["reason"])
            break
    if not reason and err.get("status"):
        reason = str(err["status"])
    msg = str(err.get("message") or "").strip()[:120]
    return reason, msg


def _parse_k8s_cpu(raw: str | None) -> float:
    """解析 Kubernetes/Cloud Run CPU 规格（如 '1000m' -> 1.0, '2' -> 2.0）。"""
    s = (raw or "").strip()
    if not s:
        return 1.0
    try:
        if s.endswith("m"):
            val = float(s[:-1]) / 1000.0
        else:
            val = float(s)
        return val if val > 0 else 1.0
    except ValueError:
        return 1.0


def _parse_k8s_memory_gib(raw: str | None) -> float:
    """解析 Kubernetes/Cloud Run 内存规格并换算为 GiB（如 '512Mi' -> 0.5, '1Gi' -> 1.0）。"""
    s = (raw or "").strip()
    if not s:
        return 0.5
    m = re.match(r"^([0-9]+(?:\.[0-9]+)?)\s*([A-Za-z]*)$", s)
    if not m:
        return 0.5
    num = float(m.group(1))
    unit = m.group(2)
    factors = {
        "": 1.0 / (1024**3),
        "Ki": 1.0 / (1024**2),
        "Mi": 1.0 / 1024.0,
        "Gi": 1.0,
        "Ti": 1024.0,
        "K": 1e3 / (1024**3),
        "M": 1e6 / (1024**3),
        "G": 1e9 / (1024**3),
        "T": 1e12 / (1024**3),
    }
    factor = factors.get(unit)
    if factor is None or num <= 0:
        return 0.5
    return num * factor


def _classify_gcs_method(method: str) -> str | None:
    """将 Cloud Storage API method 分类为 class_a / class_b / None（免费操作如 delete）。"""
    m = (method or "").lower()
    if not m or "delete" in m or "cancel" in m:
        return None
    if any(w in m for w in ("write", "insert", "create", "list", "update", "patch", "compose", "rewrite", "copy", "set", "put", "post", "lock", "unlock", "restore")):
        return "class_a"
    if any(w in m for w in ("read", "get", "stat", "head", "test", "select")):
        return "class_b"
    return None


def _month_progress(month: str, now: datetime | None = None) -> tuple[int, int, float, float, bool]:
    """返回 (days_in_month, days_elapsed, elapsed_hours, month_ratio, is_current_month)。"""
    cur_now = now or datetime.now(timezone.utc)
    if cur_now.tzinfo is None:
        cur_now = cur_now.replace(tzinfo=timezone.utc)
    year, mon = map(int, month.split("-"))
    days_in_month = calendar.monthrange(year, mon)[1]

    if (year, mon) == (cur_now.year, cur_now.month):
        month_start = datetime(year, mon, 1, tzinfo=timezone.utc)
        elapsed_hours = max(1.0, (cur_now - month_start).total_seconds() / 3600.0)
        days_elapsed = max(1, cur_now.day)
        month_ratio = min(1.0, elapsed_hours / (days_in_month * 24.0))
        return days_in_month, days_elapsed, elapsed_hours, month_ratio, True
    if (year, mon) < (cur_now.year, cur_now.month):
        return days_in_month, days_in_month, days_in_month * 24.0, 1.0, False
    return days_in_month, 0, 0.0, 0.0, False


def _region_multiplier(region: str) -> float:
    r = (region or "").lower()
    if r in FREE_E2_REGIONS or r.startswith("us-"):
        return 1.0
    if r.startswith("europe-"):
        return 1.10
    if r.startswith("asia-east1") or r.startswith("asia-southeast1"):
        return 1.12
    if r.startswith("asia-northeast"):
        return 1.22
    if r.startswith("asia-"):
        return 1.18
    return 1.15


def _vm_hourly_price(machine_type: str, region: str, is_spot: bool) -> float:
    mt = (machine_type or "e2-micro").lower()
    base = VM_HOURLY_USD.get(mt)
    if base is None:
        # 未知机型按 vCPU 数量与系列（highmem/highcpu/standard）粗估
        m = re.search(r"-(\d+)$", mt)
        vcpus = int(m.group(1)) if m else 2
        per_vcpu = 0.052 if "highmem" in mt else (0.028 if "highcpu" in mt else 0.0335)
        base = vcpus * per_vcpu
    price = base * _region_multiplier(region)
    return price * 0.30 if is_spot else price


def _extract_ts_machine_type(ts: Any) -> str:
    """从 Cloud Monitoring TimeSeries 元数据中安全读取 machine_type。"""
    try:
        metadata = getattr(ts, "metadata", None)
        sys_labels = getattr(metadata, "system_labels", None) if metadata is not None else None
        if not sys_labels:
            return ""
        if isinstance(sys_labels, dict):
            return str(sys_labels.get("machine_type") or "")
        fields = getattr(sys_labels, "fields", None)
        if fields and "machine_type" in fields:
            val = fields["machine_type"]
            return str(getattr(val, "string_value", None) or val or "")
        if hasattr(sys_labels, "get"):
            return str(sys_labels.get("machine_type") or "")
    except Exception:
        return ""
    return ""


def _infer_machine_type(meta: dict[str, Any]) -> tuple[str, bool]:
    """根据监控元数据或 reserved_cores 推断机型；返回 (machine_type, is_inferred)。"""
    raw_mt = str(meta.get("machine_type") or "").strip()
    if raw_mt:
        return raw_mt.rsplit("/", 1)[-1], False
    try:
        cores = float(meta.get("reserved_cores") or 0.0)
    except (TypeError, ValueError):
        cores = 0.0
    if cores <= 0:
        return "e2-micro", True
    if cores <= 0.30:
        return "e2-micro", True
    if cores <= 0.75:
        return "e2-small", True
    if cores <= 1.5:
        return "e2-medium", True
    return f"e2-standard-{max(2, int(round(cores)))}", True


def _cors_headers(request) -> dict[str, str]:
    origin = (request.headers.get("Origin") or "").strip()
    allowed = [o.strip() for o in CORS_ORIGINS.split(",") if o.strip()]
    headers = {
        "Access-Control-Allow-Methods": "GET, OPTIONS",
        "Access-Control-Allow-Headers": "Content-Type, X-API-Key, Authorization",
        "Access-Control-Max-Age": "3600",
        "Content-Type": "application/json; charset=utf-8",
    }
    if "*" in allowed or not allowed:
        headers["Access-Control-Allow-Origin"] = "*"
    else:
        headers["Vary"] = "Origin"
        if origin in allowed:
            headers["Access-Control-Allow-Origin"] = origin
    return headers


def _extract_api_token(request) -> str:
    header_key = (request.headers.get("X-API-Key") or "").strip()
    if header_key:
        return header_key
    auth = (request.headers.get("Authorization") or "").strip()
    if auth.lower().startswith("bearer "):
        return auth[7:].strip()
    return ""


def _is_authorized(request) -> bool:
    if not API_KEY:
        return True
    token = _extract_api_token(request)
    if not token:
        return False
    return hmac.compare_digest(token, API_KEY)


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


def _query_compute_inventory() -> tuple[dict[str, Any] | None, list[str]]:
    """通过 Compute Engine REST API 读取真实 VM 机型/区域/Spot/外部IPv4/网络层级与磁盘类型容量。"""
    warnings: list[str] = []
    if not GCP_PROJECT_ID:
        return None, warnings

    try:
        session = _get_compute_session()
    except Exception as exc:
        return None, [f"Compute API 鉴权失败: {type(exc).__name__}"]

    base = f"https://compute.googleapis.com/compute/v1/projects/{GCP_PROJECT_ID}/aggregated"

    def _get(endpoint: str) -> dict[str, Any]:
        merged_items: dict[str, dict[str, Any]] = {}
        page_token: str | None = None
        for _ in range(20):
            params = {"pageToken": page_token} if page_token else None
            r = session.get(f"{base}/{endpoint}", params=params, timeout=10)
            if r.status_code == 403:
                raise PermissionError("403")
            r.raise_for_status()
            data = r.json()
            for scope, scope_data in (data.get("items") or {}).items():
                if scope not in merged_items:
                    merged_items[scope] = dict(scope_data)
                else:
                    for field in ("instances", "disks", "addresses"):
                        if field in scope_data:
                            merged_items[scope].setdefault(field, []).extend(scope_data.get(field) or [])
            page_token = data.get("nextPageToken")
            if not page_token:
                break
        return {"items": merged_items}

    try:
        with ThreadPoolExecutor(max_workers=3) as pool:
            f_inst = pool.submit(_get, "instances")
            f_disk = pool.submit(_get, "disks")
            f_addr = pool.submit(_get, "addresses")
            inst_raw = f_inst.result(timeout=15)
            disk_raw = f_disk.result(timeout=15)
            addr_raw = f_addr.result(timeout=15)
    except PermissionError:
        return None, ["服务账号缺少 roles/compute.viewer 权限，无法读取 VM 机型/磁盘/IPv4 精确配置，已回退基础估算。"]
    except Exception as exc:
        return None, [f"读取 Compute 资源配置失败: {type(exc).__name__}"]

    instances = []
    for scope_data in (inst_raw.get("items") or {}).values():
        for vm in scope_data.get("instances") or []:
            zone = (vm.get("zone") or "").rsplit("/", 1)[-1]
            region = "-".join(zone.split("-")[:-1]) if "-" in zone else zone
            mtype = (vm.get("machineType") or "").rsplit("/", 1)[-1]
            sched = vm.get("scheduling") or {}
            is_spot = bool(sched.get("preemptible") or str(sched.get("provisioningModel") or "").upper() == "SPOT")

            has_ext_ip = False
            net_tier = "PREMIUM"
            for nic in vm.get("networkInterfaces") or []:
                for ac in nic.get("accessConfigs") or []:
                    if ac.get("natIP") or ac.get("type") == "ONE_TO_ONE_NAT":
                        has_ext_ip = True
                        net_tier = (ac.get("networkTier") or "PREMIUM").upper()

            instances.append({
                "id": str(vm.get("id") or ""),
                "name": vm.get("name") or "",
                "region": region,
                "machine_type": mtype,
                "status": vm.get("status") or "",
                "is_spot": is_spot,
                "has_ext_ip": has_ext_ip,
                "network_tier": net_tier,
            })

    disks = []
    for scope_data in (disk_raw.get("items") or {}).values():
        for d in scope_data.get("disks") or []:
            zone = (d.get("zone") or "").rsplit("/", 1)[-1]
            region = "-".join(zone.split("-")[:-1]) if "-" in zone else zone
            dtype = (d.get("type") or "pd-standard").rsplit("/", 1)[-1]
            disks.append({
                "name": d.get("name") or "",
                "region": region,
                "disk_type": dtype,
                "size_gb": float(d.get("sizeGb") or 0),
            })

    unused_static_ips = 0
    for scope_data in (addr_raw.get("items") or {}).values():
        for addr in scope_data.get("addresses") or []:
            if addr.get("status") == "RESERVED" and addr.get("addressType", "EXTERNAL") == "EXTERNAL":
                unused_static_ips += 1

    return {
        "instances": instances,
        "disks": disks,
        "unused_static_ips": unused_static_ips,
    }, warnings


def _parse_audit_insert_entries(entries: list[dict[str, Any]]) -> dict[str, dict[Any, dict[str, Any]]]:
    """解析 Cloud Logging Admin Activity 中 compute.instances.insert/bulkInsert 记录（按新到旧，并通过 operation.id 关联首尾条目）。"""
    op_to_id: dict[str, str] = {}
    for entry in entries or []:
        op_id = str((entry.get("operation") or {}).get("id") or "")
        if not op_id or op_id in op_to_id:
            continue
        proto = entry.get("protoPayload") or {}
        resp = proto.get("response") or {}
        res_labels = (entry.get("resource") or {}).get("labels") or {}
        cand_id = str(res_labels.get("instance_id") or resp.get("targetId") or "")
        if cand_id and cand_id != "0":
            op_to_id[op_id] = cand_id

    by_id: dict[str, dict[str, Any]] = {}
    by_name_zone: dict[tuple[str, str], dict[str, Any]] = {}
    by_name: dict[str, dict[str, Any]] = {}

    for entry in entries or []:
        proto = entry.get("protoPayload") or {}
        req = proto.get("request") or {}
        resp = proto.get("response") or {}
        res_labels = (entry.get("resource") or {}).get("labels") or {}

        inst_props = req.get("instanceProperties") or {}
        mtype = str(req.get("machineType") or inst_props.get("machineType") or "").rsplit("/", 1)[-1]
        if not mtype:
            continue

        name = str(req.get("name") or "")
        op_id = str((entry.get("operation") or {}).get("id") or "")
        inst_id = str(res_labels.get("instance_id") or resp.get("targetId") or "")
        if not inst_id or inst_id == "0":
            inst_id = op_to_id.get(op_id, "")
        zone = str(res_labels.get("zone") or (req.get("zone") or "").rsplit("/", 1)[-1] or "")
        region = "-".join(zone.split("-")[:-1]) if "-" in zone else zone

        sched = req.get("scheduling") or inst_props.get("scheduling") or {}
        is_spot = bool(sched.get("preemptible") or str(sched.get("provisioningModel") or "").upper() == "SPOT")

        has_ext_ip = False
        net_tier = "PREMIUM"
        for nic in (req.get("networkInterfaces") or inst_props.get("networkInterfaces") or []):
            for ac in nic.get("accessConfigs") or []:
                has_ext_ip = True
                net_tier = str(ac.get("networkTier") or "PREMIUM").upper()

        cfg = {
            "machine_type": mtype,
            "is_spot": is_spot,
            "has_ext_ip": has_ext_ip,
            "network_tier": net_tier,
            "region": region,
        }
        if inst_id and inst_id not in by_id:
            by_id[inst_id] = cfg
        if name and zone and (name, zone) not in by_name_zone:
            by_name_zone[(name, zone)] = cfg
        if name and name not in by_name:
            by_name[name] = cfg

    return {"by_id": by_id, "by_name_zone": by_name_zone, "by_name": by_name}


def _query_deleted_vm_audit_configs(
    missing_ids: list[str],
    missing_names: list[str],
) -> tuple[dict[str, dict[Any, dict[str, Any]]] | None, list[str]]:
    """从 Cloud Logging Admin Activity 审计日志还原已删除 VM 的真实机型、Spot 属性与外部 IPv4 配置。"""
    if not GCP_PROJECT_ID or (not missing_ids and not missing_names):
        return None, []

    try:
        session = _get_logging_session()
    except Exception as exc:
        logging.warning("Logging session init failed: %s", exc)
        return None, []

    clean_ids = [s for s in (re.sub(r"[^A-Za-z0-9_\-.]", "", x) for x in missing_ids) if s]
    clean_names = [s for s in (re.sub(r"[^A-Za-z0-9_\-.]", "", x) for x in missing_names) if s]
    if not clean_ids and not clean_names:
        return None, []

    since_iso = (datetime.now(timezone.utc) - timedelta(days=365)).strftime("%Y-%m-%dT%H:%M:%SZ")
    filters = [
        f'logName="projects/{GCP_PROJECT_ID}/logs/cloudaudit.googleapis.com%2Factivity"',
        f'timestamp>="{since_iso}"',
        'protoPayload.methodName=~"compute\\.instances\\.(insert|bulkInsert)$"',
    ]
    targets: list[str] = []
    for i in clean_ids:
        targets.append(f'resource.labels.instance_id="{i}"')
        targets.append(f'protoPayload.response.targetId="{i}"')
    for n in clean_names:
        targets.append(f'protoPayload.request.name="{n}"')
    if 0 < len(targets) <= 30:
        filters.append("(" + " OR ".join(targets) + ")")

    body = {
        "resourceNames": [f"projects/{GCP_PROJECT_ID}"],
        "filter": " AND ".join(filters),
        "orderBy": "timestamp desc",
        "pageSize": 200,
    }
    try:
        r = session.post("https://logging.googleapis.com/v2/entries:list", json=body, timeout=10)
        if r.status_code == 403:
            return None, ["服务账号未授予 roles/logging.viewer，已删除实例无法从审计日志还原 Spot 折扣与精确机型，已按监控核心数估算。"]
        r.raise_for_status()
        entries = r.json().get("entries") or []
    except Exception as exc:
        logging.warning("Audit log query failed: %s", exc)
        return None, []

    return _parse_audit_insert_entries(entries), []


def _query_cloud_run_specs() -> tuple[dict[str, Any] | None, list[str]]:
    """通过 Cloud Run v2 API 自动读取各服务的真实 vCPU 与内存配置。"""
    if not GCP_PROJECT_ID:
        return None, []

    try:
        session = _get_cloud_ro_session()
    except Exception as exc:
        logging.warning("Cloud Run spec auth failed: %s", exc)
        return None, [f"Cloud Run 服务规格鉴权失败: {type(exc).__name__}"]

    url = f"https://run.googleapis.com/v2/projects/{GCP_PROJECT_ID}/locations/-/services"
    by_loc_svc: dict[tuple[str, str], dict[str, float]] = {}
    by_svc: dict[str, dict[str, float]] = {}
    service_count = 0
    page_token: str | None = None

    try:
        for _ in range(10):
            params = {"pageToken": page_token} if page_token else None
            r = session.get(url, params=params, timeout=10)
            if r.status_code == 403:
                reason, msg = _extract_gcp_error(r)
                logging.warning("Cloud Run specs 403 (%s): %s", reason, msg)
                if reason == "SERVICE_DISABLED":
                    return None, ["项目未启用 Cloud Run Admin API (run.googleapis.com)，无法读取精确 vCPU/内存规格。"]
                return None, ["缺少 Cloud Run 只读权限，无法自动读取各服务精确 vCPU/内存规格（当前按默认 1 vCPU / 0.5 GiB 估算），请为服务账号授权 roles/run.viewer 后重试。"]
            if not getattr(r, "ok", 200 <= r.status_code < 300):
                reason, msg = _extract_gcp_error(r)
                logging.warning("Cloud Run specs HTTP %s (%s): %s", r.status_code, reason, msg)
                return None, [f"读取 Cloud Run 服务规格失败: HTTP {r.status_code} ({reason or 'ERROR'})"]
            data = r.json()
            for svc_obj in data.get("services") or []:
                full_name = str(svc_obj.get("name") or "")
                parts = full_name.split("/")
                loc = parts[3] if len(parts) >= 6 and parts[2] == "locations" else ""
                svc_name = parts[-1] if parts else ""
                if not svc_name:
                    continue
                containers = ((svc_obj.get("template") or {}).get("containers") or [])
                cpu_total = 0.0
                mem_total = 0.0
                for c in containers:
                    limits = ((c.get("resources") or {}).get("limits") or {})
                    cpu_total += _parse_k8s_cpu(limits.get("cpu"))
                    mem_total += _parse_k8s_memory_gib(limits.get("memory"))
                if cpu_total <= 0:
                    cpu_total = 1.0
                if mem_total <= 0:
                    mem_total = 0.5
                spec = {"cpu": round(cpu_total, 4), "mem_gib": round(mem_total, 4)}
                if loc:
                    by_loc_svc[(loc, svc_name)] = spec
                by_svc[svc_name] = spec
                service_count += 1
            page_token = data.get("nextPageToken")
            if not page_token:
                break
    except Exception as exc:
        logging.warning("Cloud Run specs query failed: %s", exc)
        return None, [f"读取 Cloud Run 服务规格失败: {type(exc).__name__}"]

    return {
        "by_loc_svc": by_loc_svc,
        "by_svc": by_svc,
        "service_count": service_count,
    }, []


def _query_artifact_registry_storage() -> tuple[dict[str, Any] | None, list[str]]:
    """通过 Artifact Registry API 读取项目下所有镜像/包仓库的存储大小（支持位置通配符失败后按区域回退）。"""
    if not GCP_PROJECT_ID:
        return None, []

    try:
        session = _get_cloud_ro_session()
    except Exception as exc:
        logging.warning("Artifact Registry auth failed: %s", exc)
        return None, [f"Artifact Registry 鉴权失败: {type(exc).__name__}"]

    def _list_repos_in_location(loc: str) -> tuple[int, int, str | None, str | None]:
        """返回 (total_bytes, repo_count, error_kind, error_msg)。error_kind 为 None 表示成功。"""
        url = f"https://artifactregistry.googleapis.com/v1/projects/{GCP_PROJECT_ID}/locations/{loc}/repositories"
        loc_bytes = 0
        loc_count = 0
        page_token: str | None = None
        for _ in range(10):
            params = {"pageToken": page_token} if page_token else None
            r = session.get(url, params=params, timeout=10)
            if r.status_code == 403:
                reason, msg = _extract_gcp_error(r)
                logging.warning("Artifact Registry 403 (%s) at %s: %s", reason, loc, msg)
                if reason == "SERVICE_DISABLED":
                    return 0, 0, "disabled", "项目未启用 Artifact Registry API (artifactregistry.googleapis.com)，无法读取镜像仓库存储。"
                return 0, 0, "forbidden", "缺少 Artifact Registry 只读权限，无法实时读取镜像仓库存储大小，请为服务账号授权 roles/artifactregistry.reader 后重试。"
            if r.status_code in (400, 404):
                reason, msg = _extract_gcp_error(r)
                logging.warning("Artifact Registry %s (%s) at %s: %s", r.status_code, reason, loc, msg)
                return 0, 0, f"http_{r.status_code}", f"HTTP {r.status_code} ({reason or 'INVALID'})"
            if not getattr(r, "ok", 200 <= r.status_code < 300):
                reason, msg = _extract_gcp_error(r)
                logging.warning("Artifact Registry HTTP %s (%s) at %s: %s", r.status_code, reason, loc, msg)
                return 0, 0, "http_err", f"读取 Artifact Registry 存储失败: HTTP {r.status_code} ({reason or 'ERROR'})"
            data = r.json()
            for repo in data.get("repositories") or []:
                loc_bytes += int(repo.get("sizeBytes") or 0)
                loc_count += 1
            page_token = data.get("nextPageToken")
            if not page_token:
                break
        return loc_bytes, loc_count, None, None

    try:
        total_bytes, repo_count, err_kind, err_msg = _list_repos_in_location("-")
        if err_kind is None:
            return {"storage_gib": round(total_bytes / (1024**3), 3), "repo_count": repo_count}, []
        if err_kind in ("disabled", "forbidden", "http_err"):
            return None, [err_msg] if err_msg else []

        # locations/- 返回 400/404 时，先列举可用 locations 再并发汇总各区域仓库
        loc_url = f"https://artifactregistry.googleapis.com/v1/projects/{GCP_PROJECT_ID}/locations"
        loc_ids: list[str] = []
        loc_token: str | None = None
        for _ in range(5):
            params = {"pageToken": loc_token} if loc_token else None
            lr = session.get(loc_url, params=params, timeout=10)
            if lr.status_code == 403:
                reason, msg = _extract_gcp_error(lr)
                logging.warning("Artifact Registry locations 403 (%s): %s", reason, msg)
                if reason == "SERVICE_DISABLED":
                    return None, ["项目未启用 Artifact Registry API (artifactregistry.googleapis.com)，无法读取镜像仓库存储。"]
                return None, ["缺少 Artifact Registry 只读权限，无法实时读取镜像仓库存储大小，请为服务账号授权 roles/artifactregistry.reader 后重试。"]
            if not getattr(lr, "ok", 200 <= lr.status_code < 300):
                reason, msg = _extract_gcp_error(lr)
                logging.warning("Artifact Registry locations HTTP %s (%s): %s", lr.status_code, reason, msg)
                return None, [f"读取 Artifact Registry 存储失败: HTTP {lr.status_code} ({reason or 'ERROR'})"]
            ldata = lr.json()
            for loc_obj in ldata.get("locations") or []:
                lid = str(loc_obj.get("locationId") or str(loc_obj.get("name") or "").rsplit("/", 1)[-1])
                if lid:
                    loc_ids.append(lid)
            loc_token = ldata.get("nextPageToken")
            if not loc_token:
                break

        if not loc_ids:
            return {"storage_gib": 0.0, "repo_count": 0}, []

        agg_bytes = 0
        agg_count = 0
        with ThreadPoolExecutor(max_workers=min(10, len(loc_ids))) as pool:
            for b, cnt, k, m in pool.map(_list_repos_in_location, loc_ids):
                if k in ("disabled", "forbidden"):
                    return None, [m] if m else []
                if k is None:
                    agg_bytes += b
                    agg_count += cnt
        return {"storage_gib": round(agg_bytes / (1024**3), 3), "repo_count": agg_count}, []
    except Exception as exc:
        logging.warning("Artifact Registry query failed: %s", exc)
        return None, [f"读取 Artifact Registry 存储失败: {type(exc).__name__}"]


def _process_bigquery_rows(
    rows: list[Any],
    month: str,
    now: datetime | None = None,
) -> dict[str, Any] | None:
    """将 BigQuery 账单聚合行整理为前端标准数据结构。"""
    if not rows:
        return None

    days_in_month, days_elapsed, elapsed_hours, _, is_current_month = _month_progress(month, now)
    first_day = f"{month}-01"
    last_day = f"{month}-{days_in_month:02d}"

    currency = DEFAULT_CURRENCY
    daily_map: dict[str, dict[str, Any]] = defaultdict(lambda: {"gross": 0.0, "credits": 0.0, "items": {}})
    sku_map: dict[tuple[str, str], dict[str, Any]] = {}
    cb = {"free_tier": 0.0, "promotion": 0.0, "sustained_use": 0.0, "committed_use": 0.0, "other": 0.0}
    total_gross = 0.0
    total_cred = 0.0
    max_export_dt: datetime | None = None

    for r in rows:
        raw_et = getattr(r, "max_export_time", None)
        et_dt: datetime | None = None
        if isinstance(raw_et, datetime):
            et_dt = raw_et if raw_et.tzinfo is not None else raw_et.replace(tzinfo=timezone.utc)
        elif isinstance(raw_et, str) and raw_et.strip():
            try:
                et_dt = datetime.fromisoformat(raw_et.strip().replace("Z", "+00:00"))
                if et_dt.tzinfo is None:
                    et_dt = et_dt.replace(tzinfo=timezone.utc)
            except ValueError:
                et_dt = None
        if et_dt is not None and (max_export_dt is None or et_dt > max_export_dt):
            max_export_dt = et_dt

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

        bucket_day = str(r.d or "")
        target_day: str | None = None
        if bucket_day < first_day:
            if abs(g) > 0 or abs(c) > 0:
                target_day = first_day
        elif bucket_day > last_day:
            if abs(g) > 0 or abs(c) > 0:
                target_day = last_day
        else:
            target_day = bucket_day

        if target_day is not None:
            day_entry = daily_map[target_day]
            day_entry["gross"] += g
            day_entry["credits"] += c
            day_item = day_entry["items"].setdefault(
                (r.svc, r.sku),
                {"service": r.svc, "sku": r.sku, "unit": r.unit or "", "usage": 0.0, "gross": 0.0, "credits": 0.0},
            )
            day_item["usage"] += float(r.amt or 0.0)
            day_item["gross"] += g
            day_item["credits"] += c

        key = (r.svc, r.sku)
        item = sku_map.setdefault(
            key,
            {"svc": r.svc, "sku": r.sku, "unit": r.unit or "", "amt": 0.0, "gross": 0.0, "cred": 0.0, "c_free": 0.0},
        )
        item["amt"] += float(r.amt or 0.0)
        item["gross"] += g
        item["cred"] += c
        item["c_free"] += cf

    daily_trend = []
    for d, v in sorted(daily_map.items()):
        raw_details = [
            it for it in v["items"].values()
            if abs(it["gross"]) > 0 or abs(it["credits"]) > 0 or it["usage"] > 0
        ]
        raw_details.sort(key=lambda it: (abs(it["gross"]), abs(it["credits"]), it["usage"]), reverse=True)
        details = [
            {
                "service": it["service"],
                "sku": it["sku"],
                "usage": round(it["usage"], 3),
                "unit": it["unit"],
                "gross": round(it["gross"], 2),
                "credits": round(it["credits"], 2),
                "net": round(it["gross"] + it["credits"], 2),
            }
            for it in raw_details[:15]
        ]
        daily_trend.append({
            "date": d,
            "gross": round(v["gross"], 2),
            "credits": round(v["credits"], 2),
            "net": round(v["gross"] + v["credits"], 2),
            "details": details,
        })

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
        if len(cat_tot[cat]["metrics"]) < 6 and (u_amt > 0 or g > 0):
            cat_tot[cat]["metrics"].append({"label": sku, "value": f"{u_amt:,.2f} {unit}".strip()})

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
            elif "preemptible" not in kl and "spot" not in kl:
                if "micro" in kl and ("core" in kl or "instance" in kl):
                    hrs = u_amt / 3600.0 if ul in ("s", "sec", "second", "seconds") else u_amt
                    ft_usage["gce_e2_micro"] += hrs
                elif "e2 instance core" in kl and item["c_free"] < 0 and g > 0:
                    # GCP 账单中 e2-micro 的核心 SKU 通常为 "E2 Instance Core running in Americas"（vCPU-小时，0.25 vCPU/实例）
                    # 按 FREE_TIER 抵扣占比反推免费 e2-micro 实例小时数，避免混入同区域付费 E2 实例
                    hrs = u_amt / 3600.0 if ul in ("s", "sec", "second", "seconds") else u_amt
                    free_ratio = min(1.0, abs(item["c_free"]) / g)
                    ft_usage["gce_e2_micro"] += (hrs * free_ratio) / 0.25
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

    total_net = round(total_gross + total_cred, 2)
    if is_current_month:
        effective_days = max(1.0, elapsed_hours / 24.0)
        projected_net = round((total_net / effective_days) * days_in_month, 2) if daily_trend else 0.0
    elif days_elapsed == days_in_month:
        projected_net = total_net
    else:
        projected_net = 0.0

    return {
        "currency": currency,
        "summary": {
            "gross_cost": round(total_gross, 2),
            "credits_total": round(total_cred, 2),
            "net_cost": total_net,
            "credits_breakdown": cb,
            "days_elapsed": days_elapsed,
            "days_in_month": days_in_month,
            "projected_net": projected_net,
        },
        "daily_trend": daily_trend,
        "services": services,
        "categories": categories,
        "ft_usage": dict(ft_usage),
        "bq_last_updated": max_export_dt.isoformat() if max_export_dt else None,
    }


def _query_bigquery(month: str) -> dict[str, Any] | None:
    """单次 BigQuery SQL 同时汇总日趋势、抵扣分类、服务/SKU 用量（使用分区裁剪与互斥抵扣分类）。"""
    from google.cloud import bigquery

    if not TABLE_RE.match(BILLING_BQ_TABLE):
        raise ValueError("BILLING_BQ_TABLE 格式应为 project.dataset.table")

    inv_month = month.replace("-", "")
    year, mon = map(int, month.split("-"))
    month_start = datetime(year, mon, 1, tzinfo=timezone.utc)
    next_month_start = datetime(year + 1, 1, 1, tzinfo=timezone.utc) if mon == 12 else datetime(year, mon + 1, 1, tzinfo=timezone.utc)
    p_start = month_start - timedelta(days=3)
    p_end = next_month_start + timedelta(days=15)

    client = _get_bq_client()
    proj_where = "AND project.id = @pid" if (FILTER_BY_PROJECT and GCP_PROJECT_ID) else ""
    params = [
        bigquery.ScalarQueryParameter("m", "STRING", inv_month),
        bigquery.ScalarQueryParameter("p_start", "TIMESTAMP", p_start),
        bigquery.ScalarQueryParameter("p_end", "TIMESTAMP", p_end),
    ]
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
          ROUND(SUM(IFNULL((SELECT SUM(IF(
            NOT (UPPER(c.type) LIKE '%FREE_TIER%' OR UPPER(c.type) LIKE '%SUSTAINED%' OR UPPER(c.type) LIKE '%COMMITTED%')
            AND (UPPER(c.type) LIKE '%PROMOTION%' OR UPPER(c.type) LIKE '%CREDIT%'),
            c.amount, 0)) FROM UNNEST(credits) c), 0)), 6) AS c_promo,
          ROUND(SUM(IFNULL((SELECT SUM(IF(
            NOT (UPPER(c.type) LIKE '%FREE_TIER%') AND UPPER(c.type) LIKE '%SUSTAINED%',
            c.amount, 0)) FROM UNNEST(credits) c), 0)), 6) AS c_sud,
          ROUND(SUM(IFNULL((SELECT SUM(IF(
            NOT (UPPER(c.type) LIKE '%FREE_TIER%' OR UPPER(c.type) LIKE '%SUSTAINED%') AND UPPER(c.type) LIKE '%COMMITTED%',
            c.amount, 0)) FROM UNNEST(credits) c), 0)), 6) AS c_cud,
          MAX(export_time) AS max_export_time
        FROM `{BILLING_BQ_TABLE}`
        WHERE invoice.month = @m
          AND export_time >= @p_start
          AND export_time < @p_end
          {proj_where}
        GROUP BY d, svc, sku
        ORDER BY d ASC
    """
    rows = list(client.query(sql, job_config=cfg).result())
    return _process_bigquery_rows(rows, month)


def _query_monitoring(month: str) -> dict[str, Any]:
    """服务端按天聚合（86400s）并行拉取 Cloud Monitoring 实时指标（含 GCS Class A/B、BigQuery 扫描量与 API 调用次数）。"""
    usage: dict[str, float] = {}
    vm_uptime_by_id: dict[str, float] = {}
    vm_egress_by_id: dict[str, float] = {}
    vm_meta_by_id: dict[str, dict[str, Any]] = {}
    cr_time_by_svc: dict[tuple[str, str], float] = {}
    api_usage: dict[str, Any] = {"total_requests": 0, "total_errors": 0, "services": []}
    warnings: list[str] = []

    def _empty_result() -> dict[str, Any]:
        return {
            "usage": usage,
            "vm_uptime_by_id": vm_uptime_by_id,
            "vm_egress_by_id": vm_egress_by_id,
            "vm_meta_by_id": vm_meta_by_id,
            "cr_time_by_svc": cr_time_by_svc,
            "api_usage": api_usage,
            "warnings": warnings,
        }

    if not GCP_PROJECT_ID:
        warnings.append("未配置 GCP_PROJECT_ID，跳过 Cloud Monitoring 查询。")
        return _empty_result()

    year, mon = map(int, month.split("-"))
    start = datetime(year, mon, 1, tzinfo=timezone.utc)
    end = min(datetime(year, mon, calendar.monthrange(year, mon)[1], 23, 59, 59, tzinfo=timezone.utc), datetime.now(timezone.utc))
    if start >= end:
        return _empty_result()

    try:
        from google.cloud import monitoring_v3
        client = _get_monitoring_client()
    except Exception as exc:
        warnings.append(f"Cloud Monitoring 初始化失败: {type(exc).__name__}")
        return _empty_result()

    specs = [
        ("cloud_run_requests", "run.googleapis.com/request_count", "sum", 1.0),
        ("cloud_run_instance_time", "run.googleapis.com/container/billable_instance_time", "sum", 1.0),
        ("gcs_storage", "storage.googleapis.com/storage/total_bytes", "mean", 1.0 / (1024**3)),
        ("gcs_ops", "storage.googleapis.com/api/request_count", "sum", 1.0),
        ("gcs_egress_gib", "storage.googleapis.com/network/sent_bytes_count", "sum", 1.0 / (1024**3)),
        ("gce_uptime_total", "compute.googleapis.com/instance/uptime", "sum", 1.0 / 3600.0),
        ("network_egress_na", "compute.googleapis.com/instance/network/sent_bytes_count", "sum", 1.0 / (1024**3)),
        ("cloud_logging", "logging.googleapis.com/billing/bytes_ingested", "sum", 1.0 / (1024**3)),
        ("gce_reserved_cores", "compute.googleapis.com/instance/cpu/reserved_cores", "max", 1.0),
        ("bigquery_queries", "bigquery.googleapis.com/query/scanned_bytes_billed", "sum", 1.0 / (1024**4)),
        ("gcp_api_requests", "serviceruntime.googleapis.com/api/request_count", "sum", 1.0),
    ]
    interval = monitoring_v3.TimeInterval({"start_time": start, "end_time": end})

    def _fetch_one(spec):
        key, metric, mode, factor = spec
        if mode == "mean":
            aligner = monitoring_v3.Aggregation.Aligner.ALIGN_MEAN
        elif mode == "max":
            aligner = monitoring_v3.Aggregation.Aligner.ALIGN_MAX
        else:
            aligner = monitoring_v3.Aggregation.Aligner.ALIGN_SUM
        agg = monitoring_v3.Aggregation(
            {
                "alignment_period": {"seconds": 86400},
                "per_series_aligner": aligner,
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
        per_vm: dict[str, float] = {}
        per_vm_meta: dict[str, dict[str, Any]] = {}
        extra: dict[str, Any] = {}

        for ts in series:
            pts = ts.points[:1] if mode == "mean" else ts.points
            if mode == "max":
                vals = [float(pt.value.int64_value or pt.value.double_value or 0.0) for pt in pts]
                s_val = max(vals) if vals else 0.0
            else:
                s_val = sum(float(pt.value.int64_value or pt.value.double_value or 0.0) for pt in pts)
            total += s_val

            if key in ("gce_uptime_total", "network_egress_na", "gce_reserved_cores"):
                inst_id = str(ts.resource.labels.get("instance_id") or "")
                inst_name = str(ts.metric.labels.get("instance_name") or "")
                vm_key = inst_id or inst_name
                if vm_key:
                    if mode == "max":
                        per_vm[vm_key] = max(per_vm.get(vm_key, 0.0), s_val * factor)
                    else:
                        per_vm[vm_key] = per_vm.get(vm_key, 0.0) + (s_val * factor)
                    zone = str(ts.resource.labels.get("zone") or "")
                    region = "-".join(zone.split("-")[:-1]) if "-" in zone else zone
                    mtype = _extract_ts_machine_type(ts)
                    entry = per_vm_meta.setdefault(vm_key, {})
                    if inst_id and not entry.get("id"):
                        entry["id"] = inst_id
                    if inst_name and not entry.get("name"):
                        entry["name"] = inst_name
                    if zone and not entry.get("zone"):
                        entry["zone"] = zone
                    if region and not entry.get("region"):
                        entry["region"] = region
                    if mtype and not entry.get("machine_type"):
                        entry["machine_type"] = mtype
                    if key == "gce_reserved_cores":
                        entry["reserved_cores"] = max(float(entry.get("reserved_cores") or 0.0), s_val * factor)
            elif key == "cloud_run_instance_time":
                loc = str(ts.resource.labels.get("location") or "")
                svc = str(ts.resource.labels.get("service_name") or ts.resource.labels.get("configuration_name") or "unknown")
                cr_map = extra.setdefault("cr_time", {})
                cr_map[(loc, svc)] = cr_map.get((loc, svc), 0.0) + (s_val * factor)
            elif key == "gcs_ops":
                cls_key = _classify_gcs_method(str(ts.metric.labels.get("method") or ""))
                if cls_key:
                    extra[cls_key] = extra.get(cls_key, 0.0) + (s_val * factor)
            elif key == "gcp_api_requests":
                svc_name = str(ts.resource.labels.get("service") or "unknown")
                code_cls = str(ts.metric.labels.get("response_code_class") or "")
                svc_stats = extra.setdefault("api_stats", {}).setdefault(svc_name, {"requests": 0, "errors": 0})
                req_cnt = int(round(s_val * factor))
                svc_stats["requests"] += req_cnt
                if code_cls.startswith(("4", "5")):
                    svc_stats["errors"] += req_cnt

        per_vm_rounded = {k: round(v, 3) for k, v in per_vm.items()}
        return key, round(total * factor, 3), per_vm_rounded, per_vm_meta, extra

    with ThreadPoolExecutor(max_workers=10) as pool:
        for spec, fut in [(s, pool.submit(_fetch_one, s)) for s in specs]:
            try:
                k, val, per_vm, per_vm_meta, extra = fut.result(timeout=15)
                if k == "gcs_ops":
                    usage["gcs_class_a"] = round(extra.get("class_a", 0.0), 2)
                    usage["gcs_class_b"] = round(extra.get("class_b", 0.0), 2)
                elif k == "gcp_api_requests":
                    api_stats = extra.get("api_stats") or {}
                    sorted_svcs = sorted(
                        (
                            {"service": sname, "requests": st["requests"], "errors": st["errors"]}
                            for sname, st in api_stats.items()
                            if st["requests"] > 0
                        ),
                        key=lambda x: x["requests"],
                        reverse=True,
                    )
                    api_usage = {
                        "total_requests": sum(x["requests"] for x in sorted_svcs),
                        "total_errors": sum(x["errors"] for x in sorted_svcs),
                        "services": sorted_svcs[:20],
                    }
                else:
                    usage[k] = val
                    if k == "cloud_run_instance_time":
                        usage["cloud_run_cpu"] = val
                        if extra.get("cr_time"):
                            cr_time_by_svc.update(extra["cr_time"])
                for vm_key, meta in per_vm_meta.items():
                    dst = vm_meta_by_id.setdefault(vm_key, {})
                    for mk, mv in meta.items():
                        if mk == "reserved_cores":
                            dst[mk] = max(float(dst.get(mk) or 0.0), float(mv or 0.0))
                        elif mv and not dst.get(mk):
                            dst[mk] = mv
                if k == "gce_uptime_total" and per_vm:
                    vm_uptime_by_id.update(per_vm)
                elif k == "network_egress_na" and per_vm:
                    vm_egress_by_id.update(per_vm)
            except Exception as exc:
                warnings.append(f"读取监控指标 {spec[1]} 失败: {type(exc).__name__}")

    return _empty_result()


def _compute_cloud_run_cpu_mem(
    mon_u: dict[str, float],
    cr_time_by_svc: dict[tuple[str, str], float] | None,
    cloud_run_specs: dict[str, Any] | None,
) -> tuple[float, float, float, bool]:
    """计算 Cloud Run 实例秒数、vCPU-秒 与 内存 GiB-秒；返回 (inst_s, vcpu_s, mem_s, specs_exact)。"""
    specs_exact = cloud_run_specs is not None
    by_loc_svc = (cloud_run_specs or {}).get("by_loc_svc") or {}
    by_svc = (cloud_run_specs or {}).get("by_svc") or {}

    if cr_time_by_svc:
        inst_s = 0.0
        vcpu_s = 0.0
        mem_s = 0.0
        for (loc, svc), sec in cr_time_by_svc.items():
            inst_s += sec
            spec = by_loc_svc.get((loc, svc)) or by_svc.get(svc) or {"cpu": 1.0, "mem_gib": 0.5}
            vcpu_s += sec * float(spec.get("cpu") or 1.0)
            mem_s += sec * float(spec.get("mem_gib") or 0.5)
        return round(inst_s, 2), round(vcpu_s, 2), round(mem_s, 2), specs_exact

    inst_s = float(mon_u.get("cloud_run_instance_time", mon_u.get("cloud_run_cpu", 0.0)) or 0.0)
    return round(inst_s, 2), round(inst_s * 1.0, 2), round(inst_s * 0.5, 2), specs_exact


def _calc_monitoring_e2_micro_hours(
    vm_uptime_by_id: dict[str, float],
    vm_meta_by_id: dict[str, dict[str, Any]],
    audit_configs: dict[str, dict[Any, dict[str, Any]]] | None = None,
) -> float:
    """汇总 Monitoring 中本月所有免费区非 Spot e2-micro（含存活与已删除）的累计小时数。"""
    audit_by_id = (audit_configs or {}).get("by_id") or {}
    audit_by_nz = (audit_configs or {}).get("by_name_zone") or {}
    audit_by_name = (audit_configs or {}).get("by_name") or {}
    total = 0.0
    for vm_key, hrs in vm_uptime_by_id.items():
        if hrs <= 0:
            continue
        meta = vm_meta_by_id.get(vm_key, {})
        name = str(meta.get("name") or "")
        zone = str(meta.get("zone") or "")
        region = str(meta.get("region") or "")
        audit_cfg = (
            audit_by_id.get(vm_key)
            or (audit_by_id.get(meta["id"]) if meta.get("id") else None)
            or (audit_by_nz.get((name, zone)) if name and zone else None)
            or (audit_by_name.get(name) if name else None)
        )
        if audit_cfg:
            mtype = str(audit_cfg.get("machine_type") or "")
            is_spot = bool(audit_cfg.get("is_spot"))
            region = region or str(audit_cfg.get("region") or "")
        else:
            mtype, _ = _infer_machine_type(meta)
            is_spot = False
        if is_spot or mtype.lower() != "e2-micro":
            continue
        if region and region not in FREE_E2_REGIONS:
            continue
        total += hrs
    return round(total, 2)


def _build_free_tier(
    bq_u: dict[str, float],
    mon_u: dict[str, float],
    extra_notes: dict[str, str] | None = None,
    prefer_max: bool = False,
    estimated_keys: set[str] | None = None,
) -> list[dict[str, Any]]:
    items = []
    for key, name, group, limit, unit, note in ALWAYS_FREE_QUOTAS:
        bq_val = float(bq_u.get(key, 0.0) or 0.0)
        mon_val = float(mon_u.get(key, 0.0) or 0.0)
        if prefer_max and key in CUMULATIVE_FREE_TIER_KEYS:
            if mon_val > bq_val and mon_val > 0:
                used = round(mon_val, 2)
                src = "estimated" if (estimated_keys and key in estimated_keys) else "monitoring"
            elif bq_val > 0:
                used = round(bq_val, 2)
                src = "bigquery"
            else:
                used = 0.0
                src = "none"
        else:
            if bq_val > 0:
                used = round(bq_val, 2)
                src = "bigquery"
            elif mon_val > 0:
                used = round(mon_val, 2)
                src = "estimated" if (estimated_keys and key in estimated_keys) else "monitoring"
            else:
                used = 0.0
                src = "none"
        pct = round((used / limit) * 100, 1) if limit > 0 else 0.0
        status = "exceeded" if pct >= 100 else ("warning" if pct >= 80 else "ok")
        final_note = note
        if extra_notes and key in extra_notes and (used == 0 or key in ("cloud_run_cpu", "cloud_run_mem")):
            final_note = f"{note}（{extra_notes[key]}）"
        items.append({
            "key": key, "name": name, "group": group, "used": used, "limit": limit,
            "unit": unit, "percent": pct, "status": status, "note": final_note, "source": src,
        })
    return items


def _build_monitoring_estimate(
    month: str,
    mon_u: dict[str, float],
    vm_uptime_by_id: dict[str, float],
    vm_egress_by_id: dict[str, float],
    inventory: dict[str, Any] | None,
    warnings: list[str],
    vm_meta_by_id: dict[str, dict[str, Any]] | None = None,
    deleted_vm_audit: dict[str, dict[Any, dict[str, Any]]] | None = None,
    cr_time_by_svc: dict[tuple[str, str], float] | None = None,
    cloud_run_specs: dict[str, Any] | None = None,
    artifact_registry: dict[str, Any] | None = None,
    api_usage: dict[str, Any] | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """结合真实 Compute 资源配置（机型/区域/Spot/磁盘/外部IPv4/网络层级）+ 公开单价 + Cloud Monitoring 实时用量估算费用。"""
    cur_now = now or datetime.now(timezone.utc)
    if cur_now.tzinfo is None:
        cur_now = cur_now.replace(tzinfo=timezone.utc)
    days_in_month, days_elapsed, elapsed_hours, month_ratio, is_current_month = _month_progress(month, cur_now)

    compute_skus: list[dict[str, Any]] = []
    storage_skus: list[dict[str, Any]] = []
    network_skus: list[dict[str, Any]] = []

    vm_gross = vm_cred = 0.0
    disk_gross = disk_cred = 0.0
    ip_gross = ip_cred = 0.0
    e2_free_eligible_hours = 0.0
    pd_free_eligible_gib_mo = 0.0
    standard_vm_count = 0
    premium_vm_count = 0
    vm_tier_by_key: dict[str, str] = {}
    deleted_vm_count = 0
    deleted_audit_matched = 0
    std_vm_count = 0
    spot_vm_count = 0
    std_vm_gross = 0.0
    spot_vm_gross = 0.0

    local_warnings = list(warnings)
    if not is_current_month and inventory and days_elapsed > 0:
        local_warnings.append("历史月份未同步 BigQuery 账单，VM/磁盘配置系基于当前存量资源按整月回推估算。")

    if inventory:
        free_e2_budget_h = 744.0
        seen_vm_ids: set[str] = set()
        seen_vm_names: set[str] = set()
        matched_uptime_keys: set[str] = set()

        for vm in inventory["instances"]:
            if vm["id"]:
                seen_vm_ids.add(vm["id"])
                vm_tier_by_key[vm["id"]] = vm["network_tier"]
            if vm["name"]:
                seen_vm_names.add(vm["name"])
                vm_tier_by_key[vm["name"]] = vm["network_tier"]

            if vm["id"] and vm["id"] in vm_uptime_by_id:
                hrs = vm_uptime_by_id[vm["id"]]
                matched_uptime_keys.add(vm["id"])
            elif vm["name"] and vm["name"] in vm_uptime_by_id:
                hrs = vm_uptime_by_id[vm["name"]]
                matched_uptime_keys.add(vm["name"])
            else:
                hrs = 0.0
            if hrs <= 0 and vm["status"] == "RUNNING" and is_current_month:
                hrs = elapsed_hours
            rate = _vm_hourly_price(vm["machine_type"], vm["region"], vm["is_spot"])
            g = round(hrs * rate, 2)
            c = 0.0
            if vm["machine_type"].lower() == "e2-micro" and not vm["is_spot"] and vm["region"] in FREE_E2_REGIONS:
                e2_free_eligible_hours += hrs
                covered_h = min(hrs, free_e2_budget_h)
                free_e2_budget_h -= covered_h
                c = round(-covered_h * rate, 2)
            vm_gross += g
            vm_cred += c
            if vm["is_spot"]:
                spot_vm_count += 1
                spot_vm_gross += g
            else:
                std_vm_count += 1
                std_vm_gross += g
            tag = "Spot" if vm["is_spot"] else "标准"
            compute_skus.append({
                "sku": f"{vm['name']} ({vm['machine_type']} · {vm['region']} · {tag})",
                "usage": round(hrs, 1), "unit": "小时",
                "gross": g, "credits": c, "net": round(max(0.0, g + c), 2),
            })

            # 外部 IPv4 计费（不在 Always Free 内，标准 $0.005/h，Spot $0.0025/h）
            if vm["has_ext_ip"]:
                if vm["network_tier"] == "STANDARD":
                    standard_vm_count += 1
                else:
                    premium_vm_count += 1
                ip_rate = 0.0025 if vm["is_spot"] else 0.005
                billable_ip_h = max(0.0, hrs - 1.0)  # 每月前 1 小时免费
                ig = round(billable_ip_h * ip_rate, 2)
                ip_gross += ig
                network_skus.append({
                    "sku": f"外部 IPv4 ({vm['name']} · {vm['network_tier']})",
                    "usage": round(hrs, 1), "unit": "小时",
                    "gross": ig, "credits": 0.0, "net": ig,
                })

        # 补充本月内已删除但仍有 Cloud Monitoring 运行时长记录的实例
        audit_by_id = (deleted_vm_audit or {}).get("by_id") or {}
        audit_by_nz = (deleted_vm_audit or {}).get("by_name_zone") or {}
        audit_by_name = (deleted_vm_audit or {}).get("by_name") or {}

        for vm_key, hrs in vm_uptime_by_id.items():
            if hrs <= 0 or vm_key in matched_uptime_keys or vm_key in seen_vm_ids:
                continue
            meta = (vm_meta_by_id or {}).get(vm_key, {})
            if meta.get("id") and meta["id"] in seen_vm_ids:
                continue
            name = meta.get("name") or vm_key
            zone = meta.get("zone") or ""
            region = meta.get("region") or ""

            audit_cfg = (
                audit_by_id.get(vm_key)
                or (audit_by_id.get(meta["id"]) if meta.get("id") else None)
                or (audit_by_nz.get((name, zone)) if name and zone else None)
                or (audit_by_name.get(name) if name else None)
            )
            if audit_cfg:
                mtype = audit_cfg["machine_type"]
                is_inferred = False
                is_spot = bool(audit_cfg.get("is_spot"))
                region = region or audit_cfg.get("region") or ""
                deleted_audit_matched += 1
                net_tier = str(audit_cfg.get("network_tier") or "PREMIUM").upper()
                vm_tier_by_key[vm_key] = net_tier
                if audit_cfg.get("has_ext_ip"):
                    if net_tier == "STANDARD":
                        standard_vm_count += 1
                    else:
                        premium_vm_count += 1
                    ip_rate = 0.0025 if is_spot else 0.005
                    billable_ip_h = max(0.0, hrs - 1.0)
                    ig = round(billable_ip_h * ip_rate, 2)
                    ip_gross += ig
                    network_skus.append({
                        "sku": f"外部 IPv4 ({name} · 已删除 · {net_tier})",
                        "usage": round(hrs, 1), "unit": "小时",
                        "gross": ig, "credits": 0.0, "net": ig,
                    })
            else:
                mtype, is_inferred = _infer_machine_type(meta)
                is_spot = False

            rate = _vm_hourly_price(mtype, region, is_spot)
            g = round(hrs * rate, 2)
            c = 0.0
            if mtype.lower() == "e2-micro" and not is_spot and region in FREE_E2_REGIONS:
                e2_free_eligible_hours += hrs
                covered_h = min(hrs, free_e2_budget_h)
                free_e2_budget_h -= covered_h
                c = round(-covered_h * rate, 2)
            vm_gross += g
            vm_cred += c
            if is_spot:
                spot_vm_count += 1
                spot_vm_gross += g
            else:
                std_vm_count += 1
                std_vm_gross += g
            deleted_vm_count += 1
            if audit_cfg:
                sku_desc = f"{name} (已删除 · {mtype} · {region or '未知区域'} · {'Spot' if is_spot else '标准'})"
            else:
                mtype_label = f"约 {mtype}" if is_inferred else mtype
                sku_desc = f"{name} (已删除 · {mtype_label} · {region or '未知区域'})"
            compute_skus.append({
                "sku": sku_desc,
                "usage": round(hrs, 1), "unit": "小时",
                "gross": g, "credits": c, "net": round(max(0.0, g + c), 2),
            })

        if deleted_vm_count > 0:
            if deleted_audit_matched == deleted_vm_count:
                local_warnings.append(
                    f"检测到本月有 {deleted_vm_count} 台已删除实例，已通过 Cloud Logging 审计日志还原真实机型、Spot 折扣与外网 IPv4 费用（已删除磁盘需等 BigQuery 账单同步后补齐）。"
                )
            elif deleted_audit_matched > 0:
                local_warnings.append(
                    f"检测到本月有 {deleted_vm_count} 台已删除实例（其中 {deleted_audit_matched} 台已通过审计日志还原机型/Spot，其余按监控保留核心数推算；已删除磁盘需等 BigQuery 同步）。"
                )
            else:
                local_warnings.append(
                    f"检测到本月有 {deleted_vm_count} 台已删除实例的监控运行时长，已按监控保留核心数推算机型并计入费用（已删除磁盘与外网 IP 需等 BigQuery 账单同步后补齐）。"
                )

        # 闲置静态 IP（$0.01/h）
        if inventory["unused_static_ips"] > 0 and elapsed_hours > 0:
            ug = round(inventory["unused_static_ips"] * elapsed_hours * 0.01, 2)
            ip_gross += ug
            network_skus.append({
                "sku": f"未绑定闲置静态 IP ({inventory['unused_static_ips']} 个)",
                "usage": round(inventory["unused_static_ips"] * elapsed_hours, 1), "unit": "小时",
                "gross": ug, "credits": 0.0, "net": ug,
            })

        # 永久性磁盘（区分 pd-standard 30 GiB 免费 vs pd-balanced / pd-ssd 不免费）
        free_pd_budget = 30.0 * month_ratio
        for d in inventory["disks"]:
            gib_mo = d["size_gb"] * month_ratio
            base_rate = DISK_MONTHLY_USD_PER_GIB.get(d["disk_type"], 0.10) * _region_multiplier(d["region"])
            dg = round(gib_mo * base_rate, 2)
            dc = 0.0
            if d["disk_type"] == "pd-standard" and d["region"] in FREE_E2_REGIONS:
                pd_free_eligible_gib_mo += gib_mo
                covered = min(gib_mo, free_pd_budget)
                free_pd_budget -= covered
                dc = round(-covered * base_rate, 2)
            disk_gross += dg
            disk_cred += dc
            storage_skus.append({
                "sku": f"磁盘 {d['name']} ({d['disk_type']} {int(d['size_gb'])} GiB · {d['region']})",
                "usage": round(gib_mo, 2), "unit": "GiB-月",
                "gross": dg, "credits": dc, "net": round(max(0.0, dg + dc), 2),
            })
    else:
        # 无 compute.viewer 权限时回退按总 uptime 粗估
        vm_h = mon_u.get("gce_uptime_total", 0.0)
        e2_free_eligible_hours = vm_h
        covered_h = min(vm_h, 744.0)
        vm_gross = round(vm_h * 0.0084, 2)
        vm_cred = round(-covered_h * 0.0084, 2)
        compute_skus.append({
            "sku": "VM Uptime (未授权读取机型，按 e2-micro 粗估)",
            "usage": round(vm_h, 1), "unit": "小时",
            "gross": vm_gross, "credits": vm_cred, "net": round(max(0.0, vm_gross + vm_cred), 2),
        })

    # 网络出站流量估算（按 VM 实际网络层级分别核算 Standard vs Premium）
    total_egress_gib = mon_u.get("network_egress_na", 0.0)
    standard_egress_gib = 0.0
    premium_egress_gib = 0.0

    if inventory and vm_egress_by_id:
        matched_total = 0.0
        for vm_key, val in vm_egress_by_id.items():
            matched_total += val
            if vm_tier_by_key.get(vm_key, "STANDARD" if standard_vm_count > 0 else "PREMIUM") == "PREMIUM":
                premium_egress_gib += val
            else:
                standard_egress_gib += val
        unmatched = max(0.0, total_egress_gib - matched_total)
        if unmatched > 0:
            if premium_vm_count > 0 and standard_vm_count == 0:
                premium_egress_gib += unmatched
            else:
                standard_egress_gib += unmatched
    elif premium_vm_count > 0 and standard_vm_count == 0:
        premium_egress_gib = total_egress_gib
    else:
        standard_egress_gib = total_egress_gib

    egress_gross = 0.0
    egress_cred = 0.0
    egress_rows: list[dict[str, Any]] = []
    if standard_egress_gib > 0 or (premium_egress_gib == 0 and standard_vm_count >= 0):
        sg = round(standard_egress_gib * 0.085, 2)
        sc = round(-min(standard_egress_gib, 200.0) * 0.085, 2)
        egress_gross += sg
        egress_cred += sc
        egress_rows.append({
            "sku": "VM 网卡出站 (Standard Tier · 含内网)",
            "usage": round(standard_egress_gib, 2), "unit": "GiB",
            "gross": sg, "credits": sc, "net": round(max(0.0, sg + sc), 2),
        })
    if premium_egress_gib > 0:
        pg = round(premium_egress_gib * 0.12, 2)
        pc = round(-min(premium_egress_gib, 1.0) * 0.12, 2)
        egress_gross += pg
        egress_cred += pc
        egress_rows.append({
            "sku": "VM 网卡出站 (Premium Tier · 含内网)",
            "usage": round(premium_egress_gib, 2), "unit": "GiB",
            "gross": pg, "credits": pc, "net": round(max(0.0, pg + pc), 2),
        })

    network_skus = egress_rows + network_skus
    net_gross = round(egress_gross + ip_gross, 2)
    net_cred = round(egress_cred + ip_cred, 2)

    # Cloud Storage & Artifact Registry
    gcs_gib = mon_u.get("gcs_storage", 0.0)
    gcs_gross = round(gcs_gib * 0.020 * month_ratio, 2)
    gcs_cred = round(-min(gcs_gib, 5.0) * 0.020 * month_ratio, 2)
    if gcs_gib > 0:
        storage_skus.append({
            "sku": "Cloud Storage 标准存储 (估算)",
            "usage": round(gcs_gib, 2), "unit": "GiB",
            "gross": gcs_gross, "credits": gcs_cred, "net": round(max(0.0, gcs_gross + gcs_cred), 2),
        })

    ar_gib = float((artifact_registry or {}).get("storage_gib") or 0.0)
    ar_repos = int((artifact_registry or {}).get("repo_count") or 0)
    ar_gross = round(ar_gib * 0.10 * month_ratio, 2) if artifact_registry is not None else 0.0
    ar_cred = round(-min(ar_gib, 0.5) * 0.10 * month_ratio, 2) if artifact_registry is not None else 0.0
    if artifact_registry is not None and ar_gib > 0:
        storage_skus.append({
            "sku": f"Artifact Registry 镜像存储 ({ar_repos} 个仓库)",
            "usage": round(ar_gib, 3), "unit": "GiB",
            "gross": ar_gross, "credits": ar_cred, "net": round(max(0.0, ar_gross + ar_cred), 2),
        })

    total_storage_gross = round(disk_gross + gcs_gross + ar_gross, 2)
    total_storage_cred = round(disk_cred + gcs_cred + ar_cred, 2)

    # Cloud Run（支持按服务精确规格计算 vCPU-秒 与 内存 GiB-秒）
    cr_req = mon_u.get("cloud_run_requests", 0.0)
    cr_inst_s, cr_vcpu_s, cr_mem_s, cr_specs_exact = _compute_cloud_run_cpu_mem(
        mon_u, cr_time_by_svc, cloud_run_specs
    )
    cr_req_gross = round((cr_req / 1_000_000.0) * 0.40, 2)
    cr_req_cred = round(-(min(cr_req, 2_000_000.0) / 1_000_000.0) * 0.40, 2)
    cr_req_net = round(max(0.0, cr_req_gross + cr_req_cred), 2)
    cr_cpu_gross = round(cr_vcpu_s * 0.000024, 2)
    cr_cpu_cred = round(-min(cr_vcpu_s, 180_000.0) * 0.000024, 2)
    cr_cpu_net = round(max(0.0, cr_cpu_gross + cr_cpu_cred), 2)
    cr_mem_gross = round(cr_mem_s * 0.0000025, 2)
    cr_mem_cred = round(-min(cr_mem_s, 360_000.0) * 0.0000025, 2)
    cr_mem_net = round(max(0.0, cr_mem_gross + cr_mem_cred), 2)
    cr_gross = round(cr_req_gross + cr_cpu_gross + cr_mem_gross, 2)
    cr_cred = round(cr_req_cred + cr_cpu_cred + cr_mem_cred, 2)
    cr_net = round(max(0.0, cr_gross + cr_cred), 2)

    # Cloud Logging
    log_gib = mon_u.get("cloud_logging", 0.0)
    log_gross = round(log_gib * 0.50, 2)
    log_cred = round(-min(log_gib, 50.0) * 0.50, 2)
    log_net = round(max(0.0, log_gross + log_cred), 2)

    # 同步真实的免费额度消耗（使用未截断的合规实际用量，超额时可正确触发预警/超额）
    mon_u_enriched = dict(mon_u)
    mon_u_enriched["gce_e2_micro"] = round(e2_free_eligible_hours, 2)
    mon_u_enriched["gce_pd"] = round(pd_free_eligible_gib_mo, 2)
    mon_u_enriched["cloud_run_cpu"] = round(cr_vcpu_s, 2)
    mon_u_enriched["cloud_run_mem"] = round(cr_mem_s, 2)
    if artifact_registry is not None:
        mon_u_enriched["artifact_registry"] = round(ar_gib, 3)
    if standard_egress_gib > 0 or premium_egress_gib == 0:
        mon_u_enriched["network_egress_na"] = round(standard_egress_gib, 2)
    else:
        mon_u_enriched["network_egress_na"] = 0.0

    extra_ft_notes: dict[str, str] = {}
    if not cr_specs_exact:
        extra_ft_notes["cloud_run_cpu"] = "当前按默认 1 vCPU 估算，请授权 roles/run.viewer 后重试"
        extra_ft_notes["cloud_run_mem"] = "当前按默认 0.5 GiB 估算，请授权 roles/run.viewer 后重试"
    if artifact_registry is None:
        extra_ft_notes["artifact_registry"] = "无权限读取，请授权 roles/artifactregistry.reader 后重试"

    estimated_ft_keys = set() if cr_specs_exact else {"cloud_run_cpu", "cloud_run_mem"}
    if not is_current_month and inventory:
        estimated_ft_keys.add("gce_pd")

    free_tier = _build_free_tier(
        {},
        mon_u_enriched,
        extra_notes=extra_ft_notes,
        estimated_keys=estimated_ft_keys,
    )

    total_gross = round(vm_gross + net_gross + total_storage_gross + cr_gross + log_gross, 2)
    total_cred = round(vm_cred + net_cred + total_storage_cred + cr_cred + log_cred, 2)
    total_net = round(max(0.0, total_gross + total_cred), 2)

    if inventory:
        if deleted_vm_count > 0:
            compute_summary = f"{len(inventory['instances'])} 台存活 · {deleted_vm_count} 台已删除"
        else:
            compute_summary = f"{len(inventory['instances'])} 台实例"
        if spot_vm_count > 0:
            compute_summary += f" · 含 {spot_vm_count} 台 Spot"
    else:
        compute_summary = f"累计 {mon_u.get('gce_uptime_total', 0):.1f} 小时"

    compute_metrics = [
        {"label": "e2-micro 免费区时长", "value": f"{e2_free_eligible_hours:.1f} / 744 小时"},
        {
            "label": "实例总数",
            "value": (
                f"{len(inventory['instances'])} 台存活 / {deleted_vm_count} 台已删"
                if inventory and deleted_vm_count > 0
                else (f"{len(inventory['instances'])} 台" if inventory else "需 compute.viewer")
            ),
        },
    ]
    if spot_vm_count > 0:
        compute_metrics.append({"label": "标准实例估算", "value": f"{std_vm_count} 台 · ${std_vm_gross:.2f}"})
        compute_metrics.append({"label": "Spot 实例估算 (3折)", "value": f"{spot_vm_count} 台 · ${spot_vm_gross:.2f}"})

    services = [
        {
            "service": "Compute Engine (公开价估算)",
            "category": "compute",
            "gross": round(vm_gross, 2), "credits": round(vm_cred, 2), "net": round(max(0.0, vm_gross + vm_cred), 2),
            "usage_summary": compute_summary,
            "skus": compute_skus,
        },
        {
            "service": "Networking & IPv4 (公开价估算)",
            "category": "network",
            "gross": net_gross, "credits": net_cred, "net": round(max(0.0, net_gross + net_cred), 2),
            "usage_summary": f"出站 {total_egress_gib:.2f} GiB · IPv4 估算 ${ip_gross:.2f}",
            "skus": network_skus,
        },
        {
            "service": "Storage & Disk (公开价估算)",
            "category": "storage",
            "gross": total_storage_gross, "credits": total_storage_cred, "net": round(max(0.0, total_storage_gross + total_storage_cred), 2),
            "usage_summary": (
                f"{len(inventory['disks'])} 块磁盘 · GCS {gcs_gib:.2f} GiB"
                + (f" · AR {ar_gib:.2f} GiB" if artifact_registry is not None else "")
                if inventory
                else f"GCS {gcs_gib:.2f} GiB" + (f" · AR {ar_gib:.2f} GiB" if artifact_registry is not None else "")
            ),
            "skus": storage_skus,
        },
        {
            "service": "Cloud Run (公开价估算)",
            "category": "cloud_run",
            "gross": cr_gross, "credits": cr_cred, "net": cr_net,
            "usage_summary": f"{int(cr_req):,} 次请求 · {cr_vcpu_s:,.0f} vCPU-秒 · {cr_mem_s:,.0f} GiB-秒",
            "skus": [
                {"sku": "Cloud Run Requests", "usage": int(cr_req), "unit": "requests", "gross": cr_req_gross, "credits": cr_req_cred, "net": cr_req_net},
                {"sku": "Cloud Run CPU Allocation", "usage": round(cr_vcpu_s, 1), "unit": "vCPU-s", "gross": cr_cpu_gross, "credits": cr_cpu_cred, "net": cr_cpu_net},
                {"sku": "Cloud Run Memory Allocation", "usage": round(cr_mem_s, 1), "unit": "GiB-s", "gross": cr_mem_gross, "credits": cr_mem_cred, "net": cr_mem_net},
            ],
        },
    ]

    if log_gib > 0 or log_gross > 0:
        services.append({
            "service": "Cloud Logging (公开价估算)",
            "category": "other",
            "gross": log_gross, "credits": log_cred, "net": log_net,
            "usage_summary": f"日志摄取 {log_gib:.2f} GiB",
            "skus": [
                {"sku": "Log Volume Ingested", "usage": round(log_gib, 3), "unit": "GiB", "gross": log_gross, "credits": log_cred, "net": log_net},
            ],
        })

    services.sort(key=lambda x: x["gross"], reverse=True)

    if is_current_month:
        effective_days = max(1.0, elapsed_hours / 24.0)
        projected_net = round((total_net / effective_days) * days_in_month, 2)
    elif days_elapsed == days_in_month:
        projected_net = total_net
    else:
        projected_net = 0.0

    note = (
        "当前账期 BigQuery 暂未同步，以下已自动读取你的真实 VM 机型/区域/磁盘/外部 IPv4 并按 GCP 公开单价估算（不含个人赠金/试用金抵扣）；BigQuery 同步后自动切回精确账单。"
        if inventory
        else "当前账期 BigQuery 暂未同步，以下为基于 Cloud Monitoring 实时用量的估算费用；给服务账号加上 roles/compute.viewer 可自动精确读取机型、磁盘与外部 IPv4 费用。"
    )
    local_warnings.insert(0, note)

    gcs_egress_gib = float(mon_u.get("gcs_egress_gib") or 0.0)
    network_metrics = [
        {"label": "VM 网卡发送流量", "value": f"{total_egress_gib:.2f} GiB"},
        {"label": "外部 IPv4 费用估算", "value": f"${ip_gross:.2f}"},
    ]
    if gcs_egress_gib > 0:
        network_metrics.append({"label": "Cloud Storage 出站", "value": f"{gcs_egress_gib:.2f} GiB"})

    storage_metrics = [
        {"label": "永久性磁盘总计", "value": f"{int(sum(d['size_gb'] for d in inventory['disks']))} GiB" if inventory else "需 compute.viewer"},
        {"label": "GCS 存储总量", "value": f"{gcs_gib:.2f} GiB"},
        {
            "label": "Artifact Registry 存储",
            "value": (
                f"{ar_gib:.2f} GiB ({ar_repos} 个仓库)"
                if artifact_registry is not None
                else "需授权 roles/artifactregistry.reader"
            ),
        },
    ]

    cr_spec_tag = "精确规格" if cr_specs_exact else "默认规格估算"
    cloud_run_metrics = [
        {"label": "Cloud Run 请求数", "value": f"{int(cr_req):,} 次"},
        {"label": f"vCPU 时长 ({cr_spec_tag})", "value": f"{cr_vcpu_s:,.1f} vCPU-秒"},
        {"label": f"内存时长 ({cr_spec_tag})", "value": f"{cr_mem_s:,.1f} GiB-秒"},
    ]

    return {
        "meta": {
            "project_id": GCP_PROJECT_ID or "unconfigured",
            "billing_period": month,
            "currency": DEFAULT_CURRENCY,
            "data_source": "monitoring_estimate",
            "bigquery_configured": bool(BILLING_BQ_TABLE),
            "bq_last_updated": None,
            "cr_specs_exact": cr_specs_exact,
            "is_current_month": is_current_month,
            "last_updated": cur_now.isoformat(),
            "warnings": local_warnings,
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
            "projected_net": projected_net,
        },
        "daily_trend": [],
        "services": services,
        "categories": {
            "network": {
                "gross": net_gross, "credits": net_cred, "net": round(max(0.0, net_gross + net_cred), 2),
                "metrics": network_metrics,
            },
            "storage": {
                "gross": total_storage_gross, "credits": total_storage_cred, "net": round(max(0.0, total_storage_gross + total_storage_cred), 2),
                "metrics": storage_metrics,
            },
            "cloud_run": {
                "gross": cr_gross, "credits": cr_cred, "net": cr_net,
                "metrics": cloud_run_metrics,
            },
            "compute": {
                "gross": round(vm_gross, 2), "credits": round(vm_cred, 2), "net": round(max(0.0, vm_gross + vm_cred), 2),
                "metrics": compute_metrics,
            },
        },
        "free_tier": free_tier,
        "api_usage": api_usage or {"total_requests": 0, "total_errors": 0, "services": []},
    }


@functions_framework.http
def gcp_monitor(request):
    """Cloud Run Function 入口函数（并发查询 + 内存缓存 + 真实资源公开价估算兜底）。"""
    headers = _cors_headers(request)

    if request.method == "OPTIONS":
        return ("", 204, headers)

    path = (request.path or "/").rstrip("/")
    if path.endswith("/health"):
        if API_KEY:
            token = _extract_api_token(request)
            if token and not hmac.compare_digest(token, API_KEY):
                return _json_resp({"error": "Invalid API key"}, 401, headers)
            if not token:
                return _json_resp({
                    "status": "ok",
                    "auth_enabled": True,
                    "authenticated": False,
                }, 200, headers)
        return _json_resp({
            "status": "ok",
            "project_id": GCP_PROJECT_ID or None,
            "bigquery_configured": bool(BILLING_BQ_TABLE),
            "auth_enabled": bool(API_KEY),
            "authenticated": True,
            "cache_ttl_seconds": CACHE_TTL_SECONDS,
        }, 200, headers)

    if not _is_authorized(request):
        return _json_resp({"error": "Invalid API key"}, 401, headers)

    month = (request.args.get("month") or datetime.now(timezone.utc).strftime("%Y-%m")).strip()
    if not MONTH_RE.match(month):
        return _json_resp({"error": "month 格式应为 YYYY-MM"}, 400, headers)

    force_refresh = request.args.get("refresh", "").lower() in ("1", "true", "yes")
    now_ts = time.time()
    if not force_refresh and CACHE_TTL_SECONDS > 0:
        cached = _cache_get(month, now_ts)
        if cached is not None:
            return _json_resp(cached, 200, headers)

    warnings: list[str] = []
    bq_data = None
    mon_res: dict[str, Any] = {
        "usage": {},
        "vm_uptime_by_id": {},
        "vm_egress_by_id": {},
        "vm_meta_by_id": {},
        "cr_time_by_svc": {},
        "api_usage": {"total_requests": 0, "total_errors": 0, "services": []},
        "warnings": [],
    }
    inventory: dict[str, Any] | None = None
    cloud_run_specs: dict[str, Any] | None = None
    artifact_registry: dict[str, Any] | None = None

    with ThreadPoolExecutor(max_workers=4) as pool:
        mon_fut = pool.submit(_query_monitoring, month)
        cr_fut = pool.submit(_query_cloud_run_specs)
        ar_fut = pool.submit(_query_artifact_registry_storage)
        bq_fut = pool.submit(_query_bigquery, month) if BILLING_BQ_TABLE else None
        inv_fut = None if BILLING_BQ_TABLE else pool.submit(_query_compute_inventory)

        if bq_fut is not None:
            try:
                bq_data = bq_fut.result(timeout=25)
            except Exception as exc:
                logging.warning("BigQuery query failed: %s", exc)
                warnings.append(f"BigQuery 查询失败: {type(exc).__name__}")

        try:
            mon_res = mon_fut.result(timeout=20)
            warnings.extend(mon_res.get("warnings") or [])
        except Exception as exc:
            warnings.append(f"Cloud Monitoring 查询超时: {type(exc).__name__}")

        try:
            cloud_run_specs, cr_warn = cr_fut.result(timeout=12)
            warnings.extend(cr_warn)
        except Exception as exc:
            warnings.append(f"读取 Cloud Run 服务规格超时: {type(exc).__name__}")

        try:
            artifact_registry, ar_warn = ar_fut.result(timeout=12)
            warnings.extend(ar_warn)
        except Exception as exc:
            warnings.append(f"读取 Artifact Registry 存储超时: {type(exc).__name__}")

        if inv_fut is not None:
            try:
                inventory, inv_warn = inv_fut.result(timeout=15)
                warnings.extend(inv_warn)
            except Exception as exc:
                warnings.append(f"Compute 资源配置读取超时: {type(exc).__name__}")

    if BILLING_BQ_TABLE and bq_data is None:
        try:
            inventory, inv_warn = _query_compute_inventory()
            warnings.extend(inv_warn)
        except Exception as exc:
            warnings.append(f"Compute 资源配置读取失败: {type(exc).__name__}")

    mon_usage = dict(mon_res.get("usage") or {})
    vm_uptime_by_id = dict(mon_res.get("vm_uptime_by_id") or {})
    vm_egress_by_id = dict(mon_res.get("vm_egress_by_id") or {})
    vm_meta_by_id = dict(mon_res.get("vm_meta_by_id") or {})
    cr_time_by_svc = dict(mon_res.get("cr_time_by_svc") or {})
    api_usage = dict(mon_res.get("api_usage") or {"total_requests": 0, "total_errors": 0, "services": []})

    if bq_data:
        _, cr_vcpu_s, cr_mem_s, cr_specs_exact = _compute_cloud_run_cpu_mem(
            mon_usage, cr_time_by_svc, cloud_run_specs
        )
        if cr_vcpu_s > 0 or cr_mem_s > 0:
            mon_usage["cloud_run_cpu"] = cr_vcpu_s
            mon_usage["cloud_run_mem"] = cr_mem_s
        if artifact_registry is not None and artifact_registry["storage_gib"] > 0:
            mon_usage["artifact_registry"] = artifact_registry["storage_gib"]
        is_current_month = _month_progress(month)[4]
        if (is_current_month or bq_data.get("ft_usage", {}).get("gce_e2_micro", 0) <= 0) and vm_uptime_by_id:
            cand_ids: list[str] = []
            cand_names: list[str] = []
            for vm_key, hrs in vm_uptime_by_id.items():
                if hrs <= 0:
                    continue
                meta = vm_meta_by_id.get(vm_key, {})
                region = str(meta.get("region") or "")
                if region and region not in FREE_E2_REGIONS:
                    continue
                mid = str(meta.get("id") or (vm_key if vm_key.isdigit() else ""))
                mname = str(meta.get("name") or ("" if vm_key.isdigit() else vm_key))
                if mid:
                    cand_ids.append(mid)
                if mname:
                    cand_names.append(mname)
            bq_vm_audit = None
            if cand_ids or cand_names:
                bq_vm_audit, _ = _query_deleted_vm_audit_configs(cand_ids, cand_names)
            e2_mon_hours = _calc_monitoring_e2_micro_hours(vm_uptime_by_id, vm_meta_by_id, audit_configs=bq_vm_audit)
            if e2_mon_hours > 0:
                mon_usage["gce_e2_micro"] = e2_mon_hours

        extra_ft_notes: dict[str, str] = {}
        if not cr_specs_exact:
            extra_ft_notes["cloud_run_cpu"] = "当前按默认 1 vCPU 估算，请授权 roles/run.viewer 后重试"
            extra_ft_notes["cloud_run_mem"] = "当前按默认 0.5 GiB 估算，请授权 roles/run.viewer 后重试"
        if artifact_registry is None:
            extra_ft_notes["artifact_registry"] = "无权限读取，请授权 roles/artifactregistry.reader 后重试"

        estimated_ft_keys = set() if cr_specs_exact else {"cloud_run_cpu", "cloud_run_mem"}
        free_tier = _build_free_tier(
            bq_data.get("ft_usage", {}),
            mon_usage,
            extra_notes=extra_ft_notes,
            prefer_max=is_current_month,
            estimated_keys=estimated_ft_keys,
        )
        has_monitoring = any(v > 0 for v in mon_usage.values()) or bool(api_usage.get("total_requests"))
        payload = {
            "meta": {
                "project_id": GCP_PROJECT_ID or "unknown",
                "billing_period": month,
                "currency": bq_data["currency"],
                "data_source": "bigquery+monitoring" if has_monitoring else "bigquery",
                "bigquery_configured": bool(BILLING_BQ_TABLE),
                "bq_last_updated": bq_data.get("bq_last_updated"),
                "cr_specs_exact": cr_specs_exact,
                "is_current_month": is_current_month,
                "last_updated": datetime.now(timezone.utc).isoformat(),
                "warnings": warnings,
            },
            "summary": bq_data["summary"],
            "daily_trend": bq_data["daily_trend"],
            "services": bq_data["services"],
            "categories": bq_data["categories"],
            "free_tier": free_tier,
            "api_usage": api_usage,
        }
    else:
        deleted_vm_audit = None
        if inventory is not None and vm_uptime_by_id:
            live_ids = {vm["id"] for vm in inventory["instances"] if vm.get("id")}
            live_names = {vm["name"] for vm in inventory["instances"] if vm.get("name")}
            missing_ids: list[str] = []
            missing_names: list[str] = []
            for vm_key, hrs in vm_uptime_by_id.items():
                if hrs <= 0 or vm_key in live_ids or vm_key in live_names:
                    continue
                meta = vm_meta_by_id.get(vm_key, {})
                mid = str(meta.get("id") or (vm_key if vm_key.isdigit() else ""))
                mname = str(meta.get("name") or ("" if vm_key.isdigit() else vm_key))
                if mid and mid in live_ids:
                    continue
                if mid:
                    missing_ids.append(mid)
                if mname:
                    missing_names.append(mname)
            if missing_ids or missing_names:
                deleted_vm_audit, audit_warn = _query_deleted_vm_audit_configs(missing_ids, missing_names)
                warnings.extend(audit_warn)

        payload = _build_monitoring_estimate(
            month,
            mon_usage,
            vm_uptime_by_id,
            vm_egress_by_id,
            inventory,
            warnings,
            vm_meta_by_id=vm_meta_by_id,
            deleted_vm_audit=deleted_vm_audit,
            cr_time_by_svc=cr_time_by_svc,
            cloud_run_specs=cloud_run_specs,
            artifact_registry=artifact_registry,
            api_usage=api_usage,
        )

    _cache_set(month, payload, CACHE_TTL_SECONDS)

    return _json_resp(payload, 200, headers)


# 兼容 GCP 控制台默认入口名 hello_http
hello_http = gcp_monitor
