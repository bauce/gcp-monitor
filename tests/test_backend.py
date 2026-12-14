from __future__ import annotations

import json
import sys
import types
import unittest
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "backend"))

# 允许在未安装 Cloud Functions 框架的本地环境中直接导入 backend/main.py
if "functions_framework" not in sys.modules:
    stub = types.ModuleType("functions_framework")
    stub.http = lambda fn: fn
    sys.modules["functions_framework"] = stub

import main as backend  # noqa: E402


class FakeRequest:
    def __init__(self, path="/api/overview", method="GET", headers=None, args=None):
        self.path = path
        self.method = method
        self.headers = headers or {}
        self.args = args or {}


def _empty_mon_res(**overrides):
    base = {
        "usage": {},
        "vm_uptime_by_id": {},
        "vm_egress_by_id": {},
        "vm_meta_by_id": {},
        "cr_time_by_svc": {},
        "api_usage": {"total_requests": 0, "total_errors": 0, "services": []},
        "warnings": [],
    }
    base.update(overrides)
    return base


class BackendTests(unittest.TestCase):
    def setUp(self):
        with backend._CACHE_LOCK:
            backend._CACHE.clear()

    def test_cors_headers_strict_allowlist_and_vary(self):
        with patch.object(backend, "CORS_ORIGINS", "https://a.example, https://b.example"):
            allowed_req = FakeRequest(headers={"Origin": "https://b.example"})
            h_ok = backend._cors_headers(allowed_req)
            self.assertEqual(h_ok["Access-Control-Allow-Origin"], "https://b.example")
            self.assertEqual(h_ok["Vary"], "Origin")

            disallowed_req = FakeRequest(headers={"Origin": "https://evil.example"})
            h_bad = backend._cors_headers(disallowed_req)
            self.assertNotIn("Access-Control-Allow-Origin", h_bad)
            self.assertEqual(h_bad["Vary"], "Origin")

    def test_health_auth_modes(self):
        with patch.object(backend, "API_KEY", "secret-123"), patch.object(backend, "GCP_PROJECT_ID", "demo-proj"):
            # 无密钥：仅返回基础状态，不泄露 project_id
            body, status, _ = backend.gcp_monitor(FakeRequest(path="/health"))
            data = json.loads(body)
            self.assertEqual(status, 200)
            self.assertTrue(data["auth_enabled"])
            self.assertFalse(data["authenticated"])
            self.assertNotIn("project_id", data)

            # 错误密钥：返回 401
            body, status, _ = backend.gcp_monitor(FakeRequest(path="/health", headers={"X-API-Key": "wrong"}))
            self.assertEqual(status, 401)

            # 正确密钥：返回完整状态
            body, status, _ = backend.gcp_monitor(FakeRequest(path="/health", headers={"Authorization": "Bearer secret-123"}))
            data = json.loads(body)
            self.assertEqual(status, 200)
            self.assertTrue(data["authenticated"])
            self.assertEqual(data["project_id"], "demo-proj")

    def test_overview_rejects_invalid_auth_and_month(self):
        with patch.object(backend, "API_KEY", "secret-123"):
            _, status, _ = backend.gcp_monitor(FakeRequest(path="/api/overview"))
            self.assertEqual(status, 401)

            body, status, _ = backend.gcp_monitor(
                FakeRequest(path="/api/overview", headers={"X-API-Key": "secret-123"}, args={"month": "2026-13"})
            )
            self.assertEqual(status, 400)
            self.assertIn("month", json.loads(body)["error"])

    def test_process_bigquery_rows_past_month_projection_and_e2_separation(self):
        rows = [
            SimpleNamespace(
                d="2026-11-02", cur="USD", svc="Compute Engine",
                sku="E2 Instance Core running in Americas", unit="hour",
                amt=100.0, gross=3.0, cred=0.0, c_free=0.0, c_promo=0.0, c_sud=0.0, c_cud=0.0,
            ),
            SimpleNamespace(
                d="2026-11-03", cur="USD", svc="Compute Engine",
                sku="E2 Micro Instance Core running in Americas", unit="hour",
                amt=200.0, gross=1.68, cred=-1.68, c_free=-1.68, c_promo=0.0, c_sud=0.0, c_cud=0.0,
            ),
        ]
        now = datetime(2026, 12, 13, tzinfo=timezone.utc)
        res = backend._process_bigquery_rows(rows, "2026-11", now=now)
        self.assertIsNotNone(res)
        # 历史月份只有 2 天有账单，不应按 30/2=15 倍放大
        self.assertEqual(res["summary"]["days_elapsed"], 30)
        self.assertEqual(res["summary"]["projected_net"], 3.0)
        # 仅 e2-micro 计入免费额度，普通 E2 Instance Core 不得误算
        self.assertEqual(res["ft_usage"]["gce_e2_micro"], 200.0)

    def test_monitoring_estimate_unclamped_free_tier_mixed_egress_cloud_run_and_logging(self):
        now = datetime(2026, 12, 16, 12, 0, tzinfo=timezone.utc)
        inventory = {
            "instances": [
                {
                    "id": "vm-1", "name": "free-vm", "region": "us-central1",
                    "machine_type": "e2-micro", "status": "RUNNING",
                    "is_spot": False, "has_ext_ip": True, "network_tier": "STANDARD",
                },
                {
                    "id": "vm-2", "name": "extra-vm", "region": "us-central1",
                    "machine_type": "e2-micro", "status": "RUNNING",
                    "is_spot": False, "has_ext_ip": True, "network_tier": "PREMIUM",
                },
            ],
            "disks": [
                {"name": "d1", "region": "us-central1", "disk_type": "pd-standard", "size_gb": 50.0},
            ],
            "unused_static_ips": 1,
        }
        mon_u = {
            "cloud_run_requests": 3_000_000.0,   # 超出 2M 免费额度 -> 应产生 $0.40 实付
            "cloud_run_cpu": 180_000.0,
            "gcs_storage": 2.0,
            "gce_uptime_total": 900.0,
            "network_egress_na": 15.0,
            "cloud_logging": 60.0,             # 超出 50 GiB -> 应产生 $5.00 实付且进入 services
        }
        vm_uptime_by_id = {"vm-1": 450.0, "vm-2": 450.0}
        vm_egress_by_id = {"vm-1": 5.0, "vm-2": 10.0}

        payload = backend._build_monitoring_estimate(
            "2026-12", mon_u, vm_uptime_by_id, vm_egress_by_id, inventory, [], now=now
        )

        ft_map = {item["key"]: item for item in payload["free_tier"]}
        # e2-micro 总计 900 小时 > 744 小时，必须显示 >100% 且状态为 exceeded
        self.assertEqual(ft_map["gce_e2_micro"]["used"], 900.0)
        self.assertEqual(ft_map["gce_e2_micro"]["status"], "exceeded")
        # 50 GiB pd-standard 在月中应保留未截断真实消耗（约 25 GiB-月）
        self.assertGreater(ft_map["gce_pd"]["used"], 24.0)

        # Standard 与 Premium 网卡出站流量应分别计费，Premium 10 GiB 超 1 GiB 应产生费用
        svc_map = {s["service"]: s for s in payload["services"]}
        net_skus = {s["sku"]: s for s in svc_map["Networking & IPv4 (公开价估算)"]["skus"]}
        self.assertIn("VM 网卡出站 (Standard Tier · 含内网)", net_skus)
        self.assertIn("VM 网卡出站 (Premium Tier · 含内网)", net_skus)
        self.assertEqual(net_skus["VM 网卡出站 (Standard Tier · 含内网)"]["net"], 0.0)
        self.assertAlmostEqual(net_skus["VM 网卡出站 (Premium Tier · 含内网)"]["net"], 1.08, places=2)

        # Cloud Run SKU 明细 net 必须与汇总一致
        cr_svc = svc_map["Cloud Run (公开价估算)"]
        self.assertAlmostEqual(cr_svc["net"], 0.40, places=2)
        self.assertAlmostEqual(sum(s["net"] for s in cr_svc["skus"]), cr_svc["net"], places=2)

        # Cloud Logging 必须出现在 services 中，且所有服务总和与 summary 一致
        self.assertIn("Cloud Logging (公开价估算)", svc_map)
        self.assertAlmostEqual(svc_map["Cloud Logging (公开价估算)"]["net"], 5.00, places=2)
        self.assertAlmostEqual(sum(s["gross"] for s in payload["services"]), payload["summary"]["gross_cost"], places=2)

    def test_gcp_monitor_skips_inventory_when_bigquery_succeeds_and_caches(self):
        fake_bq = {
            "currency": "USD",
            "summary": {"gross_cost": 1.0, "credits_total": -1.0, "net_cost": 0.0, "credits_breakdown": {}, "days_elapsed": 10, "days_in_month": 31, "projected_net": 0.0},
            "daily_trend": [],
            "services": [],
            "categories": {},
            "ft_usage": {},
        }
        with (
            patch.object(backend, "API_KEY", ""),
            patch.object(backend, "BILLING_BQ_TABLE", "proj.ds.table"),
            patch.object(backend, "CACHE_TTL_SECONDS", 600),
            patch.object(backend, "_query_bigquery", return_value=fake_bq) as m_bq,
            patch.object(backend, "_query_monitoring", return_value=_empty_mon_res()) as m_mon,
            patch.object(backend, "_query_cloud_run_specs", return_value=(None, [])),
            patch.object(backend, "_query_artifact_registry_storage", return_value=(None, [])),
            patch.object(backend, "_query_compute_inventory") as m_inv,
        ):
            body1, status1, _ = backend.gcp_monitor(FakeRequest(args={"month": "2026-12"}))
            self.assertEqual(status1, 200)
            self.assertEqual(json.loads(body1)["meta"]["data_source"], "bigquery")
            m_inv.assert_not_called()
            self.assertEqual(m_bq.call_count, 1)
            self.assertEqual(m_mon.call_count, 1)

            # 命中缓存，不重复查询
            _, status2, _ = backend.gcp_monitor(FakeRequest(args={"month": "2026-12"}))
            self.assertEqual(status2, 200)
            self.assertEqual(m_bq.call_count, 1)

            # refresh=1 绕过缓存
            _, status3, _ = backend.gcp_monitor(FakeRequest(args={"month": "2026-12", "refresh": "1"}))
            self.assertEqual(status3, 200)
            self.assertEqual(m_bq.call_count, 2)

    def test_deleted_vms_billed_from_monitoring_when_missing_from_inventory(self):
        now = datetime(2026, 12, 16, 12, 0, tzinfo=timezone.utc)
        inventory = {"instances": [], "disks": [], "unused_static_ips": 0}
        mon_u = {"gce_uptime_total": 300.0}
        vm_uptime_by_id = {
            "del-free": 200.0,
            "del-paid": 100.0,
            "del-exact": 50.0,
        }
        vm_meta_by_id = {
            "del-free": {"id": "del-free", "name": "temp-free", "region": "us-central1", "reserved_cores": 0.25},
            "del-paid": {"id": "del-paid", "name": "temp-std", "region": "asia-east1", "reserved_cores": 2.0},
            "del-exact": {"id": "del-exact", "name": "temp-n2", "region": "us-west1", "machine_type": "n2-standard-2"},
        }
        payload = backend._build_monitoring_estimate(
            "2026-12", mon_u, vm_uptime_by_id, {}, inventory, [], vm_meta_by_id=vm_meta_by_id, now=now
        )
        svc_map = {s["service"]: s for s in payload["services"]}
        ce = svc_map["Compute Engine (公开价估算)"]
        sku_map = {s["sku"]: s for s in ce["skus"]}

        self.assertIn("temp-free (已删除 · 约 e2-micro · us-central1)", sku_map)
        self.assertEqual(sku_map["temp-free (已删除 · 约 e2-micro · us-central1)"]["net"], 0.0)

        self.assertIn("temp-std (已删除 · 约 e2-standard-2 · asia-east1)", sku_map)
        self.assertGreater(sku_map["temp-std (已删除 · 约 e2-standard-2 · asia-east1)"]["net"], 7.0)

        self.assertIn("temp-n2 (已删除 · n2-standard-2 · us-west1)", sku_map)
        self.assertAlmostEqual(sku_map["temp-n2 (已删除 · n2-standard-2 · us-west1)"]["net"], round(50.0 * 0.0971, 2), places=2)

        self.assertIn("3 台已删除", ce["usage_summary"])
        self.assertTrue(any("已删除实例" in w for w in payload["meta"]["warnings"]))
        self.assertGreater(payload["summary"]["net_cost"], 10.0)

    def test_deleted_vm_same_name_as_recreated_live_vm_not_skipped(self):
        now = datetime(2026, 12, 16, 12, 0, tzinfo=timezone.utc)
        inventory = {
            "instances": [
                {
                    "id": "live-2", "name": "worker", "region": "us-central1",
                    "machine_type": "e2-micro", "status": "RUNNING",
                    "is_spot": False, "has_ext_ip": False, "network_tier": "STANDARD",
                }
            ],
            "disks": [],
            "unused_static_ips": 0,
        }
        vm_uptime_by_id = {"live-2": 40.0, "old-1": 100.0}
        vm_meta_by_id = {
            "live-2": {"id": "live-2", "name": "worker", "region": "us-central1", "reserved_cores": 0.25},
            "old-1": {"id": "old-1", "name": "worker", "region": "asia-east1", "reserved_cores": 2.0},
        }
        payload = backend._build_monitoring_estimate(
            "2026-12", {"gce_uptime_total": 140.0}, vm_uptime_by_id, {}, inventory, [], vm_meta_by_id=vm_meta_by_id, now=now
        )
        ce = next(s for s in payload["services"] if s["service"] == "Compute Engine (公开价估算)")
        self.assertEqual(len(ce["skus"]), 2)
        self.assertIn("1 台存活 · 1 台已删除", ce["usage_summary"])
        self.assertGreater(payload["summary"]["net_cost"], 7.0)

    def test_parse_audit_insert_entries_and_deleted_spot_billing(self):
        entries = [
            # 无 request.machineType 的操作完成记录应跳过
            {"protoPayload": {"request": {"name": "spot-box"}}},
            {
                "resource": {"labels": {"instance_id": "1001", "zone": "asia-east1-b"}},
                "protoPayload": {
                    "request": {
                        "name": "spot-box",
                        "machineType": "zones/asia-east1-b/machineTypes/e2-standard-2",
                        "scheduling": {"provisioningModel": "SPOT"},
                        "networkInterfaces": [{"accessConfigs": [{"networkTier": "STANDARD"}]}],
                    }
                },
            },
            {
                "resource": {"labels": {"instance_id": "1002", "zone": "us-central1-a"}},
                "protoPayload": {
                    "request": {
                        "name": "spot-micro",
                        "machineType": "zones/us-central1-a/machineTypes/e2-micro",
                        "scheduling": {"preemptible": True},
                        "networkInterfaces": [],
                    }
                },
            },
        ]
        parsed = backend._parse_audit_insert_entries(entries)
        self.assertTrue(parsed["by_id"]["1001"]["is_spot"])
        self.assertEqual(parsed["by_id"]["1001"]["machine_type"], "e2-standard-2")
        self.assertTrue(parsed["by_id"]["1001"]["has_ext_ip"])
        self.assertEqual(parsed["by_id"]["1001"]["network_tier"], "STANDARD")
        self.assertTrue(parsed["by_id"]["1002"]["is_spot"])

        now = datetime(2026, 12, 16, 12, 0, tzinfo=timezone.utc)
        inventory = {
            "instances": [
                {
                    "id": "live-1", "name": "live-std", "region": "us-central1",
                    "machine_type": "e2-small", "status": "RUNNING",
                    "is_spot": False, "has_ext_ip": False, "network_tier": "STANDARD",
                }
            ],
            "disks": [],
            "unused_static_ips": 0,
        }
        vm_uptime_by_id = {"live-1": 100.0, "1001": 100.0, "1002": 100.0}
        vm_meta_by_id = {
            "1001": {"id": "1001", "name": "spot-box", "zone": "asia-east1-b", "region": "asia-east1"},
            "1002": {"id": "1002", "name": "spot-micro", "zone": "us-central1-a", "region": "us-central1"},
        }
        payload = backend._build_monitoring_estimate(
            "2026-12",
            {"gce_uptime_total": 300.0},
            vm_uptime_by_id,
            {},
            inventory,
            [],
            vm_meta_by_id=vm_meta_by_id,
            deleted_vm_audit=parsed,
            now=now,
        )
        svc_map = {s["service"]: s for s in payload["services"]}
        ce = svc_map["Compute Engine (公开价估算)"]
        sku_map = {s["sku"]: s for s in ce["skus"]}

        # Spot e2-standard-2 按 30% 折扣估算（100 * 0.0670 * 1.12 * 0.30 ≈ 2.25）
        spot_key = "spot-box (已删除 · e2-standard-2 · asia-east1 · Spot)"
        self.assertIn(spot_key, sku_map)
        self.assertAlmostEqual(sku_map[spot_key]["net"], round(100.0 * 0.0670 * 1.12 * 0.30, 2), places=2)

        # Spot e2-micro 不享受 Always Free 抵扣
        micro_key = "spot-micro (已删除 · e2-micro · us-central1 · Spot)"
        self.assertIn(micro_key, sku_map)
        self.assertEqual(sku_map[micro_key]["credits"], 0.0)
        self.assertGreater(sku_map[micro_key]["net"], 0.0)

        # Spot 实例外部 IPv4 应按 $0.0025/h（减去 1 小时免费）计费
        net_skus = {s["sku"]: s for s in svc_map["Networking & IPv4 (公开价估算)"]["skus"]}
        self.assertIn("外部 IPv4 (spot-box · 已删除 · STANDARD)", net_skus)
        self.assertAlmostEqual(net_skus["外部 IPv4 (spot-box · 已删除 · STANDARD)"]["net"], round(99.0 * 0.0025, 2), places=2)

        # 汇总与卡片指标清晰区分标准 vs Spot
        self.assertIn("含 2 台 Spot", ce["usage_summary"])
        metric_labels = {m["label"]: m["value"] for m in payload["categories"]["compute"]["metrics"]}
        self.assertIn("标准实例估算", metric_labels)
        self.assertIn("Spot 实例估算 (3折)", metric_labels)
        self.assertTrue(metric_labels["Spot 实例估算 (3折)"].startswith("2 台"))

    def test_gcp_monitor_queries_audit_only_when_deleted_vms_exist(self):
        live_inv = {
            "instances": [
                {
                    "id": "vm-1", "name": "n1", "region": "us-central1",
                    "machine_type": "e2-micro", "status": "RUNNING",
                    "is_spot": False, "has_ext_ip": False, "network_tier": "STANDARD",
                }
            ],
            "disks": [],
            "unused_static_ips": 0,
        }
        with (
            patch.object(backend, "API_KEY", ""),
            patch.object(backend, "BILLING_BQ_TABLE", ""),
            patch.object(backend, "CACHE_TTL_SECONDS", 0),
            patch.object(backend, "_query_compute_inventory", return_value=(live_inv, [])),
            patch.object(backend, "_query_cloud_run_specs", return_value=(None, [])),
            patch.object(backend, "_query_artifact_registry_storage", return_value=(None, [])),
            patch.object(
                backend,
                "_query_monitoring",
                return_value=_empty_mon_res(usage={"gce_uptime_total": 10.0}, vm_uptime_by_id={"vm-1": 10.0}),
            ),
            patch.object(backend, "_query_deleted_vm_audit_configs") as m_audit,
        ):
            _, status, _ = backend.gcp_monitor(FakeRequest(args={"month": "2026-12"}))
            self.assertEqual(status, 200)
            m_audit.assert_not_called()

        with (
            patch.object(backend, "API_KEY", ""),
            patch.object(backend, "BILLING_BQ_TABLE", ""),
            patch.object(backend, "CACHE_TTL_SECONDS", 0),
            patch.object(backend, "_query_compute_inventory", return_value=(live_inv, [])),
            patch.object(backend, "_query_cloud_run_specs", return_value=(None, [])),
            patch.object(backend, "_query_artifact_registry_storage", return_value=(None, [])),
            patch.object(
                backend,
                "_query_monitoring",
                return_value=_empty_mon_res(
                    usage={"gce_uptime_total": 30.0},
                    vm_uptime_by_id={"vm-1": 10.0, "del-9": 20.0},
                    vm_meta_by_id={"del-9": {"id": "del-9", "name": "old-spot", "zone": "us-central1-a", "region": "us-central1"}},
                ),
            ),
            patch.object(backend, "_query_deleted_vm_audit_configs", return_value=(None, [])) as m_audit,
        ):
            _, status, _ = backend.gcp_monitor(FakeRequest(args={"month": "2026-12"}))
            self.assertEqual(status, 200)
            m_audit.assert_called_once_with(["del-9"], ["old-spot"])

    def test_k8s_parsers_and_gcs_method_classifier(self):
        self.assertAlmostEqual(backend._parse_k8s_cpu("1000m"), 1.0)
        self.assertAlmostEqual(backend._parse_k8s_cpu("500m"), 0.5)
        self.assertAlmostEqual(backend._parse_k8s_cpu("2"), 2.0)
        self.assertAlmostEqual(backend._parse_k8s_cpu(""), 1.0)

        self.assertAlmostEqual(backend._parse_k8s_memory_gib("512Mi"), 0.5)
        self.assertAlmostEqual(backend._parse_k8s_memory_gib("256Mi"), 0.25)
        self.assertAlmostEqual(backend._parse_k8s_memory_gib("2Gi"), 2.0)
        self.assertAlmostEqual(backend._parse_k8s_memory_gib("1G"), 1e9 / (1024**3), places=5)
        self.assertAlmostEqual(backend._parse_k8s_memory_gib(None), 0.5)

        self.assertEqual(backend._classify_gcs_method("WriteObject"), "class_a")
        self.assertEqual(backend._classify_gcs_method("ListBuckets"), "class_a")
        self.assertEqual(backend._classify_gcs_method("ReadObject"), "class_b")
        self.assertEqual(backend._classify_gcs_method("GetBucketMetadata"), "class_b")
        self.assertIsNone(backend._classify_gcs_method("DeleteObject"))

    def test_cloud_run_mem_and_artifact_registry_exact_vs_fallback(self):
        now = datetime(2026, 12, 16, 12, 0, tzinfo=timezone.utc)
        inventory = {"instances": [], "disks": [], "unused_static_ips": 0}
        mon_u = {
            "cloud_run_requests": 1000.0,
            "cloud_run_instance_time": 100_000.0,
            "gcs_class_a": 120.0,
            "gcs_class_b": 450.0,
            "bigquery_queries": 0.05,
        }
        cr_time_by_svc = {("us-central1", "api"): 100_000.0}
        cr_specs = {"by_loc_svc": {("us-central1", "api"): {"cpu": 2.0, "mem_gib": 0.25}}, "by_svc": {}, "service_count": 1}
        ar_data = {"storage_gib": 1.5, "repo_count": 2}
        api_usage = {"total_requests": 42, "total_errors": 1, "services": [{"service": "run.googleapis.com", "requests": 42, "errors": 1}]}

        # 精确探测模式
        payload_exact = backend._build_monitoring_estimate(
            "2026-12", mon_u, {}, {}, inventory, [],
            cr_time_by_svc=cr_time_by_svc,
            cloud_run_specs=cr_specs,
            artifact_registry=ar_data,
            api_usage=api_usage,
            now=now,
        )
        ft_exact = {x["key"]: x for x in payload_exact["free_tier"]}
        self.assertEqual(ft_exact["cloud_run_cpu"]["used"], 200_000.0)
        self.assertEqual(ft_exact["cloud_run_cpu"]["status"], "exceeded")
        self.assertEqual(ft_exact["cloud_run_mem"]["used"], 25_000.0)
        self.assertEqual(ft_exact["artifact_registry"]["used"], 1.5)
        self.assertEqual(ft_exact["artifact_registry"]["status"], "exceeded")
        self.assertEqual(ft_exact["gcs_class_a"]["used"], 120.0)
        self.assertEqual(ft_exact["gcs_class_b"]["used"], 450.0)
        self.assertEqual(ft_exact["bigquery_queries"]["used"], 0.05)
        self.assertEqual(payload_exact["api_usage"]["total_requests"], 42)

        svc_map = {s["service"]: s for s in payload_exact["services"]}
        cr_skus = {s["sku"]: s for s in svc_map["Cloud Run (公开价估算)"]["skus"]}
        self.assertIn("Cloud Run Memory Allocation", cr_skus)
        self.assertEqual(cr_skus["Cloud Run Memory Allocation"]["usage"], 25_000.0)
        self.assertIn("Artifact Registry 镜像存储 (2 个仓库)", {s["sku"] for s in svc_map["Storage & Disk (公开价估算)"]["skus"]})

        # 无权限回退模式（默认 1 vCPU / 0.5 GiB 且 Artifact Registry 为 0 并带提示）
        payload_fb = backend._build_monitoring_estimate(
            "2026-12", mon_u, {}, {}, inventory, [],
            cr_time_by_svc=cr_time_by_svc,
            cloud_run_specs=None,
            artifact_registry=None,
            now=now,
        )
        ft_fb = {x["key"]: x for x in payload_fb["free_tier"]}
        self.assertEqual(ft_fb["cloud_run_cpu"]["used"], 100_000.0)
        self.assertEqual(ft_fb["cloud_run_mem"]["used"], 50_000.0)
        self.assertIn("roles/run.viewer", ft_fb["cloud_run_mem"]["note"])
        self.assertEqual(ft_fb["artifact_registry"]["used"], 0.0)
        self.assertIn("roles/artifactregistry.reader", ft_fb["artifact_registry"]["note"])

    def test_cloud_run_and_artifact_registry_403_warnings(self):
        fake_resp = SimpleNamespace(status_code=403, ok=False, json=lambda: {})
        fake_session = SimpleNamespace(get=lambda *a, **kw: fake_resp)
        with (
            patch.object(backend, "GCP_PROJECT_ID", "demo-proj"),
            patch.object(backend, "_get_cloud_ro_session", return_value=fake_session),
        ):
            cr_res, cr_warn = backend._query_cloud_run_specs()
            self.assertIsNone(cr_res)
            self.assertTrue(any("roles/run.viewer" in w and "后重试" in w for w in cr_warn))

            ar_res, ar_warn = backend._query_artifact_registry_storage()
            self.assertIsNone(ar_res)
            self.assertTrue(any("roles/artifactregistry.reader" in w and "后重试" in w for w in ar_warn))

    def test_service_disabled_and_non_403_http_error_messages(self):
        disabled_resp = SimpleNamespace(
            status_code=403,
            ok=False,
            json=lambda: {"error": {"status": "PERMISSION_DENIED", "details": [{"reason": "SERVICE_DISABLED"}]}},
        )
        err500_resp = SimpleNamespace(
            status_code=500,
            ok=False,
            json=lambda: {"error": {"status": "INTERNAL", "message": "backend error"}},
        )
        with patch.object(backend, "GCP_PROJECT_ID", "demo-proj"):
            with patch.object(backend, "_get_cloud_ro_session", return_value=SimpleNamespace(get=lambda *a, **kw: disabled_resp)):
                cr_res, cr_warn = backend._query_cloud_run_specs()
                self.assertIsNone(cr_res)
                self.assertTrue(any("未启用 Cloud Run Admin API" in w for w in cr_warn))

                ar_res, ar_warn = backend._query_artifact_registry_storage()
                self.assertIsNone(ar_res)
                self.assertTrue(any("未启用 Artifact Registry API" in w for w in ar_warn))

            with patch.object(backend, "_get_cloud_ro_session", return_value=SimpleNamespace(get=lambda *a, **kw: err500_resp)):
                ar_res, ar_warn = backend._query_artifact_registry_storage()
                self.assertIsNone(ar_res)
                self.assertTrue(any("HTTP 500" in w and "INTERNAL" in w for w in ar_warn))

    def test_artifact_registry_wildcard_400_falls_back_to_locations(self):
        def fake_get(url, params=None, timeout=10):
            if url.endswith("/locations/-/repositories"):
                return SimpleNamespace(
                    status_code=400,
                    ok=False,
                    json=lambda: {"error": {"status": "INVALID_ARGUMENT", "message": "wildcard not supported"}},
                )
            if url.endswith("/locations"):
                return SimpleNamespace(
                    status_code=200,
                    ok=True,
                    json=lambda: {"locations": [{"locationId": "us-central1"}, {"locationId": "asia-east1"}]},
                )
            if url.endswith("/locations/us-central1/repositories"):
                return SimpleNamespace(
                    status_code=200,
                    ok=True,
                    json=lambda: {"repositories": [{"sizeBytes": str(1024**3)}]},
                )
            if url.endswith("/locations/asia-east1/repositories"):
                return SimpleNamespace(
                    status_code=200,
                    ok=True,
                    json=lambda: {"repositories": [{"sizeBytes": str(512 * 1024**2)}]},
                )
            raise AssertionError(f"Unexpected URL: {url}")

        with (
            patch.object(backend, "GCP_PROJECT_ID", "demo-proj"),
            patch.object(backend, "_get_cloud_ro_session", return_value=SimpleNamespace(get=fake_get)),
        ):
            ar_res, ar_warn = backend._query_artifact_registry_storage()
            self.assertEqual(ar_warn, [])
            self.assertIsNotNone(ar_res)
            self.assertAlmostEqual(ar_res["storage_gib"], 1.5, places=3)
            self.assertEqual(ar_res["repo_count"], 2)

    def test_process_bigquery_rows_clamps_cross_month_boundary_dates(self):
        now = datetime(2026, 12, 13, 8, 0, tzinfo=timezone.utc)
        rows = [
            SimpleNamespace(
                d="2026-11-30", cur="USD", svc="Compute Engine", sku="VM A", unit="h",
                amt=5.0, gross=1.20, cred=-0.20, c_free=-0.20, c_promo=0.0, c_sud=0.0, c_cud=0.0,
            ),
            SimpleNamespace(
                d="2026-11-30", cur="USD", svc="Cloud Storage", sku="Free Bucket", unit="GiB",
                amt=1.0, gross=0.0, cred=0.0, c_free=0.0, c_promo=0.0, c_sud=0.0, c_cud=0.0,
            ),
            SimpleNamespace(
                d="2026-12-12", cur="USD", svc="Compute Engine", sku="VM A", unit="h",
                amt=8.0, gross=2.00, cred=-0.50, c_free=-0.50, c_promo=0.0, c_sud=0.0, c_cud=0.0,
            ),
            SimpleNamespace(
                d="2027-01-01", cur="USD", svc="Networking", sku="Egress", unit="GiB",
                amt=2.0, gross=0.30, cred=0.0, c_free=0.0, c_promo=0.0, c_sud=0.0, c_cud=0.0,
            ),
        ]
        res = backend._process_bigquery_rows(rows, "2026-12", now=now)
        self.assertIsNotNone(res)
        trend_by_date = {item["date"]: item for item in res["daily_trend"]}
        self.assertTrue(all(d.startswith("2026-12-") for d in trend_by_date))
        self.assertNotIn("2026-11-30", trend_by_date)
        self.assertNotIn("2027-01-01", trend_by_date)
        self.assertAlmostEqual(trend_by_date["2026-12-01"]["gross"], 1.20, places=2)
        self.assertAlmostEqual(trend_by_date["2026-12-01"]["net"], 1.00, places=2)
        self.assertAlmostEqual(trend_by_date["2026-12-31"]["gross"], 0.30, places=2)
        self.assertAlmostEqual(sum(d["gross"] for d in res["daily_trend"]), res["summary"]["gross_cost"], places=2)
        self.assertAlmostEqual(sum(d["net"] for d in res["daily_trend"]), res["summary"]["net_cost"], places=2)

        # 只有零费用的跨月记录时，不应在 1 号额外制造一条 0 费用柱子
        zero_rows = [
            SimpleNamespace(
                d="2026-11-30", cur="USD", svc="Cloud Storage", sku="Free Bucket", unit="GiB",
                amt=1.0, gross=0.0, cred=0.0, c_free=0.0, c_promo=0.0, c_sud=0.0, c_cud=0.0,
            ),
            SimpleNamespace(
                d="2026-12-12", cur="USD", svc="Compute Engine", sku="VM A", unit="h",
                amt=8.0, gross=2.00, cred=-0.50, c_free=-0.50, c_promo=0.0, c_sud=0.0, c_cud=0.0,
            ),
        ]
        res_zero = backend._process_bigquery_rows(zero_rows, "2026-12", now=now)
        self.assertEqual([d["date"] for d in res_zero["daily_trend"]], ["2026-12-12"])

    def test_bigquery_daily_details_and_untruncated_category_labels(self):
        now = datetime(2026, 12, 13, 8, 0, tzinfo=timezone.utc)
        long_sku = "Network Intelligence Center Topology Monitoring Active Entities"
        rows = [
            SimpleNamespace(
                d="2026-12-12", cur="USD", svc="Network Intelligence Center", sku=long_sku, unit="entity-h",
                amt=12.5, gross=1.50, cred=-0.50, c_free=-0.50, c_promo=0.0, c_sud=0.0, c_cud=0.0,
            ),
            SimpleNamespace(
                d="2026-12-12", cur="USD", svc="Networking", sku="External IP Charge", unit="h",
                amt=24.0, gross=0.12, cred=0.0, c_free=0.0, c_promo=0.0, c_sud=0.0, c_cud=0.0,
            ),
        ]
        res = backend._process_bigquery_rows(rows, "2026-12", now=now)
        self.assertIsNotNone(res)

        # 资源分类卡片标签必须保留完整 SKU 名称（不再截断前 32 字符）
        net_labels = [m["label"] for m in res["categories"]["network"]["metrics"]]
        self.assertIn(long_sku, net_labels)

        # 每日趋势包含按金额降序的当天明细
        day = res["daily_trend"][0]
        self.assertEqual(day["date"], "2026-12-12")
        self.assertEqual(len(day["details"]), 2)
        self.assertEqual(day["details"][0]["service"], "Network Intelligence Center")
        self.assertEqual(day["details"][0]["sku"], long_sku)
        self.assertAlmostEqual(day["details"][0]["net"], 1.00, places=2)
        self.assertEqual(day["details"][1]["sku"], "External IP Charge")

    def test_bigquery_e2_micro_from_e2_instance_core_free_tier_and_mon_fallback(self):
        now = datetime(2026, 12, 13, 8, 0, tzinfo=timezone.utc)
        # 1) 真实 GCP 账单：同区域混有 e2-micro (200h -> 50 vCPU-h, $1.09 全免) 与 e2-standard-2 (100h -> 200 vCPU-h, $4.36 实付)
        rows = [
            SimpleNamespace(
                d="2026-12-10", cur="USD", svc="Compute Engine",
                sku="E2 Instance Core running in Americas", unit="hour",
                amt=250.0, gross=5.45, cred=-1.09, c_free=-1.09, c_promo=0.0, c_sud=0.0, c_cud=0.0,
            ),
            SimpleNamespace(
                d="2026-12-11", cur="USD", svc="Compute Engine",
                sku="Micro Instance with burstable CPU running in Americas", unit="hour",
                amt=40.0, gross=0.34, cred=-0.34, c_free=-0.34, c_promo=0.0, c_sud=0.0, c_cud=0.0,
            ),
        ]
        res = backend._process_bigquery_rows(rows, "2026-12", now=now)
        self.assertIsNotNone(res)
        self.assertAlmostEqual(res["ft_usage"]["gce_e2_micro"], 240.0, places=2)

        # 2) 当月 BigQuery 仅有部分日期（如仅 1-2 号 24h），合并模式应取实时监控含已删除实例的较大值（50 + 120 = 170h，同时排除 Spot e2-micro）
        fake_bq = {
            "currency": "USD",
            "summary": {"gross_cost": 1.0, "credits_total": 0.0, "net_cost": 1.0, "credits_breakdown": {}, "days_elapsed": 13, "days_in_month": 31, "projected_net": 2.38},
            "daily_trend": [],
            "services": [],
            "categories": {},
            "ft_usage": {"gce_e2_micro": 24.0},
        }
        mon_res = _empty_mon_res(
            usage={"gce_uptime_total": 259.5},
            vm_uptime_by_id={"101": 50.0, "102": 120.0, "103": 30.0, "104": 59.5},
            vm_meta_by_id={
                "101": {"id": "101", "name": "live-free", "region": "us-central1", "reserved_cores": 0.25},
                "102": {"id": "102", "name": "deleted-free", "region": "us-west1"},
                "103": {"id": "103", "name": "deleted-spot-micro", "region": "us-central1"},
                "104": {"id": "104", "name": "asia-box", "region": "asia-east1", "machine_type": "e2-micro"},
            },
        )
        fake_audit = {
            "by_id": {
                "102": {"machine_type": "e2-micro", "is_spot": False, "region": "us-west1"},
                "103": {"machine_type": "e2-micro", "is_spot": True, "region": "us-central1"},
            },
            "by_name_zone": {},
            "by_name": {},
        }
        current_month = datetime.now(timezone.utc).strftime("%Y-%m")
        with (
            patch.object(backend, "API_KEY", ""),
            patch.object(backend, "BILLING_BQ_TABLE", "proj.ds.table"),
            patch.object(backend, "CACHE_TTL_SECONDS", 0),
            patch.object(backend, "_query_bigquery", return_value=fake_bq),
            patch.object(backend, "_query_monitoring", return_value=mon_res),
            patch.object(backend, "_query_deleted_vm_audit_configs", return_value=(fake_audit, [])),
            patch.object(backend, "_query_cloud_run_specs", return_value=(None, [])),
            patch.object(backend, "_query_artifact_registry_storage", return_value=(None, [])),
            patch.object(backend, "_query_compute_inventory") as m_inv,
        ):
            body, status, _ = backend.gcp_monitor(FakeRequest(args={"month": current_month}))
            self.assertEqual(status, 200)
            m_inv.assert_not_called()
            ft_map = {x["key"]: x for x in json.loads(body)["free_tier"]}
            self.assertEqual(ft_map["gce_e2_micro"]["used"], 170.0)

    def test_parse_audit_insert_entries_links_first_and_last_via_operation_id(self):
        entries = [
            # 结束日志（last=True）：有真实 instance_id，但没有 request.machineType
            {
                "operation": {"id": "op-123", "last": True},
                "resource": {"labels": {"instance_id": "999888", "zone": "us-central1-a"}},
                "protoPayload": {"response": {"targetId": "999888"}},
            },
            # 开始日志（first=True）：有 request.machineType，但 instance_id 为 "0" 或空
            {
                "operation": {"id": "op-123", "first": True},
                "resource": {"labels": {"instance_id": "0", "zone": "us-central1-a"}},
                "protoPayload": {
                    "request": {
                        "name": "free-micro-old",
                        "machineType": "zones/us-central1-a/machineTypes/e2-micro",
                        "scheduling": {"provisioningModel": "STANDARD"},
                    }
                },
            },
        ]
        parsed = backend._parse_audit_insert_entries(entries)
        self.assertIn("999888", parsed["by_id"])
        self.assertEqual(parsed["by_id"]["999888"]["machine_type"], "e2-micro")
        self.assertFalse(parsed["by_id"]["999888"]["is_spot"])
        self.assertEqual(parsed["by_id"]["999888"]["region"], "us-central1")

    def test_deleted_e2_micro_counted_with_live_e2_micro_when_system_label_present(self):
        now = datetime(2026, 12, 13, 14, 0, tzinfo=timezone.utc)
        inventory = {
            "instances": [
                {
                    "id": "new-vm-2", "name": "micro-new", "region": "us-central1",
                    "machine_type": "e2-micro", "status": "RUNNING",
                    "is_spot": False, "has_ext_ip": True, "network_tier": "STANDARD",
                }
            ],
            "disks": [],
            "unused_static_ips": 0,
        }
        vm_uptime_by_id = {"old-vm-1": 210.0, "new-vm-2": 5.5}
        # 即使 reserved_cores=2.0（e2-micro 的 2 个可突发 vCPU）且未查到审计日志，只要 Monitoring 返回 machine_type 就能准确累加
        vm_meta_by_id = {
            "old-vm-1": {
                "id": "old-vm-1", "name": "micro-old", "zone": "us-west1-b", "region": "us-west1",
                "machine_type": "e2-micro", "reserved_cores": 2.0,
            },
            "new-vm-2": {
                "id": "new-vm-2", "name": "micro-new", "zone": "us-central1-a", "region": "us-central1",
                "machine_type": "e2-micro", "reserved_cores": 2.0,
            },
        }
        payload = backend._build_monitoring_estimate(
            "2026-12", {"gce_uptime_total": 215.5}, vm_uptime_by_id, {}, inventory, [],
            vm_meta_by_id=vm_meta_by_id, deleted_vm_audit=None, now=now,
        )
        ft_map = {x["key"]: x for x in payload["free_tier"]}
        self.assertEqual(ft_map["gce_e2_micro"]["used"], 215.5)

    def test_process_bigquery_rows_extracts_latest_export_time(self):
        now = datetime(2026, 12, 13, 12, 0, tzinfo=timezone.utc)
        rows_with_ts = [
            SimpleNamespace(
                d="2026-12-10", cur="USD", svc="Cloud Storage", sku="Standard Storage", unit="GiB-mo",
                amt=2.0, gross=0.04, cred=-0.04, c_free=-0.04, c_promo=0.0, c_sud=0.0, c_cud=0.0,
                max_export_time=datetime(2026, 12, 13, 8, 0),  # naive -> UTC
            ),
            SimpleNamespace(
                d="2026-12-11", cur="USD", svc="Compute Engine", sku="E2 Micro", unit="hour",
                amt=10.0, gross=0.08, cred=-0.08, c_free=-0.08, c_promo=0.0, c_sud=0.0, c_cud=0.0,
                max_export_time="2026-12-13T10:30:00Z",
            ),
        ]
        res = backend._process_bigquery_rows(rows_with_ts, "2026-12", now=now)
        self.assertIsNotNone(res)
        self.assertEqual(res["bq_last_updated"], "2026-12-13T10:30:00+00:00")

        rows_no_ts = [
            SimpleNamespace(
                d="2026-12-10", cur="USD", svc="Cloud Storage", sku="Standard Storage", unit="GiB-mo",
                amt=2.0, gross=0.04, cred=-0.04, c_free=-0.04, c_promo=0.0, c_sud=0.0, c_cud=0.0,
            ),
        ]
        res_no_ts = backend._process_bigquery_rows(rows_no_ts, "2026-12", now=now)
        self.assertIsNone(res_no_ts["bq_last_updated"])

    def test_metadata_and_free_tier_sources_across_modes(self):
        current_month = datetime.now(timezone.utc).strftime("%Y-%m")
        fake_bq = {
            "currency": "USD",
            "summary": {"gross_cost": 1.0, "credits_total": -1.0, "net_cost": 0.0, "credits_breakdown": {}, "days_elapsed": 15, "days_in_month": 31, "projected_net": 0.0},
            "daily_trend": [],
            "services": [],
            "categories": {},
            "ft_usage": {"gce_e2_micro": 24.0, "gcs_storage": 2.0},
            "bq_last_updated": "2026-12-15T06:00:00+00:00",
        }
        mon_res = _empty_mon_res(
            usage={"cloud_run_instance_time": 100.0},
            vm_uptime_by_id={"101": 120.0},
            vm_meta_by_id={"101": {"id": "101", "name": "free-vm", "region": "us-central1", "machine_type": "e2-micro"}},
        )
        with (
            patch.object(backend, "API_KEY", ""),
            patch.object(backend, "BILLING_BQ_TABLE", "proj.ds.table"),
            patch.object(backend, "CACHE_TTL_SECONDS", 0),
            patch.object(backend, "_query_bigquery", return_value=fake_bq),
            patch.object(backend, "_query_monitoring", return_value=mon_res),
            patch.object(backend, "_query_deleted_vm_audit_configs", return_value=(None, [])),
            patch.object(backend, "_query_cloud_run_specs", return_value=(None, [])),
            patch.object(backend, "_query_artifact_registry_storage", return_value=(None, [])),
        ):
            body, status, _ = backend.gcp_monitor(FakeRequest(args={"month": current_month}))
            self.assertEqual(status, 200)
            data = json.loads(body)
            self.assertEqual(data["meta"]["data_source"], "bigquery+monitoring")
            self.assertTrue(data["meta"]["bigquery_configured"])
            self.assertEqual(data["meta"]["bq_last_updated"], "2026-12-15T06:00:00+00:00")
            self.assertFalse(data["meta"]["cr_specs_exact"])
            self.assertTrue(data["meta"]["is_current_month"])
            ft_map = {x["key"]: x for x in data["free_tier"]}
            self.assertEqual(ft_map["gce_e2_micro"]["source"], "monitoring")
            self.assertEqual(ft_map["gcs_storage"]["source"], "bigquery")
            self.assertEqual(ft_map["cloud_run_cpu"]["source"], "estimated")
            self.assertEqual(ft_map["artifact_registry"]["source"], "none")

        # 回退到 monitoring_estimate 模式
        mon_est_res = _empty_mon_res(
            usage={"cloud_run_requests": 5000.0, "cloud_run_instance_time": 100.0},
        )
        with (
            patch.object(backend, "API_KEY", ""),
            patch.object(backend, "BILLING_BQ_TABLE", "proj.ds.table"),
            patch.object(backend, "CACHE_TTL_SECONDS", 0),
            patch.object(backend, "_query_bigquery", return_value=None),
            patch.object(backend, "_query_monitoring", return_value=mon_est_res),
            patch.object(backend, "_query_compute_inventory", return_value=(None, [])),
            patch.object(backend, "_query_cloud_run_specs", return_value=(None, [])),
            patch.object(backend, "_query_artifact_registry_storage", return_value=(None, [])),
        ):
            body, status, _ = backend.gcp_monitor(FakeRequest(args={"month": current_month}))
            self.assertEqual(status, 200)
            data = json.loads(body)
            self.assertEqual(data["meta"]["data_source"], "monitoring_estimate")
            self.assertTrue(data["meta"]["bigquery_configured"])
            self.assertIsNone(data["meta"]["bq_last_updated"])
            self.assertFalse(data["meta"]["cr_specs_exact"])
            ft_map = {x["key"]: x for x in data["free_tier"]}
            self.assertEqual(ft_map["cloud_run_requests"]["source"], "monitoring")
            self.assertEqual(ft_map["cloud_run_cpu"]["source"], "estimated")
            self.assertEqual(ft_map["artifact_registry"]["source"], "none")


if __name__ == "__main__":
    unittest.main()
