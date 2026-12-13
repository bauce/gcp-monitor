# GCP 账单与用量监控（纯静态 PWA + Cloud Run Python 函数）

无需 Dockerfile，无需常驻进程：**前端访问时才按需触发 Cloud Run 函数，无请求时自动缩容到 0**（基本完全落在 Cloud Run 免费额度内）。

```text
gcp_monitor/
├── backend/               # 仅 2 个文件，直接部署为 Cloud Run 函数
│   ├── main.py            # 函数入口：gcp_monitor
│   └── requirements.txt
├── frontend/              # 纯静态 PWA，直接传到 Cloudflare Pages / GitHub Pages 等
│   ├── index.html
│   ├── styles.css
│   ├── app.js
│   ├── manifest.webmanifest
│   ├── sw.js
│   └── icons/
└── README.md
```

---

## 第一步：部署 Python 函数到 Cloud Run（二选一）

> 如需精确的费用、抵扣（Credits）与 SKU 用量，请先在 [GCP Billing Export](https://console.cloud.google.com/billing/export) 开启 **Standard usage cost** 导出到 BigQuery（免费），记下表名：`项目ID.数据集.gcp_billing_export_v1_XXXXXX`。

### 方式 A：直接在 GCP 网页控制台粘贴（最简单）
1. 打开 **GCP Console → Cloud Run → 编写函数（Write a function）**。
2. 运行时选 **Python 3.12**，函数入口点填 **`gcp_monitor`**，区域选 `us-central1`，认证选 **允许未经身份验证的调用**。
3. 把 `backend/main.py` 和 `backend/requirements.txt` 的内容直接粘贴进网页编辑器。
4. 在「变量和密钥」里添加环境变量：
   - `GCP_PROJECT_ID`：你的 GCP 项目 ID
   - `BILLING_BQ_TABLE`：BigQuery 账单表名（可先留空，仅看实时用量）
   - `API_KEY`：你自己定的一串访问密码
   - `CORS_ORIGINS`：先填 `*`（上线后可改为你的静态网站域名，多域名用英文逗号分隔）
   - 可选环境变量：
     - `CACHE_TTL_SECONDS`：后端内存缓存秒数，默认 `600`（设为 `0` 可禁用缓存）
     - `FILTER_BY_PROJECT`：是否仅统计当前 `GCP_PROJECT_ID` 的 BigQuery 账单，默认 `false`
     - `DEFAULT_CURRENCY`：默认展示币种，默认 `USD`
5. 点击创建即可得到一个 `https://...run.app` 地址。

### 方式 B：命令行一条命令部署
```bash
cd backend

gcloud run deploy gcp-monitor-fn \
  --source . \
  --function gcp_monitor \
  --base-image python312 \
  --region us-central1 \
  --allow-unauthenticated \
  --memory 256Mi \
  --set-env-vars "GCP_PROJECT_ID=你的项目ID,BILLING_BQ_TABLE=项目ID.数据集.gcp_billing_export_v1_XXXXXX,API_KEY=你的密钥,CORS_ORIGINS=*"
```

> 权限提示：确保该函数使用的服务账号具备三个核心只读角色：`roles/bigquery.dataViewer`、`roles/bigquery.jobUser`、`roles/monitoring.viewer`。如需启用以下增强探测能力，可按需授予对应只读角色（未授权时会自动在页面提示并优雅回退）：
> - `roles/compute.viewer`：读取真实 VM 机型、区域、Spot、磁盘类型与外部 IPv4
> - `roles/logging.viewer`：从 Admin Activity 审计日志还原已删除实例的 Spot 折扣与精确机型
> - `roles/run.viewer`：读取各 Cloud Run 服务的真实 vCPU 与内存规格（精确计算内存 GiB-秒 与 vCPU-秒）
> - `roles/artifactregistry.reader`：实时读取 Artifact Registry 仓库存储大小

---

## 第二步：部署静态前端（PWA）

把 `frontend/` 目录直接托管到 Cloudflare Pages、GitHub Pages、Vercel 或任意静态空间：
- 打开网页 → 点击右上角 **「设置」** → 填入 Cloud Run 函数地址与 `API_KEY` → 保存即可。
- 也可以把地址直接写进 `frontend/app.js` 顶部的 `DEFAULT_API_URL` 后再上传。

---

## 本地测试

```bash
python3 -m unittest discover -s tests -v
```
