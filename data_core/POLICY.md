# DATA-CORE V2.0 — H520-Lab 数据资产目录和准入
状态：INFRASTRUCTURE / RESEARCH ONLY；预算保持 FRA 5/50；不新增Alpha实验，不改 main / S25 / ADV-GAP。开发截止 2026-09-24，严禁读取后续数据（含预热），不提交实际订单。

## 架构
- 原始层：公开、授权或既有数据源，按来源/版本/哈希/字段/范围/可用时点登记；单一冻结日线源 FREE_DATA_v0（只读）。
- 分析层：恢复原始 V1.2 候选 Parquet 和隔离边界。不重算或修改历史价格；严禁跨 clean_seg 比值、把 quote_return 当总收益、使用 research_close 作真实申报价。
- 执行层：原 FRA01 30 人工用例与普通主板 T+1 代理。实际历史限价、竞价成交、现金公司行为未认证，禁止账户级真实执行资格。
- 专项层：分钟/L2取数及证据不等于持久化历史库；ETF份额、融资两条数据门禁失败不等于Alpha失败。禁止自动补采/重试。只登记，不复制原始 L2 或分钟资料。
- 目录层：catalog_v2.json 是可审计索引；状态反映证据而非文件是否曾下载。PROFILE_ONLY 不是可用；部分/阻塞/缺失一律拒绝。新资产先登记来源和历史可知性，基于真实数据核验后才通过。

## 恢复已有资产
原 V1.2 run 49128732303 / artifact 16682277244 的原文件计划2027-01-12到期；本分支只使用相同公开仓库内既有研究产物，逐文件 SHA256/合同/实际行数复核后保存原内容为同权限 Actions artifact，申请90天保留。**不是永久存储，不做公开 Release、不扩散原始授权数据。** 公共仓库的 Actions 产物有最大保留期；新的保留期须以实际 artifact metadata 为准。私有长期备份尚需独立合规存储，已知下载连接器大文件失败；不得声称永久备份完成或擅改仓库可见性。
可复建链：冻结来源 https://github.com/noblechang/a-share-data/releases/tag/FREE_DATA_v0，下载 ashare_pit.duckdb 后对 SHA256；精确原 workflow commit c927c1ca9d52cf6fe692bd8460a9851460e0bd05。scripts/data_core_v12_rebuild.py 是其逐行提取的已运行 Python 源码；requirements-v12.txt 锁定该次日志的四个已安装依赖版本；依赖树与操作系统未完全锁死，不保证不同环境文件字节完全一致。优先恢复原始文件；若原 artifact 失效，按冻结源码重建并复核质量/数据范围，再形成新版本和新哈希；不得冒充原文件。
重建仅在非生产工作目录中：
```bash
python -m venv .venv
source .venv/bin/activate
pip install -r /path/to/H520-Lab/data_core/requirements-v12.txt
# 从上述 pinned release 获取 ashare_pit.duckdb 到当前目录
echo '95601e2f1f5b62595a80e735a52da3a64c7446ebe7f8c984e3394b96f90e4778  ashare_pit.duckdb' | sha256sum -c -
mkdir data-core
cp /path/to/H520-Lab/scripts/data_core_v12_rebuild.py data-core/audit.py
python data-core/audit.py
(cd data-core && sha256sum -c SHA256SUMS.txt)
python /path/to/H520-Lab/scripts/data_core_v2.py verify --raw ashare_pit.duckdb --clean data-core --out reports
```
不得覆盖已存在的目录，先隔离重建。原工作流无需改动。

## 数据门禁（新研究入口）
每次拟提出Alpha前先提交要求 JSON（开始/结束日期、purpose、asset ID、真实字段），为所有使用的数据声明依赖。当前仅 mechanism_proxy / quote_features / execution_proxy 允许；account_certified 被明确拒绝。实际验证报告必须由同次运行从真实文件生成。未知资产、缺失字段、覆盖超出、未核验或封存日期全部 BLOCK 不启动研究。
```bash
python scripts/data_core_v2.py selftest
python scripts/data_core_v2.py verify --raw ashare_pit.duckdb --clean data-core-v12 --out data-core-v2-reports
python scripts/data_core_v2.py preflight --plan data_core/example_proxy_requirement.json --report data-core-v2-reports/DATA_ASSET_REPORT.json --raw ashare_pit.duckdb --clean data-core-v12
```
PASS_RESEARCH_PROXY_ONLY 只说明当前资产具备声明的代理研究口径，不代表每个交易日/事件全覆盖、统计独立性、PIT 历史修订认证或交易收益。具体实验仍须预注册样本覆盖门槛、因果时点、费用、风险和证伪条件。不得使用 PROFILE_ONLY/BLOCKED_SOURCE 规避门禁。其他表（行业、指数日线、ETF价格）的实际字段/日期/键检查只作画像；不得据此宣布可交易。
不从数据资产目录推测操盘身份或主力资金；不自动打开备选策略。

## 日常维护
本独立分支提供 push/workflow 手动触发核验；不触碰主分支既有生产调度。GitHub 的 schedule 需要在默认分支配置，因此这次不声称定时自动续期；如需长期无人维护，需独立私有存储或待用户选择的维护配置。期满前保留可复建代码/依赖/源哈希/原始备份证明。禁止自动重复接口取数、未授权数据再分发、过度消耗存储及重复检验。
