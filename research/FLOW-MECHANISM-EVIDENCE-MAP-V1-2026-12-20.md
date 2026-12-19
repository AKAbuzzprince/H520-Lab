# H520-Lab｜资金流动机制证据地图 V1
2026-12-20 北京时间｜RESEARCH_ONLY / BLOCK_DATA_OBSERVABILITY｜数据截止 2026-09-24（含）｜预算 5/50。
## 研究主线冻结
唯一问题：在价格反应完成之前，能否辨识可观测的方向性交易压力，区分已完成的一次冲击与尚在持续的需求，并在个人可执行的跨日时间尺度上理解资金的集中、迁移与价格韧性？
资金方向的客观量与价格的预测量不是同一概念。每笔成交都有买卖双方；全市场成交额不是净资金流入。主动成交差刻画交易发起方向，不等于特定主体的仓位变化。只有已定义主体范围、可核验净买卖或持仓变化，才能谈该主体资金迁移。成交价格受主动压力与对手盘流动性共同影响，涨幅不能单独识别买方资金。
本次审计读取 52 个历史运行的 55 个 job 日志（53 个程序成功、2 个失败）。下列裁决来自实际日志的科学门禁，不是把 GitHub 绿色状态当成研究成功；本次未独立复算原始数据、未新增取数或统计实验，也不把历史复用样本当盲测。完整摘要索引见 [FLOW-MECHANISM-EVIDENCE-INDEX-V1.json](FLOW-MECHANISM-EVIDENCE-INDEX-V1.json)。
## 证据地图（先测量，再机制，再领先性）
| 问题 | 已核实证据（运行/科学门禁） | 裁决 |
|---|---|---|
| 识别：普通5分钟行情是否能观测买卖主动方向？ | [OBS01](https://github.com/AKAbuzzprince/H520-Lab/actions/runs/50341307745) 7923窗口，等块平衡准确率41.83%，仅1/12块≥55%。[TICK01](https://github.com/AKAbuzzprince/H520-Lab/actions/runs/50347770600) 8195窗口73.69%，10/12块≥55%；[TICK02](https://github.com/AKAbuzzprince/H520-Lab/actions/runs/50353343355) 独立续验7784窗口68.34%，仅8/11块满足门槛，科学门禁失败。 | OHLCVA不是带符号资金数据。逐笔无符号重建初验通过但续验未过预注册覆盖门禁；禁止将其当可靠真实流。 |
| 冲击：相近主动交易压力下，薄对手盘是否放大当时价格响应？ | [LIQ01](https://github.com/AKAbuzzprince/H520-Lab/actions/runs/50257544059) 9/11合格块同向，等块增量+2.314bp；[LIQ02](https://github.com/AKAbuzzprince/H520-Lab/actions/runs/50262218586) 11/12块同向，+3.238bp，1143对。 | 重复支持同期条件机制；薄是可见对手深度，不等于小市值或抛压必然少；非因果定律与Alpha，只保留未来执行过滤资格。 |
| 冲击后跟随价格是否仍有优势？ | [LIQ03](https://github.com/AKAbuzzprince/H520-Lab/actions/runs/50268836303) 历史匹配样本的前瞻两侧门禁失败：买方薄盘绝对方向响应-0.286bp（337对）；[L2-05](https://github.com/AKAbuzzprince/H520-Lab/actions/runs/50245943912) 37事件、4/8可评估块正向，低于75%门禁。 | 孤立冲击的后续价格及薄盘后续价格假设终止；不通过择边、调参、换时间窗口复活。 |
| 持续：主动方向是否延续？ | [PERSIST02](https://github.com/AKAbuzzprince/H520-Lab/actions/runs/50295945572) 13668相邻窗口，12/12块为正，等块差0.14142；[ORD01](https://github.com/AKAbuzzprince/H520-Lab/actions/runs/50362818877) 13709相邻转移、12/12块为正、等块差0.20327，但ID层，不是投资者身份。 | 分钟级主动方向延续受到支持；与拆单一致而非唯一证明拆单。没有跨日或交易Alpha资格。 |
| 跨日持续、确认和提前捕捉 | [PERSIST01](https://github.com/AKAbuzzprince/H520-Lab/actions/runs/50289024320) 88相邻日，4/10块正向，等块差-0.05631，买方后续均值-0.06594；[TURN01](https://github.com/AKAbuzzprince/H520-Lab/actions/runs/50318726843) 两侧确认效应均未通过；[LEAD01](https://github.com/AKAbuzzprince/H520-Lab/actions/runs/50323180576) 支持样本不足；[XS01](https://github.com/AKAbuzzprince/H520-Lab/actions/runs/50357935602) 125股票日、3/11块正向，等块偏秩相关-0.12357。 | 已测简单跨日续流、确认及全日截面方向不成立于冻结门禁。LEAD01是支持不足，不能称普遍机制被证伪。 |
| 韧性：抵抗卖压与真实补单是否可识别？ | [RES01](https://github.com/AKAbuzzprince/H520-Lab/actions/runs/50277362974) 仅可见深度数据门禁；[RES02](https://github.com/AKAbuzzprince/H520-Lab/actions/runs/50280660601) 120 QA日、0合格块，未识别真实补单。 | 看见价稳不能单独称吸筹；尚未验证真实流动性回补/承接行为。RES02不放松门槛重跑。 |
| 盘口重建与资金身份 | [IDQA](https://github.com/AKAbuzzprince/H520-Lab/actions/runs/50453078440) 12日、解释暂停；[BRD01](https://github.com/AKAbuzzprince/H520-Lab/actions/runs/50454229104) 12块、买176对/卖213对，方向未通过；[BOOKQA](https://github.com/AKAbuzzprince/H520-Lab/actions/runs/50456690455) 4/4生命周期QA；[RECON](https://github.com/AKAbuzzprince/H520-Lab/actions/runs/50457931989) 0/4重建；[AUCQA](https://github.com/AKAbuzzprince/H520-Lab/actions/runs/50459486271) 1/4竞价；[SOURCEQA](https://github.com/AKAbuzzprince/H520-Lab/actions/runs/50500015956) 三流未认证；[SEQQA](https://github.com/AKAbuzzprince/H520-Lab/actions/runs/50502729986) G0仍阻塞。 | 不重启L2重建。原FDT-H01–H03/H05依赖G0而未测试；撤单、挂单年龄、真实回补不作为既有Alpha。ID/订单不是投资者。 |
| 迁移：同行资金能否领先目标？ | [PEER01修复报告](https://github.com/AKAbuzzprince/H520-Lab/actions/runs/50480063356) 15790分钟行，等日期相对MSE改善+0.144631%；[PEER02去重修复](https://github.com/AKAbuzzprince/H520-Lab/actions/runs/50496402113) 144股票日、15224分钟行，+0.065331%；[PRICE01](https://github.com/AKAbuzzprince/H520-Lab/actions/runs/50498540927) 13040分钟行，延迟价格等日期相对MSE改善-0.010448%，即误差反升。 | 同期/同行流共振微弱复验支持；未证明资金从A转移到B，更不具有延迟价格预测证据。严格区分同向共同冲击与实际迁移，终止该Alpha方向。 |
| 交易主体：游资席位是否能识别持续净流？ | [CXQ01](https://github.com/AKAbuzzprince/H520-Lab/actions/runs/50044102288) 758公开披露原始行、202单日事件；[CXQ02](https://github.com/AKAbuzzprince/H520-Lab/actions/runs/50055314714) 行为及收益门禁均失败；[CXQ10](https://github.com/AKAbuzzprince/H520-Lab/actions/runs/50109853087) 共488观察股票日期键、202单日、286歧义；仅描述资格。 | 龙虎榜单席位只观测异常披露事件，不代表陈小群本人、不代表仓位、非完整流水；缺披露是未知而非零。既有源不能无偏地测跨日资金迁移。 |
## 数据约束和准入
[DATA CORE V2](https://github.com/AKAbuzzprince/H520-Lab/commit/02ad9550b7eb9bf583797a8855caad5fda734901) 已核验恢复：10,285,356开发日线、2019年以来5,406,878条基本有效日线；目录18项、准入6项，仅PASS_RESEARCH_PROXY_ONLY。分钟QA不等于完整历史分钟数据；L2有授权限制且未持久化；行业、指数和ETF价格仅PROFILE_ONLY，不是资金方向。现有完整价格样本再大也不能替代缺失的方向性主体数据。
CXQ01 已存在 artifact 17111430751（2027-03-17 11:38:50 UTC到期，元数据核验未重下载），CXQ10 artifact 17144100422；公开异常交易披露适用事件描述，不准作无遗漏的逐日仓位账本。FRA04 ETF申赎源未达覆盖门槛、FRA05融资数据源中断、FRA02的既定方向关闭；遵循既有结项，不重启；此处不把源阻塞解释为经济机制失败。V2仓库恢复包 artifact 17323240167 仅到期前可恢复且必须核对内部哈希，永久私有备份未完成。
## 下一步唯一门禁：FDT-SOURCE-ADMISSION-01
状态 BLOCK_DATA_OBSERVABILITY：目前未认证可以观察跨日同一主体类别在股票间净买卖/持仓变化的完整有时间戳历史数据。下一步只做既有及合法可复现的源资格验收，不做收益和价格预测实验、不再抓取同一失败源。项目仍以资金流向为主；不新建泛量价因子。
必须预先固定：
1. 观测量：有明确定义的主体类别、证券及交易日期的净买卖（买入-卖出），或可核验的净持仓变动（剔除公司行为、估值变化）。不得用股价涨跌、成交额、大单代理替代。
2. 可用时点：原始交易日与首次公开/可得时点分列；历史版本、证券映射及公司行为；盘后信号最早在真实可得时点之后，交易不得使用未来信息。
3. 覆盖：列预期与实际主体-证券-日键，区分真实零、缺披露、暂停、修订；来源授权、可重复取得、历史覆盖及快照完整性，样本截止2026-09-24；限定沪深主板。缺失非随机（龙虎榜）不得补零。记录范围限定、归因及独立核验；不许以局部覆盖冒充整个市场。
4. 无合格源即停在数据门禁。若通过，才预注册唯一机制实验：跨日未完成的同类主体交易压力是否在真实时间上持续/迁移；以随后该主体净交易为首要结果，先不以价格或收益选参。对同期共同冲击、市场/行业共同变化与相邻日内生性建立对照；分离描述与预测，独立日期块和样本外预先冻结。正式的实验定义/阈值须待数据合同明确，且从第6/50次另行编号；当前不启动。
## 研究治理
记录的薄盘口/分钟延续是机制层成果而非必然盈利律。拒绝“只要资金进场就必然继续涨、跌得慢”的先验；是否有承接必须用事前可见流与后续响应来区分。只有具备真实时间顺序及独立证据的机制才允许进入T+1、2万元整数手/费用/滑点/涨跌停条件的影子账户验证。原CONSENSUS S25不变，无实盘。预算仍5/50、封存区不触碰、main不修改。此次为审计与文档归档，不消耗新实验配额。
