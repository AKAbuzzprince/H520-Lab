# H520-BURST V1.0｜结项裁决
2026-12-14 | STOP_BRANCH / RESEARCH_ONLY / ALPHA_NOT_VALIDATED / FILLS_NOT_VALIDATED

## 冻结依据
Astra独立审计及BURST-D1任务书（用户提供 BURST_AUDIT(1).md 与 NEXT(1).md）。D1仅改变预测目标；原11特征、年度扩窗、候选支持、四席位、75.2bp成本代理、封存边界均保持。不得因结果而另试回归、分类、阈值或退出优化。
- BURST01: https://github.com/AKAbuzzprince/H520-Lab/actions/runs/49204028804
- BURST02: https://github.com/AKAbuzzprince/H520-Lab/actions/runs/49207307985
- BURST03: https://github.com/AKAbuzzprince/H520-Lab/actions/runs/49208127016
- D1: https://github.com/AKAbuzzprince/H520-Lab/actions/runs/49212500858
- D1固定提交 6ba71422f41033bc7adee43a90f207c0634a23d3；成功job 151395241128；artifact 16717167384，37983144 bytes；workflow .github/workflows/h520-burst-d1.yml。
本次核验成功运行日志与输出标签，未独立下载复算最终产物字节，不将运行成功等同于独立审计。原始基准复现1154日、4616席、得分最大误差1.86e-13，2308组日收益复核通过；归因舍入误差最大3.12e-8。开发集截止2026-09-24，无账户回测。禁止读取2026-09-25及以后封存样本。

## D1实证
| 指标 | D1 | MODEL4 | VOL4 | POOL |
|---|---:|---:|---:|---:|
| 五日涨停率% | 9.22877 | 17.78596 | 15.85789 | 5.73015 |
| 五日净收益代理% | -0.58708 | -0.52641 | -0.75397 | -0.58322 |
| 缺失全损压力% | -1.47530 | -2.49781 | -2.46541 | -1.13588 |
| 净收益<=-10%比例 | 5.67591% | 9.72704% | 10.57192% | 4.03613% |
| 最差5%平均收益% | -13.80923 | -16.99023 | -17.11911 | -12.38860 |
D1四席已买4610、未买6、退出未知41、已知4569，B标签覆盖100%、已入收益覆盖99.11%。MODEL4对应4602、14、91、4511。D1涨停组毛贡献+0.99556224pp，非涨停组-0.83162369pp，费用-0.75102253pp；MODEL4 +1.85089626pp、-1.62758538pp、-0.74971924pp。D1风险改善与上尾收益下降抵消，不能宣称因果或所有潜在量价信息均无效。

## 主检验（百分点，Bonferroni四项家族95%同时区间）
| 对照 | D1差 | 门槛 | 区间 | 通过 |
|---|---:|---:|---|---|
| CASH | -0.58708 | +0.50 | [-1.09769,-0.04264] | 否 |
| MODEL4 | -0.06068 | +0.25 | [-0.41085,+0.32919] | 否 |
| VOL4 | +0.16689 | +0.25 | [-0.24713,+0.58423] | 否 |
| POOL | -0.00387 | +0.25 | [-0.28693,+0.26602] | 否 |
支持门槛通过，四个经济主门槛均失败。逐年删除绝对收益均负，100bp费用净-0.83476%，全损压力净-1.47530%。整手重建单边20bp滑点D1 -0.33216%，MODEL4 -0.29468%（与审计-0.295%在舍入范围内）；原diagnose.py缺失，非完全复现。真实历史证券身份、交易限价、买卖成交、退市回收、佣金和独立样本均未认证。精确整手协议仍BLOCKED，但不影响主检验拒绝。
GATES: primary_support=true; primary_all=false; loo_absolute_relative=false; stress_100bp_full_loss=false; lot_reconstructed_positive=false; lot_replay_rounding=true; lot_exact_protocol_reproduced=false; down10_not_worse=true; worst5_not_worse=true; nonB_contribution_improves=true.
原运行STATUS=BURST_D1_DEVELOPMENT_COMPLETE; verdict=STOP_BRANCH; formal_gate=BLOCKED_NOT_CERTIFIED。

## 保留与停止
保留：裸520作为价格修复状态描述；BURST02作为开发集上尾事件风险排序工具（对换手基准具有增量预测力，未认证为实盘信号）；条件收益分解、明确区分涨停预测和经济价值、交易约束、反事实与负结果均可供其他研究使用。
停止：以提高涨停率为目标优化；缩量/均线收敛线性增广；直接净收益替代模型继续试错；本分支退出时间、阈值或回归分类寻优；实盘及账户晋级。不能据此证明所有未来新信息、非线性关系、其他期限或520状态都无价值，但无独立新机制及新增信息不重启。CA-01公告机制研究保持原冻结协议，未因本结项变更。
