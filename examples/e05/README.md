# E05 · R9 单事件最小研究团队实践与离线录入核账

本示例限定一次本地公告核查，不接入调度内核或新服务，不预置正式题答案，
不调用真实模型或进行投资建议。它由三个小模块组成：

- `team_model.py`：从公开委托材料计算核查结果；研究员用正则+精确有理数，
  独立复核员用分句扫描+精确有理数，两条提取路径分开；负责人采用前用两条
  路径与原始材料复算校验。无固定答案常量。
- `team_worker.py`：本地确定性工作器，由 Takt runner 经 Capsule
  ProcessAgentRuntime 启动；只读取封存的公开题面/材料文件并返回结构化 JSON，
  不读取模拟计划、答案或其它任务路径。
- `e05.py`：Takt 公共 HTTP 接口驱动本地角色步骤（独立 analyst/reviewer
  flows、真实 controller/runner/Capsule 产物与 attempt），封存实际产物、
  执行确定性采用规则、输出 `report.json` 与一页 `brief.md`；支持中断恢复
  （`--stop-after-first`、`--stop-after-dispatch`、`resume`）与只读 `reopen`。
- `ingest.py`：离线逐条录入核账：按角色核对封存回包、输入/委托绑定、
  工件哈希、离线重放、证据/引用/两位小数校验，输出缺证项；共用初判尝试按
  attempt id 去重只计一次；模拟/研发/工具交互/自报回执不计为 Takt 实测。
- `delegation.json`：brain 公开委托的同摘要副本（不含答案文件），用于独立检出。

## 岗位与判定

- 研究负责人 L01：检查岗位/预算/授权与材料取得时点，派工两份独立核查，
  按确定性规则决定采用、保留未决或停止；不代替复核员作答。
- 研究员 A01 / 独立复核员 V01：收到相同公开材料和口径，分别经 Takt 独立
  尝试交回结构化结果；各自封存实际产物与 attempt 标识。
- 采用条件：两份结果均在列、角色/成员/attempt 独立且封存完整；公开原件
  金额与引用支撑所选数值；未把相对快报下调幅度或营业利润增幅当同比；按
  未舍入有理数比较阈值并显示两位小数；任意缺证、分歧、篡改、撤权、内容变化、
  重复尝试或相同错数均不自动采用；负责人在采用时不挑选有利答案。
- 未取得有效更正材料时保留旧判断和原时间来源且不启动新核查；预算不足、
  岗位冲突或撤权直接停止并保留缺口。采用前校验限定材料事实：重复/缺失
  文档标识、无关或悬空更正目标、未知/无时区/矛盾时间、晚于截止的公开日期、
  单位口径不一致、负数金额、原文与已有判断来源不符均在派发前阻止并写缺口；
  金额须有完整正数+委托单位上下文（缺单位/未知币种/Unicode 负号拒绝），未来未取得
  材料的正文/单位不改变当前旧判断（时点未知或先取得后公开矛盾仍拦截）。
  简报只面向所有者说明事实、依据、消耗、未知和下一步，不是投资建议。

## 复现

```bash
# 正常单事件（真实 Takt controller/runner + Capsule 本地确定性工作器）
python3 takt/examples/e05/e05.py run \
  --controller /tmp/takt-r9-build/takt_controller \
  --runner /tmp/takt-r9-build/takt_runner_app \
  --delegation takt/examples/e05/delegation.json \
  --out /tmp/r9-run

# 中断恢复与只读重复通知
python3 takt/examples/e05/e05.py run ... --out /tmp/r9-recover --stop-after-first
python3 takt/examples/e05/e05.py resume --controller ... --runner ... --out /tmp/r9-recover
python3 takt/examples/e05/e05.py reopen --out /tmp/r9-recover

# 离线逐条录入、重放与缺证报告（可选 --controller-usage 独立控制器用量记录）
python3 takt/examples/e05/ingest.py verify \
  --delegation /tmp/r9-run/sealed/delegation.json \
  --sealed /tmp/r9-run/sealed_responses.json \
  --out /tmp/r9-ingest

# 测试（CTest 由 SQLite+Capsule 构建自动注册为 takt_e05_tests）
TAKT_R9_CONTROLLER=/tmp/takt-r9-build/takt_controller \
TAKT_R9_RUNNER=/tmp/takt-r9-build/takt_runner_app \
python3 -m unittest discover -s takt/examples/e05/tests -v
```

## 结构与恢复边界

- `work_state.json` 持久记录派工前登记、封存角色、实际 Takt attempt/工件
  摘要与缺口；`sealed/` 保存公开题面、实际输出副本和委托副本；
  `sealed_responses.json` 供 `ingest.py` 离线核对。
- 已有封存结果只校验不重跑；已派发未封存尝试先用原 flow id/幂等键查
  Takt 记录，查到成功产物则恢复封存而不新增 attempt，无法确认或篡改则停止并
  标 `pending_review`；已完成工作只读 `reopen` 不增加尝试。重开/恢复若发现封存
  工件、prompt、内部委托副本（完整 SHA 摘要）或 Takt 产物损坏/缺失/变更，则保留
  历史采用记录但撤销当前有效性（`invalidated_evidence`、当前采用字段为空），不
  重发工作、不覆盖原始报告。
- `ingest.py` 区分“文件回执声明 / 可归因导入声明 / 已验证 Takt 实测”：封存回执
  自带 `source` 字符串不会直接成为实测；`--controller-usage` 文件同样只证明存在
  声明，离线没有独立在线控制器查询，故 `takt_measured_status=unverified`、
  `takt_measured_tokens=null`；字段完整、绑定实际封存尝试且不冲突的声明单列为
  `imported_declaration_tokens`（共享初判按 attempt 去重）并明确标为未核验；
  无对应尝试、冲突、不完整或与本地确定性回执冲突的声明列缺口并排除；自报/模拟/
  工具/研发回执单列并给缺口，缺失回执明确列出；同时校验顶层 input_version 与
  attempt_id=job_id:lease_id。
- 只支持单写者本地串行流程；并发写者/跨机恢复不在范围内；注册持久化前崩溃
  的极小窗口不由本演练覆盖；真实模型入口保持关闭，本地工作器不产生模型
  token 账单，研发会话耗费不计入实验口径；所有结果均不作投资建议。
