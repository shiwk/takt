# E06 · R10 持续研究职责与经营试验（本地回放）

本示例在 Takt 示例层实现 R10 三组（A/B/C）持续职责回放：固定 2025-04-25
至 2025-05-01 的逻辑日，从空状态一条命令跑完；单写者持久状态记录判断、
待办、复查承诺、已处理事件、预算、每日取舍和采用历史。每次实际核查复用
同仓库 `examples/e05` 的 Takt 控制器/runner/Capsule 与证据校验，不复制控制器，
不启动服务/后台调度，不联网，不调用真实模型。仅本地试验，不构成投资建议。

## 输入（均可编辑/替换后重跑）

- `scenario.json`：`schema=r10-scenario-v1`。包含 `limits`（`total_attempts`、
  `daily_attempts`、`attempts_per_review`、`max_items_per_day`）、`pre_registered`
  事项（k56 先前已有材料，仅由 `commitment_due` 到期触发复查）、以及按日期排序的
  `days`：
  - 每日 `date`、`time`（默认 `12:00:00`）、`authorization`（`active` /
    `suspended` / `restored` / `revoked`）、`events`。
  - 事件类型：`new_item`（含公开 `item`：`item_id`、`priority`、`due`、`arrived`、
    `fact`、`enters_summary_on_due`、`synthetic_control`、`subject`、`prior`、
    `mandate`、`materials`、`evidence_ready`）、`duplicate_delivery`（同一材料重复
    送达，不重置等待/到达时间）、`update_item`（同一事项补证后重新评估）、
    `irrelevant`（明确忽略）、`owner_intervention`（所有者介入记录）。
  - 材料文档沿用 E05 格式：`id`、`published_on`、`available_at`（带时区）、
    `source`、`kind`（`original`/`correction`）、`replaces`、`text`。缺失证据的事件
    设 `evidence_ready=false`，补齐前不进入可派工候选、不消耗尝试。
- `inputs/choice_packet.json`、`inputs/first_decision.json`：
  `docs/review/review-round-10/负责人首次决策包.json` 与 `负责人首次决定.json`
  的原字节副本；`inputs/first_decision.sha256` 是原摘要清单。E06 代码不硬编码
  选择结果；C 组只在首个竞争日把该选择作为输入加载并严格校验（原字节摘要、
  `packet_id`、时点、候选集合与事实、完整到达时点、可见就绪项、额度与完整性分区）。
  不匹配时明确拒绝复用（`rejected_sealed_choice`），绝不静默回退到 B。
  `--choice-packet`、`--sealed-decision`、`--sealed-hash-file` 可替换输入。
- `inputs/c_scope_binding.json`：封存后生成的试验适用范围绑定（不是答题时看过
  的材料）：授权增长门槛/单位/决策包 mandate/限额/时点，以及首个竞争日可见候选
  工作版本的摘要；只绑定首日任务范围和工作版本，不绑定后续日期事件。C 校验会
  拒绝门槛变化（如 12%）、首日候选金额/正文/mandate/完整到达时点变化；只在
  后续日期修改事实不会改变过去。A/B 继续接受合法新输入（如金额、额度变化）。
- 任何策略在派工前都按当日逻辑时点检查材料可取得性与证据完整性：更正材料的
  `available_at` 晚于当日 as-of、或证据不完整时不可执行、不消耗名额/尝试。
  `evidence_ready=false` 与材料中的 `evidence_incomplete=true` 合并检查；预登记
  承诺到期只创建待办，不会补足缺证或直接派工。只含空日或无 `new_item` 的合法
  空期/仅承诺场景是允许的（不要求未来一定有新工作）；预登记材料为空等结构错误
  以明确 JSON 场景错误拒绝（无 Python 栈）。
- C 首个竞争日若授权处于撤权/暂停，明确拒绝复用且不消费封存选择、不派工；
  之后权限恢复也不能补用过期选择，不静默变成规则 B。C 选择只在首个竞争日
  消费一次。
- 合成对照：q17/r23/s81/k56/g09/n33 使用明确的虚拟主体与 `SYN-*` 来源代号，
  金额、相对变动与时点自洽，不归给任何真实企业；w42 复用 E05 同一原件与更正
  摘要。未来日期的正文只在该日事件进入状态后可见。

## 命令

```bash
# 1) 从空状态全量实跑（A/B/C 三组，实际本地 E05 Takt/Capsule）
python3 takt/examples/e06/e06.py run \
  --scenario takt/examples/e06/scenario.json \
  --controller /path/to/takt_controller \
  --runner /path/to/takt_runner_app \
  --out /tmp/r10-e06-run

# 2) 纯计划测试（不启动 Takt/Capsule，报告明确标 plan_only_simulated）
python3 takt/examples/e06/e06.py plan \
  --scenario takt/examples/e06/scenario.json --out /tmp/r10-e06-plan

# 3) 换进程续跑 / 暂停 / 只读重开（读取/核对，不追加费用）
python3 takt/examples/e06/e06.py run ... --out /tmp/r10-run --stop-after-day 2025-04-27
python3 takt/examples/e06/e06.py pause --out /tmp/r10-run --groups B
python3 takt/examples/e06/e06.py resume --scenario ... --controller ... --runner ... --out /tmp/r10-run
python3 takt/examples/e06/e06.py reopen --scenario takt/examples/e06/scenario.json --out /tmp/r10-run

# 4) 测试
TAKT_R10_CONTROLLER=/path/to/takt_controller TAKT_R10_RUNNER=/path/to/takt_runner_app \
python3 -m unittest discover -s takt/examples/e06/tests -p 'test_*.py' -v
```

`--groups A,B,C` 可选子集；`run` 要求输出目录为空的新运行目录，已有状态用
`resume`/`reopen`。`--stop-after-reservation` 是确定性中断测试钩子：持久化
预约后不启动 E05，续跑时无 E05 记录则保留占用并报告未知，不重复发送。
`resume` 也用于恢复已存在 E05 记录/部分记录（先查/续跑原 E05，不重发）。
已完成的 `resume`/`reopen` 不追加核查尝试或费用。

## 选择与预算规则

- 每组独立：总尝试 10，日上限 4，每项核查保留 2 次（研究员+独立复核各 1），
  不拆单、不跨日结转未用日额度、不跨组调用。管理决策不占核查额度（单独计数）。
- 候选只含当前已登记、可执行（证据齐备/承诺到期）、未完成的事项；缺证、
  未到期、撤权/暂停、已预约/未知、历史尝试未完成的事项不作为可执行候选。
  选择策略输入只有公开事实、优先级、截止、首次可执行时点、稳定 id 和预算状态，
  看不到答案、比率、未来事件和分数。
- A：首次可执行时点升序、稳定 id 升序。
- B：优先级降序、截止日升序、首次可执行时点升序、id 升序；按剩余预算取允许数量。
- C：首个存在可执行候选的竞争日只导入一次封存首次决定；其余日按 B。
- 选中即持久登记并预约 2 次预算，然后才执行；选中不等于完成。两份独立回执
  不足以采用时由 E05 保留待核，E06 不用金额代答。撤销授权/暂停日可登记事件，
  不派工、不采用、不花费；恢复后继续且不重置预算/名额。重复通知不重置等待；
  缺证补齐作为同一事项重新评估，不重置事项身份；预算耗尽日保留未决并说明余量
  和下次复查条件，不借新预算。

## 状态、输出与证据

- 每个运行目录：`groups/<A|B|C>/state.json`（单写者持久状态：条目/判断/待办/
  事件/预算预约/每日记录/采用历史/选择校验）、`report.json`（机读结束记录）、
  `brief.md`（所有者简报）、`inputs/`（E05 委托副本）、`e05/<item>/<version>/`
  （E05 真实工作目录、封存回包、报告与产物）、`logs/`。根目录有综合
  `report.json`、`brief.md`，拒收时写 `resume_refusal.json`。
- 每日记录包含发现、候选、规则与选择顺序、延后及原因、忽略/失效事件、管理
  决策、预算前后、授权/暂停状态、匹配 E05 结果（选中/完成/待核/未知）。
- 核心指标：`on_time_completed`、`late_completed`、`critical_total/on_time/
  late/unfinished/overdue`、`wrong_updates`（独立复算核对）、`unresolved_count`
  与 `max_waiting_hours_unresolved`、`duplicate_executions`、`budget_used_total` /
  `budget_committed_total` / `budget_reserved_pending_total` / `budget_remaining_total`、
  `management_decisions`、`owner_interventions`、`owner_intervention_required`。
  分母与口径见 `report.json` 的 `denominators_note`，版本/摘要见 `versions`。
- 观察时点（`observation_time` / `generated_logical_time`）是已处理的最后决策时点，
  不是固定全期终点：`--stop-after-day`、暂停、中途 `reopen` 和阶段简报只统计
  已处理天数及已登记事项，不预知后续日期；等待小时从起点算到观察时点，
  `critical_overdue` 只计已逾期完成或截止日严格早于观察日的未完关键项，
  未完与未逾期分列（`critical_unfinished` / `critical_unfinished_overdue` /
  `unresolved_overdue_count` / `unresolved_not_yet_due_count`）。完整七日结果保持不变。
- 恢复与损坏处理：同一运行目录更换 scenario、已消费封存选择文件、已预约委托
  输入、E05 报告/封存回包/委托副本/角色产物，或状态组别不匹配时，`resume` 拒绝
  继续并保留工作状态；`reopen` 保留历史指标，同时把受影响当前记录标为不可继续
  采用（`invalidated_evidence`）。`state.json` 内嵌工作簿完整性摘要并原子写入；
  `pause`、`reopen`、`resume` 发现摘要不符、授权上限/任务范围与场景或初始授权
  不一致、已消费预留/决定/历史被改动时，先拒绝且不重写损坏工作簿。预留后中断
  的首次恢复保留当日原始选择、延后/拒绝理由及未知结果，不重做一次空选择，
  管理决策仍只记一笔。
- 所有者简报与机读记录分别列出：已发生人工介入次数（`owner_interventions`，仅
  显式事件计数）、是否需要所有者介入（`owner_intervention_required`）以及若需要
  时只有所有者能做的决定（`owner_intervention_note`）。固定预算内的历史迟延、
  已补做迟延、待补证或预设恢复日暂停只披露和跟进，不自动视为要求所有者追加
  预算/重派/批准。C 组单列 1 次既有会话管理决定及其未知成本/模型用量，与三组
  本地答题模型调用 0 次、本地核查尝试次数和 E05 执行耗时分开记录
  （`management_provenance`）。

## 边界与未验证项

- 本地确定性替身只验证流程、预算、证据与恢复，不衡量真实模型质量或组织收益；
  真实模型调用 0，模型 token 不适用（`model_calls=0`、`model_tokens=null`）。
- C 首次决定在协议/结果前封存，但没有独立计量、干净上下文或独立模型回执。
- `plan` 模式是参考复算模拟，不是 Takt/Capsule 执行证据；实跑模式每项经 E05
  本地 Takt 控制器/runner/Capsule 执行并在报告中标明。
- 单写者本地目录；并发写者、跨机恢复不支持；无法确认是否启动的尝试保留占用
  并报告未知，不重复发送。固定逻辑时点，不依赖实际钟表或网络。
- 本目录独立运行不依赖外层 `docs/`；仅依赖同仓库兄弟目录 `examples/e05` 的
  复用模块与本地 Takt 控制器/runner 二进制。
