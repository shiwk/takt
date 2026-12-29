# E04 · R8 受控执行、外层计量与离线协作试跑

本示例把 Capsule 的 Claude 适配器、`ProcessAgentRuntime` 可信计量侧车、
Takt runner/controller（SQLite + 公开用量查询）串起来。默认只使用
`sim_claude_cli.py` 的本地固定回包；不会启动真实 Claude Code，也不会联网或
产生真实计费。真实执行须先由 dev 向 brain `ask` 出示准入证据并获技术放行。

## 文件

- `sim_claude_cli.py`：本地模拟 CLI，读取 prompt 中
  `E04_SIM_PLAN=<绝对路径>` 指向的固定回包计划；模拟 `-p --output-format json`
  envelope（含 usage、num_turns、modelUsage、失败/超时/轮数超限等）。
- `e04.py`：
  - `admission`：只读核查本机 CLI 版本/帮助参数与准入缺口，零模型调用；
  - `public-case`：只读 brain 的公开题面，生成脱敏 prompt 并按独立解析规则给出 A 本地基线（不读取独立判分基准）；
  - `metering`：经真实 Takt controller/runner、Capsule、实验 Claude 适配器和
    模拟 CLI 跑成功、失败有用量、缺报、伪造用量、partial 缺字段、重复 JSON
    键、模型漂移、超时、缺失轮数限制/工具拒绝、重放/去重、未启用可信计量开关、
    旧基线工作器未报告等回归，并通过公开 `GET /v1/flows/{id}/usage` 核账；
  - `pilot`：以一份离线事件复现 A/B/C/D，C/D 共享两份独立初判（共 8 次模拟
    调用：B 2、共享初判 2、C 修订 2、D 修订 2），中间重启 controller/runner
    并核对 SQLite 中的结果与用量，输出报告与简报；
  - `offline`：依次运行 `metering` 与 `pilot`。
- `public_task.json`：brain 公开题面的同摘要副本（不含判分基准），独立检出
  无需评审目录即可运行 `public-case`；
- `registry_drill.py`：独立离线登记/恢复状态机演练（无真实启动器），验证
  已登记无回执不重发、已完成须有回执且不重复、同角色步骤+同输入别名不重发、
  同编号换角色拒绝、失败不重跑、达到 10 个登记位后拒绝新尝试；
- `tests/test_e04.py`、`tests/test_registry_drill.py`：标准库 unittest；
  未提供构建二进制时跳过真实二进制集成项，只运行准入、公开题面、恢复演练等。

## 构建与运行

```bash
cmake -S capsule -B /tmp/capsule-r8-build -DCMAKE_BUILD_TYPE=Debug
cmake --build /tmp/capsule-r8-build --parallel
ctest --test-dir /tmp/capsule-r8-build --output-on-failure

BUILD_DIR=/tmp/takt-r8-build ./takt/scripts/build.sh \
  -DTAKT_ENABLE_SQLITE=ON -DTAKT_WITH_CAPSULE=ON \
  -DTAKT_CAPSULE_DIR="$PWD/capsule"
BUILD_DIR=/tmp/takt-r8-build ./takt/scripts/test.sh --output-on-failure

python3 takt/examples/e04/e04.py admission --out /tmp/r8-admission
python3 takt/examples/e04/e04.py offline \
  --controller /tmp/takt-r8-build/takt_controller \
  --runner /tmp/takt-r8-build/takt_runner_app \
  --worker "$PWD/capsule/adapters/claude_code/claude_experiment_worker.py" \
  --legacy-worker "$PWD/capsule/adapters/claude_code/claude_worker.py" \
  --sim-cli "$PWD/takt/examples/e04/sim_claude_cli.py" \
  --out /tmp/r8-offline
python3 takt/examples/e04/e04.py public-case --out /tmp/r8-public
python3 takt/examples/e04/registry_drill.py drill --out /tmp/r8-registry-drill

TAKT_CAPSULE_DIR="$PWD/capsule" \
TAKT_R8_CONTROLLER=/tmp/takt-r8-build/takt_controller \
TAKT_R8_RUNNER=/tmp/takt-r8-build/takt_runner_app \
python3 -m unittest discover -s takt/examples/e04/tests -v
```

输出目录必须不存在。`metering/metering_report.json`、`pilot/report.json`、
`pilot/report.md` 与 `e04_offline_report.json` 保留逐调用输入、摘要、实际收到
材料、允许的本人/同伴初判、输出、失败与用量；SQLite、产物和 prompt 文件作为
断点保留。

## 真实路径边界

Takt runner 的 `--capsule-trusted-metering` 由 `e04.py` 仅对显式选择的实验工作器
开启；默认关闭，普通进程写同名路径不会成为计量来源。`e04.py` 不提供绕过准入的真实启动开关。真实 Claude Code 路径已由适配器与
Capsule/Takt 接入实现，但本轮运行前必须先核对当前 Token Plan 登录/配额、
固定单模型、无工具、无回退与公开脱敏题面；未获 brain 技术放行时保持零真实调用，
模拟结果不能写成真实模型通过。
