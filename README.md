# UDP ECN 出口试跑台（Flask）

给网管使用的本地 UDP 出口 ECN 验证页：在本机**真实发送 UDP 报文**，让一个带“标记线 + 满队尾丢”策略的出口队列对支持 ECN 的包打 `CE` 标记，验证：

1. 出口打的 ECN 拥塞标记能否随真实报文到达接收端（接收端用 `IP_RECVTOS` 读 IP 首部 ECN 位）；
2. 接收端读到标记后逐包回告，拥塞持续时回告持续；
3. 发端**只按本轮收到的回告**降速；
4. 网页可一键屏蔽回告，用**同一负载**重跑做对照（回告中断 → 发端不降速 → 持续丢包）。

页面实时显示 **标记数、丢包数、回告次数、实际发包速率**，另有队列长度、接收 CE 数、目标速率、降速次数、时间曲线、拓扑图、结论横幅与历史记录。

## 拓扑（全部是真实 UDP 套接字，走 127.0.0.1 内核协议栈）

```
发端 Sender(Flask 进程内线程)
  速率控制环：每 0.5s 按本轮新增 CE 回告 ×0.6 降速（无回告则不动）
  置 IP_TOS=ECT(0)=0x02 真实 ECN 位
        │  UDP :9101（数据报文，二进制头+填充载荷）
        ▼
出口队列 EgressQueue（app/queue.py）
  队列长度 ≥ 容量(默认100)      → 丢弃新到包（tail drop），计 drops
  队列长度 ≥ 标记线(默认20) 且 ECT → sendmsg(IP_TOS=CE=0x03) 改写标记，计 marks
  非 ECT 包即使越线也不标
  按“出口带宽 Mbps”对转发做节拍，制造真实积压
        │  UDP :9102（TOS 可能是原样 ECT 或改写后的 CE）
        ▼
接收端 Receiver
  recvmsg + IP_TOS 辅助消息读实收 TOS/ECN，统计 CE 与 ECN 分布
  每收到一个数据报就编码一条回告（含读到的 tos/seq）
        │  UDP :9103（回告，每包一条；拥塞持续则持续回告）
        ▼
发端回告口 FeedbackListener → Counters → 速率控制环
  回告闸门（页面/API 可实时屏蔽/恢复）：屏蔽时回告在接收端被计数丢弃，不进入 UDP
```

## 试跑收尾语义（停止 / 时长结束统一路径）

无论网页点“■ 停止”还是试跑时长自然到点，监督线程都走同一条收尾状态机（`app/runner.py::DrainState`）：

1. **发端停发**：置 `tx_stop` 并等发端线程真正退出（至多再发当前这一包）。
2. **出口继续按设定带宽转发**：转发线程的节拍不变；每个包一 `pop` 出队就计入
   `drain.pending`（“已出队待发”），**5 秒排空限时把这些包也算在内**；节拍走完并
   `sendmsg` 成功才销账。排空判据要求队列空、待发仪表为 0、出口入口已把停发后
   到达 :9101 的包全部准入（静默一个接收超时）并稳定 0.1s。
3. **超时即停转发**：5s 到期仍有包未发，置 `drain.halt`，转发线程中止当前节拍包并退出；
   未发包数**单列**为 `unsent_packets = 队列剩余 + 已出队中止数`（旧实现会把被
   shutdown 杀掉的在节拍包从账目中漏掉）。队满尾丢计数与策略完全不变。
4. **在途接收窗口 1 秒**：转发结束（排空或超时停止）后，接收端/回告监听/采样继续运行
   1s，让最后一批数据报与回告落地，计数并入本轮。
5. **结论硬闸门**：`final.drain.drained=false`（超时/异常）时，即使发送阶段 ECN 闭环
   完整，结论也强制为错误级“收尾超时未排空：N 包未发，本轮结果不完整”，**绝不输出
   “验证通过”**；`final.drain`、`final.drained`、`final.unsent_packets` 写入
   `data/runs/<run_id>.json`，页面收尾面板、结论横幅、历史表“收尾排空”列同步标明。
6. **下一轮锁**：收尾期间状态为 `stopping`，开始/重跑按钮禁用，`POST /api/runs`
   返回 409；只有结论与落盘完成、状态转为 `done/stopped/error` 后才允许开新一轮。

页面左侧“收尾状态”面板每 0.6s 刷新：转发阶段显示 5s 倒计时与
`队列待发 / 已出队待发 / 已转发`，接收阶段显示 1s 窗口倒计时与实收/回告数，结束后
显示 `✅ 已排空` 或 `⏱ 未发 N 包`。样例负载新增 **“收尾超时样例 · 大积压排不空”**
（`drain_timeout`：1000pps×1000B 压 1Mbps、队列 5000、时长 4s），可在网页直接复现
超时红色结论。

> ECN 位是 IPv4 TOS 字节低 2 位：`00 Not-ECT / 01 ECT(1) / 10 ECT(0) / 11 CE`。
> 本项目不模拟这些位——已在 Linux 6.8 loopback 上实测四种编码与 CE 改写均可原样到达（见 `tests/test_protocol_ecn.py`）。

## 快速开始（Docker Compose，推荐）

```bash
docker compose up --build
# 浏览器打开 http://localhost:8000/
```

- 只发布 TCP 8000（网页/API）。UDP 9101/9102/9103 仅在容器内 loopback 使用，无需发布 UDP 端口。
- `./data` 与 `./reports` 挂载进容器：每轮结果 JSON 落 `data/runs/`，自测报告落 `reports/`。
- 运行容器内自测（单元测试 + 五组真实 UDP 场景 + HTTP 冒烟）：

```bash
docker compose run --rm selftest
# 报告：reports/selftest-result.json（49 条断言，含 E 收尾超时场景）
```

> 本交付环境没有 Docker CLI/daemon（沙箱内亦无 docker.sock），Docker 构建未在本机执行；
> 已用兼容的 Python 3.11 + Flask 3.1.3 直接运行全部代码与自测（15 个单测、49 条无头断言、
> 收尾专项 27 条、真实 HTTP 收尾/对照/闸门检查、jsdom 界面冒烟）。Dockerfile 基于
> `python:3.12-slim`，依赖仅 `Flask==3.1.3`，代码全部带 `from __future__ import annotations`。

## 本地直接运行（无 Docker）

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python -m app.server            # 默认 0.0.0.0:8000，可用 WEB_HOST/WEB_PORT 覆盖
```

无头自测（不需要 Flask；五组真实 UDP 试跑 + 49 条断言）：

```bash
python3 -m unittest discover -s tests -v   # 15 个单元/套接字/收尾账目测试
python3 scripts/selftest.py                # 报告写 reports/selftest-result.json
bash scripts/run_selftest.sh              # 上面两者 + 若装了 Flask 再跑 HTTP 冒烟
python3 scripts/drain_check.py             # 收尾专项：停止排空 + 5s 超时 + 下一轮开锁（27 断言）
python3 scripts/http_drain_check.py       # 对运行中的服务做真实 HTTP 收尾三场景
python3 scripts/http_live_check.py         # 对已运行的服务器做真实 HTTP 两轮+闸门切换验证
```

收尾专项证据：`reports/drain-finalize-result.json` / `drain-finalize-check.txt`
（runner 级 27/27）、`reports/http-drain-check-console.txt`（真实 HTTP）、
`reports/jsdom-drain-ui-smoke.txt`（真实 app.js 五状态 DOM 冒烟）。

## 页面操作（网管对照流程）

1. 打开页面，左侧“样例负载”默认选中 **拥塞样例 · 回告畅通**（300 pps × 1000B ≈ 2.47 Mbps，出口 1 Mbps ≈ 121 pps 服务能力，队列 100、标记线 20，时长 12s）。
2. 点 **开始试跑**：观察指标卡、曲线、拓扑节点与秒级变化；结束后出现绿色结论横幅。
   预期：标记数 ≈ 数百、接收端 CE ≈ 标记数、回告次数 ≈ 实收包数、发端速率从 300 pps 阶梯下降到 ~15–25 pps。
3. 勾选 **本轮屏蔽回告**（或选样例 **同负载 · 屏蔽回告**），点 **同负载重跑**。
   预期：回告次数 = 0、“被屏蔽回告”≈ 实收包数、降速 0 次、实际速率维持 ~300 pps、队列持续满载、丢包上千；但接收端仍读到数百个 CE（证明标记到达与回告闭环是两回事）。
4. 运行中也可用 **屏蔽回告 / 恢复回告** 按钮实时切断/恢复回告路径，观察回告计数冻结与恢复。
5. 其它样例：**拥塞 · 关闭 ECN**（只丢不标，CE=0）、**轻载**（不触标记线，无标记无丢包）、
   **收尾超时样例 · 大积压排不空**（`drain_timeout`）：开始后可直接点“停止”观察快速排空，
   或等 4s 时长结束，左侧“收尾状态”面板会走完 5s 倒计时并给出红色“未发 N 包 / 不判通过”。
6. 任何一轮结束时留意“收尾状态”面板与结论横幅末行的**收尾核对**：`✅ 已排空` 才允许
   结论为“验证通过”；历史表新增“收尾排空”列，逐轮标注 `✅ 已排空` 或 `⏱ 未发 N`。
7. 历史表可 **载入参数** 后微调重跑；每轮完整时间线、收尾快照与结论保存在 `data/runs/<run_id>.json`。

参数均可调：发端速率 pps、包大小（UDP 载荷字节）、时长、出口带宽 Mbps、队列容量、标记线、降速乘子、控制周期、恢复乘子、ECN 开关、回告屏蔽。

## HTTP API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/` | 试跑页 |
| GET | `/api/health` | 健康检查 |
| GET | `/api/profiles` | 样例负载与默认参数 |
| GET | `/api/params/defaults` | 默认参数 |
| POST | `/api/runs` | 启动一轮，body `{"params": {...}}`；参数非法 400，已有运行（含 `stopping` 收尾中）409 |
| POST | `/api/runs/stop` | 请求提前停止；立即返回 `status=stopping`，随后走统一收尾状态机 |
| POST | `/api/runs/gate` | 运行中切换回告闸门 `{"blocked": true/false}` |
| GET | `/api/runs/current` | 当前轮状态：计数、队列、**`drain` 收尾进度快照**、最新采样、时间线、`final.drain`、结论 |
| GET | `/api/runs/history` | 历史摘要（进程内保留最近 30 条；每条含 `final.drain` 排空标记） |
| GET | `/api/runs/<run_id>` | 单轮详情 |

`drain` 快照字段：`phase`（idle/forwarding/receiving/done）、`outcome`（drained/timeout/aborted）、
`drained`、`limit_s=5`、`grace_s=1`、`remaining_s`（排空倒计时）、`grace_remaining_s`、
`queued`、`pending`（已出队待发）、`abandoned`、`unsent_packets`、`halted`。
轮询建议 0.5–1s；页面本身每 0.6s 轮询。

## 代码结构

```
app/
  ecn.py        # IP_TOS/IP_RECVTOS、ECN 常量、recvmsg/sendmsg TOS 助手
  protocol.py   # 数据报文 b'ECN1' 与回告 b'FBK1' 二进制编解码
  queue.py      # EgressQueue：标记线打标 + 满队尾丢 + 计数（纯逻辑，可单测）
  config.py     # 参数约束/默认值、samples/profiles.json 加载
  runner.py     # TestRunner + DrainState 收尾状态机 + 6 个工作线程
                # （发端/回告监听/出口入口/出口转发/接收/采样）
  server.py     # Flask 路由与启动入口
  templates/index.html, static/app.js, static/styles.css  # 含收尾进度面板与历史排空列
samples/profiles.json   # 5 个样例负载（拥塞/屏蔽对照/关ECN/轻载/收尾超时）
tests/                  # 队列策略、协议与真实 ECN 套接字、test_drain.py 收尾账目回归（15 测试）
scripts/selftest.py     # 五场景无头自测（49 断言，含 E 收尾超时，输出 JSON 报告）
scripts/drain_check.py  # 收尾专项 runner 级核对（停止排空/5s 超时/409 守卫/下一轮，27 断言）
scripts/http_drain_check.py # 对运行中服务的真实 HTTP 收尾三场景
scripts/http_smoke.py   # Flask test_client 冒烟（含收尾排空断言）
scripts/http_live_check.py # 对运行中服务的真实 HTTP 对照+闸门验证
scripts/run_selftest.sh # 一键：单测 + 五场景自测 + HTTP 冒烟
reports/                # 实测报告与控制台记录（selftest/drain/http/jsdom 证据）
```

## 说明与边界

- 出口队列是**用户态可控队列模型**（语义与 Linux `tc red ... ecn` 的标记线 + 尾丢一致，但计数与策略在本进程内，便于网页核对与对照实验）；报文与 ECN 位本身是内核真实 UDP/IP 行为。
- 所有组件在同一容器/主机的 loopback 上；不经过物理网卡与真实中间设备。
- 无用户认证，面向可信内网/实验环境；Flask 内置服务器用于演示与自测。
