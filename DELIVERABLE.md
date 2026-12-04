# 交付报告：Flask UDP ECN 出口试跑页

- 日期：2026-12-04（同日第二轮：试跑收尾缺陷修复，见 **第 0 节**）
- 交付目录：`/workspace`（git 仓库 `main` 分支，初始提交 `410acb6` 平台归档；全部改动在工作区，未代为提交）
- 自测报告原件（第二轮已重新生成）：`reports/selftest-result.json`（**49/49 断言、5/5 场景**，含新增 E 收尾超时场景）、`reports/full-selftest-run.txt`（一键全流程：15 单测 + 49 断言 + HTTP 冒烟）、`reports/drain-finalize-result.json` + `drain-finalize-check.txt`（收尾专项 27/27）、`reports/http-drain-check-console.txt`（真实 HTTP 收尾三场景）、`reports/http-live-check-console.txt`（原 A/B + 闸门回归，已用新代码重跑）、`reports/jsdom-drain-ui-smoke.txt`（真实 app.js 五状态 DOM 冒烟）

---

## 0. 第二轮修复：试跑收尾（停止 / 时长结束）漏发与“积压未排完却报通过”

### 0.1 缺陷复现（修复前代码，本机真实运行）

用两组强制积压参数直接跑旧 `TestRunner`，稳定复现题目描述的两个症状：

| 复现脚本（临时，未入库） | 参数要点 | 修复前实测 |
| --- | --- | --- |
| 大积压闭环成功组 | 1000pps×1000B、4s、1Mbps、队列 5000、标记线 50、回告畅通 | 发送阶段 7 次降速、降幅 94.8%、1061 CE 到达；结束时 **队列仍剩 125 包**，账目缺口 `arrivals-dropped-forwarded-qlen = 1`（1 个已出队包被 shutdown 杀死）；结论却是 **`level=ok「验证通过」`** |
| 极窄出口组 | 300pps×1000B、2.5s、**0.05Mbps**、队列 2000 | 5s 排空等待走完后 **qlen=702**，账目缺口 **1**（节拍中的最后一包未发），总墙钟 8.06s |

根因有四处：

1. **排空判据只看队列长度**：旧 `_drain_queue` 用 `q.qlen()==0` 判定排空，但包一旦被出口 worker `pop()` 出队、正在按带宽节拍等待发送，就已不在队列里；旧代码用固定 `sleep(0.15)` 猜“最后一个包落地”，在 0.05Mbps + 9000B 包时节拍长达 ~1.44s，猜测失效。
2. **shutdown 会杀掉已出队待发的包**：监督线程固定 `sleep(0.35)` 后 `run.shutdown.set()`；worker 的节拍等待被 `shutdown.wait` 唤醒后直接 `break`，**不再 sendto**。该包既不在队列、也未计 forwarded/dropped，于是账目凭空少 1（两次复现均观测到 gap=1）。
3. **5s 等待没有结局与未发计数，结论不看排空**：旧 `_drain_queue(max_wait=5.0)` 到期只是返回；`_build_verdict` 只检查标记/回告/降速，积压没排完仍可输出“验证通过”。固定 0.35s 也不是显式的“在途报文+回告接收窗口”。
4. **收尾对页面不可见、下一轮锁有缺口感**：后端从未把状态置为 `stopping`（前端早有“收尾排空中…”映射但拿不到），没有收尾进度字段；停止/时长结束后到终态之间页面只能看到 `running`。

### 0.2 修复内容（按文件）

**`app/runner.py`（核心）**

- 新增 `DrainState` 收尾状态机（线程安全）：阶段 `idle → forwarding → receiving → done`，结局 `drained | timeout | aborted`；维护出口 worker 的 `pending`（已出队待发）仪表与 `abandoned`（出队后未发出）计数、`halt` 停止事件；`snapshot()` 输出阶段、5s/1s 常量、`remaining_s`/`grace_remaining_s` 倒计时、`queued/pending/abandoned/unsent_packets/halted`，全部可 JSON 序列化进 API 与落盘。
- `Run` 增加 `drain: DrainState` 与 `ingress_settled` 事件。新增常量 `DRAIN_LIMIT_S=5.0`、`RECEIVE_GRACE_S=1.0`、轮询/稳定确认参数。
- 监督线程把“时长到点”和“网页停止”合并为同一条收尾路径：`tx_stop.set()` → **join 发端线程**（保证不再有新包进入 :9101）→ `_drain_forwarding()` → **1s 在途接收窗口** → `shutdown` + join → `_finalize` → 置终态。`request_stop()` 立即把状态置为 `stopping`，前端即刻看到收尾、`start()` 守卫立即拒绝新一轮。
- `_drain_forwarding()`：每 0.05s 观测 `qlen + drain.pending`；排空判据为 **队列空 且 已出队待发为 0 且 出口入口已静默一个接收超时（`ingress_settled`，确保停发后到达 :9101 的包全部准入）并稳定 0.1s**。5s 到期仍不满足则置 `outcome=timeout`、`drain.halt.set()` 停止转发并记录告警；到期瞬间恰好发完则按排空处理。
- 出口转发 worker 重写：每个包 `pop` 后立即 `pending_enter()`，节拍走完且 `sendmsg`+`note_forwarded` 成功才 `pending_done_sent()`；节拍中见到 `drain.halt`/`shutdown` 或发送异常则 `pending_abandoned()`（销待发仪表、计入未发）并退出。**已出队的包不再可能被静默吞掉。**
- 出口入口线程在 `tx_stop` 后遇到接收超时置 `ingress_settled`，每次取到报文清除该标志。
- `_finalize()` 在所有线程 join 后算权威未发数 `unsent = queue.remaining + drain.abandoned`（两类互不重叠），写入 `final.drain / final.drained / final.unsent_packets / drain_limit_s / receive_grace_s`，`summary` 追加收尾短语；落盘 JSON 与历史摘要自动携带。
- `_build_verdict()` 增加**排空硬闸门**：`drained=false` 时一律返回错误级标题「收尾超时未排空：N 包未发，本轮结果不完整」，并附原因与重跑建议，**早于且覆盖** ECN 开/关、回告中断等所有分支——超时不可能再出现“验证通过”。每条结论的 `lines` 都新增一行“收尾核对”（排空用时/限时/接收窗口，或超时未发构成）。

**前端 `app/templates/index.html` + `app/static/app.js` + `app/static/styles.css`**

- 控制卡新增「收尾状态」面板 `#drainPanel`：进行中显示阶段标题、5s 倒计时徽章、收尾进度条、`队列待发 / 已出队待发 / 累计转发`（转发阶段）或 1s 接收窗口倒计时与实收/回告（接收阶段）；结束后显示绿色「✅ 已排空」或红色「⏱ 未发 N 包」；异常/aborted 另有错误态。
- 历史表新增「收尾排空」列（表头 + 行 + 空态 colspan 11→12），逐轮渲染 `✅ 已排空` / `⏱ 未发 N` / `异常` 徽章；状态映射补 `stopping=收尾排空中…` 与琥珀色脉冲胶囊样式；`startRun()` 立即同时禁用“开始/同负载重跑”。
- 说明区与参数提示写明 5s 排空限时、已出队待发计入、超时不判通过、1s 接收窗口与新核对脚本。

**样例与测试/脚本**

- `samples/profiles.json` 新增第 5 个样例 `drain_timeout`（1000pps×1000B/4s/1Mbps/q5000/m50），网页可一键复现超时红结论。
- `tests/test_drain.py`（新增 4 个测试）：`DrainState` 仪表/快照纯逻辑；轻载真实运行干净排空且落盘 `drained=true`；极窄出口 + 缩短限时的真实积压运行断言 `timeout`、`unsent≥50`、恒等闭合、verdict 非 ok、落盘同步；停止路径断言收尾中 `start()` 抛错、终态 `stopped`、之后新一轮成功排空。
- `scripts/selftest.py`：每个 A–D 场景新增「收尾干净排空」「账目闭合（含 abandoned）」两条断言；新增 **E-drain-timeout** 场景（沿用真实 5s 限时，断言超时标记、unsent≥50、账目闭合、结论非通过、限时常量为 5/1、发送阶段确有强闭环）。断言总数 33 → **49**。
- `scripts/drain_check.py`（新增，27 条断言）：runner 级三用例——网页式 `request_stop()` 正常排空 + 收尾中重启被拒 + 进度快照观测；真实 5s 超时（倒计时采样、未发构成、恒等式、verdict、落盘 JSON、历史）；超时后开轻载新一轮成功。
- `scripts/http_drain_check.py`（新增）：对运行中的 Flask 走真实 TCP HTTP 验证同一契约（停止/409/进度轮询/超时/下一轮 201）。
- `scripts/http_smoke.py` 增加收尾排空与账目 gap 断言、样例数 4→5；`scripts/run_selftest.sh` 文案更新。
- 部署文件 `Dockerfile` / `docker-compose.yml` **未改动**（新脚本在已 COPY 的 `scripts/`、新测试在 `tests/`，无新依赖，仍 `docker compose up --build` / `docker compose run --rm selftest` 沿用）。

### 0.3 第二轮实测结果（本机真实执行）

环境：Linux 6.8.0-147-generic 沙箱（容器内，uid 1001），Python 3.11.2；系统无 pip/Flask，已用 pip wheel 引导把 `Flask==3.1.3` 及依赖装到 `/tmp/pylibs`（仅验证用，仓库 `requirements.txt` 不变）；**沙箱无 docker CLI / docker.sock / 任何容器运行时，Compose 仍未实际构建**（见 0.4）。

1. **修复前后对照（同一超时参数族）**：修复前 `repro_pass` 组输出 `verdict=ok 验证通过` + qlen=125 + gap=1；修复后同参数多次运行均为 `level=error「收尾超时未排空：N 包未发」`，且 `arrivals-dropped-forwarded == unsent` 精确闭合（本轮各入口实测 N=162/163/165/167/238/69，随调度波动，均 ≥ 断言余量）。
2. **单元测试 15/15 OK**（原 11 + 新 4）：`python3 -m unittest discover -s tests`，日志 `reports/full-selftest-run.txt` 第 1 段。
3. **一键全流程 `PYTHONPATH=/tmp/pylibs bash scripts/run_selftest.sh` 退出码 0**：单测 15 OK；无头自测 **49/49 断言、5/5 场景**（`reports/selftest-result.json`，09:40 重新生成）；Flask test_client 冒烟 11 项全过（含新增 `收尾排空核对 outcome=drained gap=0`、`GET /api/profiles 加载 5 个样例`）。五场景最终一轮数字：

   | 场景 | 耗时 | 标记 | 尾丢 | 实收/CE | 回告实收 | 降速/降幅 | 收尾 |
   | --- | --- | --- | --- | --- | --- | --- | --- |
   | A 畅通 | 9.5s | 294 | 21 | 431 / 294 | 431（CE 294） | 6 次 / 92.7% | **drained，unsent=0，gap=0**，结论仍为“验证通过” |
   | B 屏蔽 | 10.4s | 1012 | 1329 | 1046 / 1012 | 0（闸门丢 1046） | 0 / 0.1% | **drained，unsent=0** |
   | C 关 ECN | 8.1s | 0 | 943 | 794 / 0 | 794 | 0 | **drained，unsent=0** |
   | D 轻载 | 6.8s | 0 | 0 | 187 / 0 | 187 | 0 | **drained，sent=recv=187，gap=0** |
   | **E 收尾超时** | 10.7s | 1184 | 0 | 1003 / 1003 中 CE 强闭环 | 1003 | **7 次 / 94.8%** | **timeout，unsent=238（qlen 237+abandoned 1），账目闭合，verdict=error** |

   E 正是“发送阶段完整成功、旧逻辑必报通过”的反例：新闸门在同一轮把结论翻为错误并标明未排空。A–D 全部 `outcome=drained`、`abandoned=0`、恒等缺口 0，证明正常收尾没有回归、最后一包不再漏发。
4. **收尾专项 `scripts/drain_check.py`：27/27 通过、3/3 用例**（`reports/drain-finalize-result.json`、`drain-finalize-check.txt`）：
   - 停止用例：qlen=55 时 `request_stop()` 立即返回 `stopping`；收尾中 `runner.start()` 被拒（“已有试跑正在进行…”）；轮询捕获 `idle/forwarding/receiving/done` 四阶段（stopping 快照 18 次、receiving 12 次）；终态 `stopped`、`drained=true`、unsent=0、`arrivals=dropped+forwarded=91`、`recv=forwarded=91`、排空转发用时 0.60s。
   - 超时用例（真实 5s）：50 个 forwarding 采样记录倒计时 `remaining 0.09→5.0`、排队峰值观测 762；结局 `timeout`，**unsent=162 = 队列剩余 161 + 出队中止 1**，恒等式 `arrivals-dropped-forwarded=162`；verdict `error`；`reports/runs-drain-check/<run_id>.json`（核对后运行目录已按 .gitignore 清理）中 `final.drain.drained=false`、verdict=error；历史摘要带 drain 标记。
   - 下一轮：超时轮结束后轻载轮 201 启动、`done` 且 `drained=true`、gap=0。
5. **真实 HTTP（启动 `python -m app.server`，TCP 回环 + urllib 轮询）**：
   - `scripts/http_drain_check.py` 全过（`reports/http-drain-check-console.txt`）：HTTP 停止后立即 `stopping`、收尾中 `POST /api/runs` → **409**；轮询捕获 forwarding 4 / receiving 8 / stopping 12 次；停止轮 `drained`、gap=0；超时轮倒计时 32 个采样 `0.13→4.88s`、收尾中重启 409、最终 **unsent=167（166+1）**、`1244-0-1077=167` 精确闭合、verdict error、`GET /api/runs/<id>` 带 drain；下一轮轻载 201 排空。
   - `scripts/http_live_check.py` 用新代码重跑回归（`reports/http-live-check-console.txt`）：A 畅通仍得“验证通过”（297 标记/21 丢/390 回告/6 降速，摘要含“收尾已排空（0.30s+1s）”）；B 屏蔽对照正确（0 回告/0 降速/930 尾丢，排空）；运行中闸门切换计数冻结（72→72、丢弃 120→358）与恢复（→254）仍成立。
6. **前端真实代码 DOM 冒烟**：用 jsdom 24 加载**正在运行的服务返回的真实页面**并内联执行仓库里的真实 `app.js`，以按状态构造的 API 载荷驱动，5 个状态（空闲 / forwarding 倒计时 / receiving 窗口 / 最终超时 / 最终排空）全部断言通过、页面零 JS 错误；历史表第 6 列正确渲染 `⏱ 未发 167` 与 `✅ 已排空`（记录 `reports/jsdom-drain-ui-smoke.txt`；harness 装在 `/tmp/jsdom-test`，未作为项目依赖）。另：`node --check app.js` 通过；app.js 引用的 24 个元素 ID 在模板中全部存在；全部 Python 模块 `py_compile` 通过；`profiles.json`/两份 JSON 报告可解析；`docker-compose.yml` YAML 解析含两个服务、Dockerfile 全部 COPY 源存在。

### 0.4 本轮未完成项与如实说明

1. **仍未实际 `docker compose build/up`**：本沙箱没有 docker/podman/nerdctl/crictl，也没有 `/var/run/docker.sock`（当前本身运行在容器内但无套接字）。Compose/Dockerfile 本轮未改，仅做 YAML/COPY 源/语法静态核对；在有 Docker 的机器上应执行 `docker compose up --build` 走一遍页面（重点看新收尾面板）与 `docker compose run --rm selftest`（容器内 15 单测 + 49 断言 + HTTP 冒烟）。
2. **未做真实浏览器自动化/截图**（环境无 Chromium）；UI 正确性由 `node --check`、元素 ID 一致性、jsdom 对真实 app.js 的五状态渲染冒烟、以及真实 HTTP API 契约核对间接保证。
3. 5s 排空限时与 1s 接收窗口是 `app/runner.py` 中的产品常量（题目要求的固定值），未暴露为网页参数；单元测试通过改写 `DrainState` 实例限时做快速覆盖，`drain_check.py` 与 selftest E 始终走真实 5s。
4. 超时样例的未发包数随宿主调度在 ~69–238 间波动（断言阈值 ≥50 且账目恒等，余量充足）；若在极慢/高负载机器上跑，E 场景的发送阶段阈值（marks≥200、降速≥3 次、降幅≥0.3）仍有较大余量，但必要时可在 `scripts/selftest.py` 调整。
5. 第一轮交付说明中的其余局限不变：出口队列是用户态可控模型而非内核 `tc` qdisc；仅单机 loopback；回告屏蔽是应用层闸门；Flask 内置服务器 + 进程内历史，面向可信内网；AIMD 为教学变体。
6. 未执行 git commit（按约定仅在用户明确要求时提交）。建议提交信息：`fix: make run finalization drain-bounded with 5s timeout, unsent accounting and non-pass verdict`，并附 `Co-Authored-By: Claude Code <noreply@anthropic.com>`。

---

## 1. 需求与实现对照

| 需求 | 实现 | 状态 |
| --- | --- | --- |
| 用 Flask 做 UDP 出口试跑页 | `app/server.py` 提供页面与 9 个 JSON API；`app/templates/index.html` + 原生 JS/CSS 单页（无 CDN 依赖，离线可用） | ✅ |
| 确认出口 ECN 标记能否传到接收端 | 出口用真实 `sendmsg(IP_TOS=CE)` 改写 IP 首部 ECN 位；接收端用 `IP_RECVTOS`+`recvmsg` 读实收 TOS；页面与报告同时给出“出口标记数”和“接收端实收 CE 数”，每次实验二者相等 | ✅ 实测 |
| 并让发端降速 | 发端控制环每 0.5s 按本轮新增 **CE 回告** 乘性降速（默认 ×0.6，下限初值 5%）；畅通组 300→20 pps、降速 6 次 | ✅ 实测 |
| 测试在本地实发 UDP | 发端/出口入口/出口转发/接收端/回告监听均为真实 `AF_INET SOCK_DGRAM` 套接字，报文经 127.0.0.1 内核协议栈；ECN 是真实 IP TOS 位而非载荷模拟 | ✅ 实测 |
| 队列到标记线只给支持 ECN 的包打标 | `app/queue.py::EgressQueue.admit`：`qlen >= mark_threshold` 且 ECN 为 ECT(0)/ECT(1) 才改写 CE；`ECN=00` 永不打标（单测覆盖 ECT0/ECT1/DSCP 保留/非 ECT） | ✅ 单测+实测 |
| 队列满了丢掉新到的包 | `qlen >= capacity` 时新包直接丢弃并计数（tail drop），丢弃发生在 ECN 分类之前 | ✅ 单测+实测 |
| 接收端从实收报文读到标记后回告，拥塞持续时继续回告 | 接收端**每收到一个数据报**就按其实收 TOS 编码一条回告（含 seq/tos/CE 标志）；拥塞期 CE 报文持续到达 → CE 回告持续 | ✅ 实测 |
| 发端只按本轮收到的回告降速 | 每轮 Run 参数/计数/速率全部归零，速率仅在控制环读到“本轮累计回告增量”时改变；`fb_delta==0`（回告中断）时速率严格不变；无回告不借助任何队列侧信息 | ✅ 对照实测 |
| 网页可屏蔽回告后用同一负载重跑 | 表单“本轮屏蔽回告”复选框 + 运行中“屏蔽/恢复回告”闸门按钮 + 历史“载入参数” + “同负载重跑”；样例 `blocked` 即同一拥塞参数的屏蔽版 | ✅ 实测（含运行中切换） |
| 显示标记数、丢包数、回告次数、实际发包速率 | 四张核心指标卡（另有实收/CE、队列/目标速率、曲线、拓扑节点、结论横幅、历史表）；速率为 0.25s 计数差分的瞬时 pps/Mbps，结束后给末段中位数与全程均值 | ✅ |
| Docker Compose 启动 | `Dockerfile`（python:3.12-slim + Flask 3.1.3 + healthcheck）、`docker-compose.yml`（web 服务 8000 端口 + 可选 `selftest` profile）、`.dockerignore` | ✅ 文件齐备并通过 YAML/路径静态核对；⚠️ 本环境无 docker CLI/daemon，未实际 `compose build` |
| 附带能使队列拥塞的样例负载 | `samples/profiles.json` 4 个样例；主样例 300pps×1000B≈2.47Mbps 对 1Mbps 出口（服务≈121pps），实测必然过标记线并丢包 | ✅ 实测 |
| 交付前核对改动 | 11 个单元测试、33 条无头断言、Flask test_client 冒烟、对运行中服务器的真实 HTTP 两轮+闸门验证、JS/Python 语法检查、HTML/JS 元素 ID 一致性检查 | ✅ 见第 4 节 |
| 写明实现内容、实测结果、未完成项 | 本文件 + `README.md` | ✅ |

## 2. 实现内容要点

**进程内四角色、六线程、三个 UDP 端口（均在容器/主机 loopback）**

- `app/ecn.py`：ECN 常量与 `recv_udp_with_tos`（recvmsg + `IP_TOS` cmsg）、`send_udp_with_tos`（sendmsg + `IP_TOS` cmsg 逐包指定 TOS）。
- `app/protocol.py`：数据报文 `!4sBBIIQH` 24B 头（magic `ECN1`、run_id、seq、monotonic 时间戳、body_len）+ 确定性填充；回告 `!4sBBIIBQ` 23B（magic `FBK1`、CE 标志、run_id、seq、实收 TOS）。
- `app/queue.py`：有界队列 + `threading.Condition`；准入三规则（满则丢 → 分类 ECT → 越线且 ECT 则标 CE）；完整计数器（arrivals/dropped/marked/ect/non_ect/forwarded/ce_forwarded/max_depth）与快照。
- `app/runner.py`：`TestRunner` 生命周期（start/stop/gate/current/history/wait_until_finished）、`Run` 状态与 `Counters`；发端节拍器（perf_counter 调度、滞后保护）+ 控制环（CE 乘降、连续干净窗口缓慢恢复且上限初值、**无回告不动**）；出口 worker 按 `wire_bytes*8/egress_mbps` 节拍转发；接收端读 TOS→计数→每包回告→闸门；0.25s 采样时间线；时长结束后停发→排空队列（最多 5s）→等在途回告→关停线程→生成结论并落盘 `data/runs/<run_id>.json`。
- 所有 UDP 套接字在工作线程启动前于监督线程统一创建并 `bind` 完成，消除首包早于绑定的竞态（重构后账目严格闭合，见下）。
- `app/server.py`：Flask 工厂 + 路由；`app/config.py` 参数校验/约束与样例加载；页面注入 bootstrap JSON，前端轮询 0.6s、Canvas 自绘双轴曲线（速率左轴、队列/计数右轴，5 条序列可开关）。

**对照实验设计**：`congested`（畅通）与 `blocked`（屏蔽）使用完全相同的负载与队列参数，唯一差异是回告闸门；另有 `no_ecn`（同拥塞但不置 ECT）与 `light`（轻载）。自测脚本 `scripts/selftest.py` 以断言形式固化预期并输出 JSON。

## 3. 实测结果（本机真实执行）

**环境**：Linux 6.8.0-147-generic（容器主机名 `160743955fe7`），Python 3.11.2；Flask 3.1.3 仅安装在隔离用户站点供本地验证（容器内按 `requirements.txt` 安装）。执行时间 2026-12-04 06:51–06:59。

### 3.1 ECN 位真实链路探针（开发期）

独立探针在 loopback 上发送 TOS `0x02/0x01/0x00/0x03`，接收端 `IP_RECVTOS` 均原样读回（ECN=2/1/0/3）；`sendmsg(IP_TOS=0x03)` 改写也被读为 CE。该断言已固化为 `tests/test_protocol_ecn.py::test_ecn_bits_survive_loopback_and_ce_rewrite`，随单测通过。

### 3.2 单元测试：11/11 通过

```
Ran 11 tests in 0.052s — OK
```

覆盖：标记线边界（qlen<阈值不标、qlen==阈值标 ECT0/ECT1→CE、DSCP 高 6 位保留）、非 ECT 越线不标、容量满丢新包、出队/转发计数、非法配置拒绝、协议编解码/坏 magic、真实 ECN 套接字往返。

### 3.3 四场景无头自测：33/33 断言通过（最终代码，`reports/selftest-result.json`）

公共拥塞参数：300 pps × 1000B 载荷、出口 1.0 Mbps、队列容量 100、标记线 20、降速乘子 0.6、控制周期 0.5s。

| 场景 | 时长 | 发送 | 实收 | 出口标记 CE | 接收端 CE | 队列丢包 | 回告实收(CE) | 闸门屏蔽 | 降速次数 | 初→末段速率(中位数) | 降幅 | 账目 gap |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| **A 畅通** | 8s | 439 | 418 | **286** | **286** | 21 | **418（CE 286）** | 0 | **6** | 300 → **20 pps** | **93.3%** | 0 |
| **B 屏蔽回告** | 8s | 2389 | 1053 | 1019 | **1019** | **1336** | **0** | 1053 | **0** | 300 → **299.8 pps** | 0.1% | 0 |
| **C 关 ECN** | 6s | 1578 | 731 | **0** | **0** | 847 | 731（全 Not-ECT） | 0 | 0 | 300 → 299.8 | 0.1% | 0 |
| **D 轻载** | 5s | 200 | 200 | 0 | 0 | 0 | 200 | 0 | 0 | 40 → 40 | 0 | 0 |

关键结论（与需求逐条对应）：

- **标记端到端可达**：A/B 中出口标记数与接收端读到的 CE 数完全相等（286=286；1019=1019），证明 CE 位经“出口转发 UDP → 接收端 recvmsg”真实传递。
- **回告畅通驱动降速**：A 中控制环秒级轨迹为 300→180（t≈0.5s）→108→64.8→38.9→23.3→15（下限），t≈3s 队列排空（qlen=0）、标记停止，之后缓慢恢复到 23.6 pps；全程 6 次降速、4 次恢复。
- **屏蔽回告即切断因果**：B 中发端回告口实收恒为 0（接收端 1053 条回告被闸门计数丢弃），`reductions=0`、目标速率全程 300、全程实际均值 289.6 pps；队列持续满载（max_depth=100），丢包 1336。注意 B 的接收端仍读到 1019 个 CE——说明“标记到达”本身不依赖回告，**没有回告闭环发端就不会降速**，正是要求的对照。
- **只标 ECN**：C 关闭 ECN 后同样拥塞、丢包 847，但标记/CE 均为 0，TOS 分布 `{0:731}`；D 轻载队列峰值仅 3 包，无标记无丢包。
- **账目闭合**：套接字预绑定重构后四个场景均 `sent = recv + dropped`（gap=0）。

断言清单（33 条）含阈值化预期（如 A 要求 marks/recv_ce≥20、fb≥100、reductions≥1、降幅≥15%；B 要求 fb_received==0、fb_blocked≥100、target 维持初值 98%、avg≥初值 85%、drops≥100 等），全部 PASS；`thread_errors=0`、四场景 `status=done`。

### 3.4 Flask HTTP 层

- `scripts/http_smoke.py`（test_client，最终代码，见 `reports/full-selftest-run.txt` 第 3 段）：`GET /` 200 且含标题；`/api/health`、`/api/profiles`（4 样例）、非法参数 400；`POST /api/runs` 启动 5s 轮询至 done（容器前最后一轮实测 run `20261204-065801-01`：标记 250 / 丢包 7 / 回告 342（CE 250）/ 260→24 pps / 降速 5 次）；`/api/runs/<id>`、history、gate 切换均通过。
- `scripts/http_live_check.py` 对**真实运行的 Flask 服务器**（TCP 回环 + JSON 轮询，日志 `reports/http-live-check-console.txt`）：
  - A 轮秒级输出完整复现降速阶梯（t=0.5 目标已 180、t=3 队列归零、最终 283 标记/22 丢包/376 回告/283 CE/18 pps/6 降速，结论横幅“验证通过”）。
  - B 同负载屏蔽：回告列全程 `0`，最终 784 标记/980 丢包/0 回告/末段 300 pps/0 降速，结论“回告中断：标记无法驱动发端降速”。
  - **运行中闸门切换（C 段）**：一轮 8s 畅通试跑中，`POST /api/runs/gate {blocked:true}` 后 1s 基线为发端实收 72、闸门丢弃 120；屏蔽 2s 后发端实收**冻结在 72**、丢弃增至 360；恢复闸门 2s 后实收增至 **253**。证明网页按钮对应的实时中断/恢复路径有效。
- 页面资源：`GET /` 200（约 18KB，含注入的 defaults/profiles JSON）、`/static/app.js` 200（19.6KB）、`/static/styles.css` 200（14KB）；`node --check app.js` 通过；Python 全部模块 `py_compile` 通过；app.js 引用的 20 个元素 ID 在模板中全部存在。
- 服务器运行日志无 ERROR/Traceback。

### 3.5 Docker Compose 核对

本环境 `docker` CLI 与 `/var/run/docker.sock` 均不存在，**未能实际 `docker compose build/up`**。已做的静态核对：`docker-compose.yml` 通过 YAML 解析，含 `ecn-udp-trial`（build context `.`、`8000:8000`、卷挂载 `./data`、`./reports`、healthcheck）与 `selftest`（profile `selftest`、`bash scripts/run_selftest.sh`）；Dockerfile 的 5 个 `COPY` 源（requirements.txt/app/samples/scripts/tests）均存在；镜像内 Python 3.12 与本地 3.11 均兼容（代码全部带 `from __future__ import annotations`，无版本专有语法）。

## 4. 交付前改动核对

- 测试命令：`PYTHONPATH=<flask-site> bash scripts/run_selftest.sh` → 退出码 0；单元 11/11、自测 33/33、HTTP 冒烟 8 项全过。
- 自查中发现并修复的问题：
  1. `config.PARAM_LIMITS` 误把 `(int,float)` 元组当转换函数 → 改为 `int/float` callable（否则样例加载回退内置、4 个样例变 1 个）。
  2. 末段速率最初取时间线最后 4 点，把“时长结束后排空期停发的 0 采样”误算成降速 → 改为只取发端停止前采样，并对最近 6 点取中位数，抗宿主调度抖动（实测中曾观测到一次约 100ms 的整机调度卡顿导致单采样 28.7pps）。
  3. “恢复次数”在速率已达初值上限时仍计数 → 改为仅速率实际增加才计。
  4. 线程启动竞态导致每轮恰好 1 个首包在 socket bind 前到达 → 套接字改为线程启动前统一创建绑定；修复后四场景账目 gap 全为 0。
  5. Dockerfile 初版漏拷 `tests/`（compose selftest 服务需要）→ 已补。
- 工作区最终文件见仓库树（23 个交付文件 + 3 份 reports 证据）；运行期 `__pycache__`、`data/runs/*.json`、临时快速报告已清理；`.gitignore` 已忽略缓存与运行期 JSON。
- 未执行 git commit（按约定仅在用户要求时提交）；如需提交，建议信息：`feat: Flask UDP ECN egress trial page with queue marking, feedback loop and A/B self-tests`，并附 Co-Authored-By 行。

## 5. 未完成项与已知局限（如实说明）

1. **未在本环境实际构建/运行 Docker**：沙箱无 docker CLI/daemon；Compose 仅完成静态校验。首次在有 Docker 的机器上应执行 `docker compose up --build` 并按 README 走一遍页面；`docker compose run --rm selftest` 可在容器内复现全部自测。
2. **出口队列是用户态可控模型，不是内核 `tc` qdisc**：策略语义对齐 `tc red ... ecn`（标记线标记 ECT、满限尾丢），但队列/节拍/计数在 Flask 进程内实现；优点是计数与对照实验精确可核对，局限是不经过真实网卡 qdisc、不验证内核 ECN 标记行为（IP 层 ECN 位本身是真实的）。若后续要接真实 `tc`，可把 `EgressQueue` 替换为 `tc qdisc add ... red limit min max ecn` + 以接收端 CE 计数/`tc -s` 取数。
3. **仅单机 loopback**：三角色同进程、地址 127.0.0.1；未验证跨主机/跨容器网络（compose 当前也是单容器内 loopback；UDP 9101-9103 不发布）。跨主机部署需把三个端口/地址参数化并考虑防火墙。
4. **回告屏蔽是应用层闸门**（接收端在发送回告前计数丢弃），等价于“回告路径中断”的可复现实验，但不是真实链路丢包；`scripts/http_live_check.py` 的闸门切换证明了计数冻结/恢复，未模拟随机丢回告。
5. **无认证/多用户/持久化数据库**：Flask 内置服务器 + 进程内历史（最近 30 条）+ 每轮 JSON 落盘；面向可信内网演示与网管实验，不适合直接暴露公网。
6. **速率控制是教学化 AIMD 变体**：乘性降速 + 两干净周期后缓慢恢复（×1.12，上限初值），参数可调但不宣称等价于任何标准 ECN 拥塞控制（如 DCTCP）；其作用是清晰证明“回告→降速”因果链。
7. **宿主调度抖动**会让瞬时 pps 采样出现单点头（已用中位数末段指标缓解）；高负载机器上如需更严格阈值，可增大时长或在 `scripts/selftest.py` 调整断言余量。
8. 页面未做浏览器端自动化截图（环境无 Chromium）；UI 正确性由模板/JS 语法、元素 ID 一致性、API 数据契约与 HTTP 轮询日志间接保证。

## 6. 复现实验的最短命令

```bash
# 一键（本地，需 python3；HTTP 冒烟步骤需要 Flask）
pip install -r requirements.txt          # 或使用已装好 Flask 的解释器
bash scripts/run_selftest.sh             # 11 单测 + 33 断言四场景 + HTTP 冒烟

# 网页
python -m app.server                     # 打开 http://localhost:8000
# 另一终端：真实 HTTP 两轮对照 + 运行中闸门验证
python3 scripts/http_live_check.py

# Docker
docker compose up --build                # 网页验证
docker compose run --rm selftest         # 容器内自测
```
