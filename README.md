# tribox-anticooldown-ready（开箱版）

> **这是开箱版**：填配置+密钥即可跑（默认影子模式）。框架/原理版见 [tribox-anticooldown-kit](https://github.com/xuyi3258-byte/tribox-anticooldown-kit)；两者同源，本仓多了完整运行入口、配置向导、通用平台适配、Docker/systemd 与极端模拟（模型结果、非实测保证，见 `sim/`）。



[English](README.en.md) · 中文（本文） · 📖 [使用指引（通俗版：适合谁/一步步部署/红线/故障排查/FAQ）](docs/使用指引.md) · [部署清单](docs/deployment.md) · [生产教训（真实三机审计通用教训）](docs/production-lessons.md)

免费云机器多机轮班防撞冷却工具包：让 2~5 台「闲置会暂停、连跑有上限、超限进冷却」的机器轮流值班，**永远不要同时冷却**。

> ## 开箱即用，但不是零配置
>
> 克隆后运行 `--init` 即可生成配置与 `.env` 模板，填好后先 `--check` 只读验证，再以**默认影子模式**运行；确认无误后才加 `--execute` 真正启停机器。调度、Fail-Closed keeper、通用平台配置、Docker/systemd/cron 常驻模板与可选哨兵都已备好，不需要先自己拼装框架。
>
> 仍有三件事必须由你提供，任何工具都替不了：①**平台 API 密钥**（以及机器 ID/账号对应关系）；②**keeper 的常驻位置**（家里小主机、另一台常开实例、VPS 或定时任务平台等，见下方放置选项表）；③**入口流量切换方式**（固定入口按 keeper 推送的值班目标转发，或受控的 DNS 切换）。所以它是「填配置就能跑」，不是「什么都不用管」。所有示例机器 ID、域名均为占位符（`machine-a`、`example.com`）；真实密钥只放 `.env`/secret，绝不提交进仓库。

## 5 分钟快速开始（先跑到影子模式）

```bash
# 1. 克隆
git clone https://github.com/xuyi3258-byte/tribox-anticooldown-ready.git
cd tribox-anticooldown-ready

# 2. 生成 config.json + .env 模板。下面两条 --init 是替代关系，
#    按平台二选一、只跑一条（不要连着跑两条）：
#    InstaBox 形状（默认、3 台服务机）：
python3 examples/keeper_main.py --init
#    通用平台（必须在 init 时就选对形状，之后只改 platform 段无效，见下）：
python3 examples/keeper_main.py --init --platform generic_http
#    --machines N 改服务机台数（2~5，默认 3）；另有协调机再加 --coordinator
#    （协调机不值班、不进轮班）。例：2 台通用平台 + 1 台协调机：
#    python3 examples/keeper_main.py --init --platform generic_http --machines 2 --coordinator

# 3. 按模板注释填写：config.json 里的机器 ID/账号映射，
#    .env 里的平台 API 密钥（密钥只进 .env，不要写进 config.json）。
#    平台对接改每台机器自己的 machines[].provider 段
#    （type/接口地址 env 名/路径/鉴权/状态映射/超时/上限），不必改调度代码；
#    platform 段只是全队默认值，被每机 provider 逐键覆盖——
#    只改 platform 段、而每机 provider 里已有同名键时，改了静默无效
#    （--check/启动会对 platform.type 与每机 provider.type 不一致报错/警告）。
#    多账号时每账号一把密钥，见下方「多账号」一节。

# 4. 只读验证：查配置与各机状态，不 resume、不 suspend
python3 examples/keeper_main.py --check

# 5. 默认影子运行：只记录「本会做什么」，不执行
python3 examples/keeper_main.py          # 主循环
python3 examples/keeper_main.py --once   # 或只跑一轮看决策

# 6. 影子对照确认无分歧后，才打开执行（建议影子 1~2 周，见验收表）
python3 examples/keeper_main.py --execute
```

> ⚠️ **`--once` 的退出码不代表 API 健康**：影子（及 `--execute --once`）单轮 tick 即使平台 API 全挂、各机状态全为 `null`、Fail-Closed 不发任何启停令，进程仍以退出码 **0** 结束。退出码只反映进程级错误：配置/启动校验失败为 2、未捕获异常为 1（`--check` 配置/启动校验（含适配器构建）失败退出码 2、适配器只读验证失败（`check FAILED`）退出码 1）。所以 cron / CI / 监控**不能只看退出码**判健康，必须解析 `--once` 输出 JSON 里的 `api_ok` 与 `states`（`api_ok: false` = 至少一台状态为 `null` / API 失败；全挂时 `states` 全为 `null`（不是字符串 `"unknown"`）），连续 `api_ok: false` 要告警；常驻模式同理盯 heartbeat 新鲜度。注意输出首行是模式行（`keeper SHADOW mode; ...`），JSON 在其后，解析时取其后的 JSON 块。

常驻运行三选一，模板都在 `examples/deploy/`：**Docker**（适合已有容器环境）、**systemd**（`keeper.service` + `keeper.timer`）、**cron**（`keeper.cron.example`，带 `flock` 防重入）。三套模板的 `.env` 都由 keeper 自己用 `--env-file` 解析（systemd 不用 `EnvironmentFile=`、Docker/compose 不用 `env_file`——两者的引号/注释规则与 keeper 解析器不同，同一文件会读出两个密钥值；单一解析口径）。cron/systemd 的单 tick 超时已放大到 300 秒覆盖最坏 tick（串行平台调用：`最坏 ≈ (N + 约 3) × max(provider.api_timeout_seconds) + 20 秒`，`keeper.api_timeout_seconds` 只是默认值；N 或 api_timeout 更大按公式同步调大，模板内有换算注释）。宿主环境变量与 `.env` 同名不同值不静默：holder/密钥/API base/机器 ID 映射冲突启动报错（只点名不打值），其他名字警告后宿主胜出。先用影子模式常驻对照，验收通过后再在同一常驻方式里加上 `--execute`，不要一上来就执行。

外部哨兵是**可选**的最后兜底：`examples/deploy/` 下有一键部署脚本，默认 `probe_only`（不持有平台密钥、只探值班机、只记录 `needsWake`）。不装哨兵也能跑 keeper；要装也先保持 `probe_only`，读完下方脑裂窗口一节再考虑 `wake`。⚠️ `probe_only` 只记录不唤醒，**必须接告警**（盯 `/status` 的 `needsWake`/`heartbeat_stale` 通知到人），否则只是一本没人看的日志；同理 keeper 本身要配存活监控（进程守护自动重启 + 外部 dead-man 告警：心跳年龄超过 2~3 个 tick 就通知，不要只靠 keeper 自己发告警），哨兵在 keeper 心跳停了以后什么都不探不唤醒，替代不了这层监控（见下文哨兵定位一节）。

> 「5 分钟」指的是跑到影子模式，不是 5 分钟就打开执行。安全铁律不变：**休息机禁探活、状态未知 Fail-Closed、先影子对照再执行**。跳过影子期直接 `--execute`，仍可能亲手制造本包要防的同时冷却事故。

## 问题背景


很多免费档云机器有三条规则（具体数字以你的平台为准，本包默认值只是示例）：

1. **闲置暂停**：一段时间没有流量（示例 30 分钟）就被暂停，暂停期间不计连续运行时间。
2. **连续运行上限阶梯续时**：连续运行上限从低档起步（示例 120 分钟），经历冷却后升档（120 → 240 → 480 分钟）。
3. **超限冷却**：连续运行撞到上限就被强制冷却一段时间，冷却结束上限升一档。

单台机器时这只是「定时下线」。多台轮班时真正的事故是：**两台（甚至全部）机器在同一时刻进冷却**，服务整体不可用，且冷却结束时间也对齐，下一次还会撞。

## 根因：假休眠把运行钟对齐了


最常见的撞冷却不是排班排错，而是**探活**：

```
值班机 A 正在服务 ──探活脚本每分钟 ping 一下休息机 B「看看它活着没」
                        │
                        ▼
              B 被摸醒，闲置计时清零，永远暂停不了
              B 的连续运行钟和 A 同步累积（假休眠）
                        │
                        ▼
              A、B 在同一时刻撞上限 → 双机同时冷却
```

同理，平台 API 查询失败时「猜它睡了、顺手 resume 一下」（Fail-Open），也会把休息机摸醒对齐。所以本包的两条铁律：

- **休息机禁探活**：不 ping、不访问它的公开 URL、不做任何会产生流量的检查。想确认状态只能查平台 API 的状态字段，且只在允许窗口内查。
- **Fail-Closed**：API 状态未知（超时、报错、返回看不懂）就**什么都不做**——不 start、不 resume、不 suspend。宁可交班晚一点，也绝不亲手制造双机对齐。

## 架构原理


```
                ┌────────────────────────────────────────────┐
                │              外部哨兵 sentinel              │
                │  (Cloudflare Worker 等, 全机睡死时最后兜底)  │
                │  只探值班机 · 冷启动容忍 · 最多唤醒一台      │
                └──────────────▲─────────────────────────────┘
                               │ heartbeat (fence + seq)
   ┌───────────────────────────┴───────────────────────────┐
   │                     keeper (唯一执行者)                 │
   │  Fail-Closed: api_ok=False 时不 start/resume/suspend   │
   │  只做: 值班机窗口内查状态 / 预热窗 resume 下一班        │
   └──────▲──────────────────────────────────┬─────────────┘
          │ 决策 (纯函数, 可影子运行)           │ 平台 API
   ┌──────┴───────────────┐        ┌─────────▼─────────┐
   │   scheduler 调度核心   │        │  machine-a (值班)  │── 服务流量
   │  轮班表 · 相位错开     │        │  machine-b (预热)  │── 交班前 5 分钟才醒
   │  eff duty · PAD       │        │  machine-c (休息)  │── 禁探活, 闲置暂停
   │  may_touch 门控       │        └───────────────────┘
   │  fencing token 仲裁   │
   │  pending 部署队列     │
   └──────────────────────┘
```

核心机制（`src/scheduler.py`，与机器数无关的纯函数 + 小类）：

- **相位错开 = 一个有效班长**：各机值班起始相位依次错开一个有效班长（`phase_offsets` 返回 `index × 有效班长`，与轮班表 start 时刻、甘特图一致），周期为 N × 有效班长，运行钟与冷却时刻天然不对齐。
- **eff duty（有效班长）** = `min(班长, 上限 − PAD)`。PAD（Pre-emptive Avoidance Deadline，中文：**提前交班缓冲**，默认值 **15 分钟**，配置 `pad_skip.pad_minutes`）在撞上限前提前交班；上限还停在 120、班长 180 时，有效班长自动压到 105（= 120 − 15）。
- **may_touch 门控**：探活的唯一入口。`api_ok` 为假、状态不是 `running`、不在有效班长窗/预热窗内——任一不满足就不碰。
- **fencing token 单调仲裁**：只有持有当前 token 的协调者能发令；旧 token 一律拒绝；超过上限的 token 视为损坏/伪造直接拒绝、绝不采纳（采纳了会把所有合法执行者锁死）。
- **pending 部署队列**：新部署只 supersede **同一 target** 中**未 claim、或 claim 租约已过期**的待办，不动其他 target；**租约未过期的已 claim 待办绝不被 supersede**——新待办排在它后面、等它完成才可被 claim，同 target 顺序不乱、永不双部署。执行模型是**单执行者**：只有一个进程/线程 claim 后执行（生产者可多进程 `enqueue`，flock 串行化）；claim token/租约只是崩溃/竞态防线，**不是多执行者许可、也不保证 exactly-once**——执行者在副作用后、`mark_done` 前崩溃或跑过租约，待办会被重新 claim，所以执行必须幂等，租约须大于最坏执行时长（或中途 `renew_claim`）；租约过期后以新 token 重新 claim，旧 token 失效。盘上 `claim_expires_at` 远于 now+30 天+300 秒偏差、乃至大到不可表示（`10**400`、`1e999`→+inf、或超 4300 位整数——加载时以 `parse_int` 封顶为哨兵逐字段分类，不让 JSON 解析器整份拒绝；≤4300 位分块解析，进程 int 上限调低到 640 也不缩水）的都按已过期处理（后者加载时归一为 `0.0`），不整份隔离、不卡远期，token 保留到被 reclaim/supersede 为止，其余待办保留；负的超限 expiry 仍按损坏隔离。`pending()` **仅供巡检**（默认不含租约未过期的已 claim 待办，`include_claimed=True` 才看得到），不得拿巡检快照直接执行——执行必须走 `claim()`。队列**永不截断**（截断 = 静默丢部署，要限长就告警，不要丢）；原子写（唯一 tmp + fsync + rename + 目录 fsync）；文件损坏时隔离改名、空队列重启，损坏文件留作取证。单条 payload 有上限：深度 ≤ 64（`PENDING_QUEUE_MAX_PAYLOAD_DEPTH`）、展开大小 ≤ 100_000（`PENDING_QUEUE_MAX_PAYLOAD_EXPANDED_SIZE`，共享子对象/字符串/大整数按每次出现计数，字符串按长度、大整数按十进制位数、键也计）、单个整数 ≤ 4300 位（`PENDING_QUEUE_MAX_PAYLOAD_INT_DIGITS`，符号不计，超限审计拒绝、绝不静默改值，`enqueue` 明确报错；这是固定口径——进程 int 上限调低如 `PYTHONINTMAXSTRDIGITS=640` 时，≤4300 位整数分块解析/编码原样往返，不抬高进程上限；**提醒**：分块只覆盖队列自身的解析/编码，队列外调用方在 640 上限进程里自己对含 >640 位整数的 payload 做 `repr()`/`str()`/`json.dumps()`/日志格式化仍会触发进程 int 上限抛 `ValueError`——巡检打印 `pending()` 快照等先把大整数截断/脱敏，或 payload 里改存字符串）；循环、非 JSON 类型与孤立代理字符同样拒绝。`enqueue` 碰队列文件之前就拒绝超限 payload；盘上已有超限 payload 的队列文件加载/重载时整份隔离、空队列重启——升级前先清理，别让一条超限 payload 带走整个队列。
- **heartbeat 防假活**：新鲜度要求 boot_id 一致、seq 严格递增、单调钟递增、墙钟年龄在界内。旧文件、重放的时间戳都不算活着。

同一架构的 Mermaid 版（GitHub 原生渲染，手机端不折行；上图 ASCII 保留给纯文本环境）：

```mermaid
flowchart TB
    S["外部哨兵 sentinel<br/>只探值班机 · 最多唤醒一台"]
    K["keeper（唯一执行者）<br/>Fail-Closed：状态未知就不碰"]
    SC["scheduler 调度核心<br/>轮班 · 相位错开 · eff duty · PAD<br/>may_touch 门控 · fencing · pending 队列"]
    A["machine-a（值班）"] -->|服务流量| U["用户 / 入口层"]
    B["machine-b（预热）<br/>交班前 5 分钟才醒"]
    C["machine-c（休息）<br/>禁探活 · 闲置暂停"]
    SC -->|决策（纯函数，可影子运行）| K
    K -->|平台 API| A
    K -->|平台 API| B
    K -.->|不碰| C
    K -->|heartbeat（fence + seq）| S
    K -->|推送当前值班目标 + fence| U
```

N=3 轮班甘特图（示例参数：有效班长 105 分钟、预热 5 分钟、闲置暂停阈值 30 分钟；一个完整周期 315 分钟）：

```mermaid
gantt
    title N=3 轮班（示例，有效班长 105 分钟）
    dateFormat HH:mm
    axisFormat %H:%M
    section machine-a
    值班           :active, a1, 00:00, 105m
    闲置等待暂停    :a2, after a1, 30m
    暂停休息（禁探活）:done, a3, after a2, 175m
    预热           :a4, 05:10, 5m
    section machine-b
    预热           :b0, 01:40, 5m
    值班           :active, b1, 01:45, 105m
    闲置等待暂停    :b2, after b1, 30m
    暂停休息（禁探活）:done, b3, after b2, 70m
    section machine-c
    暂停休息（禁探活）:done, c0, 00:00, 205m
    预热           :c1, 03:25, 5m
    值班           :active, c2, 03:30, 105m
```

读图要点：任何时刻只有一台值班、一台至多预热 5 分钟，其余时间每台都有 ≥30 分钟的完整闲置窗口触发暂停、清零运行钟；三台的运行钟相位错开 105 分钟，冷却时刻天然不对齐。

## 入口层、状态 API 与脑裂边界（最容易重新踩坑的地方）

### 入口切换与反向代理：入口层只读目标，绝不自己扫后端

架构图里「machine-a（值班）— 服务流量」中间的入口层（反向代理、Worker、DNS、负载均衡）是实践中最容易把休息机摸醒的地方。硬约束：

- **入口只读 keeper 推送的当前目标**：keeper 每次交班后把「当前值班机 + fence」推送给入口层（或写入入口可读的配置存储），入口按 fence 取最新一份、只转发到那一台。入口层**严禁**自己定时扫全部后端、严禁对全部后端做 active health check——反向代理默认的健康检查（nginx `health_check`、HAProxy `option httpchk`、云 LB 的探活）必须只指向当前值班机，或直接关掉、改用被动失败判定（passive：真实请求失败才摘除）。对休息机的任何探活都会重置它的闲置计时，等于亲手制造假休眠。
- **切换要带 fence 防回滚**：入口收到 fence 小于已生效值的目标推送直接丢弃，防止延迟到达的旧推送把流量打回刚下班的机器。
- **DNS 切换的缓存坑**：靠改 DNS 记录切换入口时，解析器与客户端缓存会让一部分流量在 TTL 内继续落到旧值班机（刚下班那台）——这段时间旧机吃到真实流量、闲置计时被重置。缓解：TTL 压到平台允许的最小值（示例 60 秒）且切换时新旧两台短暂并行服务、旧机延迟 suspend（至少等 2×TTL + 预热窗）；或者干脆不用 DNS 切换，用一个固定入口（Worker/反代）按 keeper 推送的目标转发，切换即时生效。休息机直链仍按前文规矩不公开、不进任何监控列表。
- **可运行的访客入口**：`examples/entry_proxy.py` 只读 keeper 推送的 duty 目标文件（fence/过期/`ready` 就绪门控校验）反代到当前值班机，严禁探活休息机、被动失败短重试、错误页不缓存；交班以「访客无感」为目标做预热重叠（已测范围：假 transport 访客模拟场景内零失败；真实入口、nginx/Caddy 模板实机解析与长连接不在已测范围内，见 [验收场景](docs/验收场景.md) B09 与访客访问层「极限如实」一节）、就绪/首请求试切成功才切流、旧机排空、GET/HEAD 重试落新机、静态缓存/stale-if-error 兜底与入口本地健康端点；入口自身有界（连接槽+健康保留槽、请求头总时限/总量 cap、请求体与响应慢读总时限/最低速率（SSE 豁免）、Worker 上传同预算+大小 cap、Expect 校验后手动 100 且 health 读 body 前短路永不发 100、上游 connect+头+首 chunk 总预算、Worker fetch 头时限感知上传进度/KV/Cache 读写时限与迟到写排序+后台写 chain tail 注册 `ctx.waitUntil`（30 秒共享残余）、目标刷新异步访客/health 不等 floor fsync、关连接 lingering drain（缓冲不抵内核 cap、恒关响应 MSG_PEEK 判未读）、目标/floor/config 64 KiB 有界读，见访客访问层「入口自身有界」一节），`X-Forwarded-Proto` 默认 `http`、TLS 终结器在前才显式 `--forwarded-proto https`（⚠️ 跨云/跨账号「无感」只对无状态或共享状态的应用成立：DB、上传、session 必须外置共享，数据在本机则交班必丢/必分叉，见下文数据层一节）；`python3 examples/entry_proxy.py --init <目录>` 生成 nginx/Caddy/Cloudflare Worker 入口配置（这是 entry_proxy 自己的 `--init`，与上文 keeper_main 的 `--init` 不是同一个命令）。访客如何稳定落值班机、[无感交班时序与极限](docs/访客访问层.md#访客无感交班预热重叠就绪才切旧机排空)、反代与 DNS 切换对比、直链风险与降级页见 [docs/访客访问层.md](docs/访客访问层.md)。

### 业务健康：`/healthz` 存活 vs `/readyz` 就绪，入口只查当前 + 候选

`examples/health_server.py` 是可运行示例：`GET /healthz`（旧 `/health` 同义，哨兵探这个）只证明进程活着、不查依赖；`GET /readyz` 查进程（含排空标志）/DB/依赖/版本，任一失败回 503（只暴露检查名与真假，不暴露错误细节/路径/机器身份）。检查可配回调（嵌入应用进程，推荐）或 env 文件（`HEALTH_DB_FILE` 只读打开 SQLite 查 schema、`HEALTH_READY_FILE`、`HEALTH_DEPENDENCY_FILES=name=/path`、`APP_VERSION`/`HEALTH_EXPECTED_VERSION` 版本门控），未配置的检查会省略、不会假报 `true`。

探活范围只有两个对象：**当前值班机**（存活 + 就绪）与预热窗内 keeper 点名的**唯一候选接班机**（仅就绪，晋升/放弃后立刻停查）。休息池一个都不查。共享依赖（所有机器共用的外部 DB）故障时全机 `/readyz` 503 是诚实状态——唤醒休息机修不好 DB，只会对齐运行钟；此时入口降级 + 告警。只有当前机进程死（`/healthz` 失败）或本地故障，才由 keeper 拉替补。哨兵探 `/health` 是存活层，证明不了业务就绪，就绪靠 keeper `ready` 推送与入口试切门控。详见 [docs/访客访问层.md](docs/访客访问层.md)。

### 数据层：独立 DB / 对象存储 / 共享 session（跨云无感的前提）

轮班机可能分属不同云/账号、随时暂停冷却，交班后还要在的数据不能只存本机：

- **独立 DB**：机器之外的数据库服务，每台都能连（TLS、最小权限、连接池额度）；跨云算往返延迟与出站流量，DB 所在云故障 = 全机不就绪，调度救不了。
- **对象存储**：上传/附件放 S3 兼容对象存储（预签名直传/直读）；本机只放可重建缓存与临时文件。
- **session 共享或无状态**：无状态令牌（签名密钥各机一致、可轮换）或共享 session 存储；session 只在本机内存/文件 = 交班全员掉登录，sticky session 则直接破坏交班。
- **⚠️ SQLite 本机警告**：每机一份本地 SQLite 是几份分叉数据；网络文件系统多机写、文件互相同步覆盖都会损坏/丢写。SQLite 只适合单机开发、只读快照随版本发布、或明确单写者 + 备份且接受丢失窗口；多机轮班写数据请换独立 DB。`/readyz` 在两台各连一份分叉 SQLite 时双双报绿，比一台诚实 503 更危险。
- **迁移向前兼容**：新旧代码在交班/回滚期共存，走 expand-contract（先加列/双读双写/回填，全部机器升完再删旧列/收紧约束）；候选机版本门控（`/readyz` 版本不符不切流）就是为这个窗口。
- **交班一致性**：写只写共享 DB；已发送写请求的响应丢失靠应用幂等键防重复；强一致读走主库（别把复制延迟误判成交班丢数据）；后台任务靠 epoch/fence 单跑、旧机迟到定时器被拒；旧机排空在飞请求后再 suspend；备份/PITR 独立于轮班机并演练恢复。通俗版见 [docs/使用指引.md](docs/使用指引.md#数据层跨云轮班的前提不是可选项)。

### 查状态 API 必须无副作用（接入前验证，别假设）

「先说前提」第 1 条要求平台有查状态 / resume / suspend 的 API，还要再加一条：**状态查询本身不能唤醒机器、不能重置闲置计时**。有些平台的状态/日志接口在后端实现里会隐式刷新活跃时间，keeper 每分钟查一次状态，休息机就永远暂停不了——而且这种坑从文档上看不出来。验证方法（影子期顺手做完）：

1. 让一台非值班机进入闲置，记下它本应暂停的时刻（最后一次真实流量 + 闲置阈值，示例 +30 分钟）。
2. 期间按 keeper 的正常频率只调用状态查询 API，不访问它的任何公开 URL。
3. 到点后查平台控制台/API：它是否如期进入暂停。若没暂停、或活跃时间被查询刷新，说明状态 API 有副作用——这种平台要么把状态查询频率压到闲置阈值以下且只查值班机，要么本包不适用（Fail-Closed 与禁探活都建立在「查状态不摸醒」之上）。

同理验证 resume/suspend 的真实效果与状态回读延迟，见下文「真实 API 验证」四步。

### fencing token 存哪：KV 最终一致不能当强一致锁

- **单写者原则**：fence 只能由唯一 keeper 签发，签发状态必须存在**强一致、单写者**的存储里——keeper 本机持久化状态文件（本包 `FencingArbiter(state_path=...)`，原子写 + flock）、或 Durable Objects 这类强一致存储。
- **Cloudflare KV 是最终一致的**：写入后全球可见有延迟（通常数十秒量级），两个并发写者可能各自读到旧值、签出相同或倒退的 token。KV 只能当**分发缓存**（keeper 把已签发的 fence/当前目标写进去给入口层和哨兵读），不能当仲裁锁本身；读到旧 fence 的后果必须只是「晚一点切换/晚一点唤醒」，不能是「两个执行者同时发令」。GitHub Actions 同理：workflow 之间没有强一致共享状态，fence 状态要落在外部单写者存储里，不能靠仓库文件并发提交仲裁。
- 哨兵侧只**校验** fence（拒绝旧 fence、拒绝超上限的伪造/损坏 fence），从不签发。

### 哨兵与 keeper 的脑裂窗口：切换中别误唤醒刚下班机

危险时序：keeper 刚 suspend 掉 A、正在拉起 B，heartbeat 因网络抖动延迟，哨兵误判「全机睡死」，把刚下班的 A 重新打醒——A 的运行钟和 B 重新对齐。防法（本包哨兵示例已按此实现，改参数时别破坏）：

- **失联判定要慢**：heartbeat 新鲜度窗口 + 连续探活失败阈值双重确认（示例：cron 每 5 分钟一轮、连续 3 轮失败才考虑唤醒，即至少约 15 分钟持续失联），单次抖动绝不触发。阈值要大于一次正常交班的时长（预热 + resume 生效 + 入口切换，示例 5~10 分钟）。
- **只探值班机、最多唤醒一台**：哨兵只探 keeper 心跳里声明的当前值班机；唤醒前先查平台状态（状态说 down 也先查 health，状态可能滞后）；一次事故只唤醒一台，唤醒后进入重试冷却（示例 10 分钟），不拿 cron 锤平台 API。
- **挑选规则避开刚下班机**：候选按轮班顺序取下一班，且跳过「刚下班不久（示例 < 预热窗 + 闲置阈值）」与「平台状态为冷却中」的机器；心跳过期（keeper 可能已死、值班声明不可信）时不探不唤醒，只记录 `needsWake` 交给告警/人工——宁可慢恢复，不可误唤醒制造对齐。
- `probe_only` 模式（默认）从根本上没有这个问题：哨兵不持有平台凭据、只记录状态，唤醒交给 keeper/告警通道。三账号结构下推荐保持 `probe_only`。

### 参数可行性公式（排班前先验算，别靠感觉）

示例值（以你的平台实测为准）：闲置暂停阈值 30 分钟、预热窗 5 分钟、PAD 15 分钟、名义班长 180 分钟、上限阶梯 120 → 240 → 480 分钟、冷却时长示例 60 分钟（实测过的平台还有升档冷却：第一档约 5~20 分钟、第二档约 60~75 分钟、第三档约 120~135 分钟，冷却结束或自然暂停满约 2 小时后升档计数重置——你的平台规则不同就改配置，别套数字）。

1. **休息窗口必须够触发暂停**：每台下班到下次预热之间的休息窗口 `≈ (N−1) × 有效班长 − 预热窗`，必须 `> 闲置阈值 + 交班延迟/时钟漂移余量`（休息窗口已扣除预热窗，不要重复算）。否则刚下班还没暂停就又接班，运行钟根本清不零。示例 N=2、有效班长 105：休息窗口 ≈ 100 分钟 > 30 + 余量，成立；若有效班长被压到 40 分钟，休息窗口 ≈ 35 分钟，只比闲置阈值多 5 分钟、余量不足——不可行，先拉长班长或加机器。
2. **2 台硬约束**：N=2 时休息窗口 = 有效班长 − 预热窗，所以有效班长必须 `> 闲置阈值 + 预热窗 + 余量`；且单机冷却期间只剩孤机，冷却时长（示例 60、升档最长约 135 分钟）若超过孤机剩余安全运行时间，必然出现不可用窗口——这是物理极限，公式只能帮你提前看见，不能消除。
3. **冷却覆盖**：一台冷却时其余机器要能接力覆盖冷却时长：`冷却时长 ≤ (N−1) × 有效班长` 才不留空档（示例 N=3：60 ≤ 210 成立；N=2 且冷却升到 135 分钟：135 > 105，不成立）。
4. **阶梯续时与 PAD 的交互**：PAD 的目标是永远不撞冷却，所以正常轮班的机器上限会长期停在低档（示例 120），有效班长长期被压到 105——这是预期行为，本包**不**故意触发冷却换升档（那等于主动制造不可用）。若某台因事故冷却升了档（上限 240/480）、各机上限不一致时：**全局有效班长按所有机器中最低的上限算**（`min(各机上限) − PAD`），轮班表相位统一，不要各机按自己的上限排班——否则班长不一致会让相位逐轮漂移、最终对齐。升档机器多出的余量只当安全垫，不当班长用。至于「暂停多久会掉回低档」，各平台规则不同（示例平台：续时靠活跃度阶梯续、冷却升档、自然暂停满约 2 小时重置冷却升档计数）；接入时实测并记录，按最低档做最坏打算排班。
5. **keeper 调度抖动放大 PAD**：keeper 所在平台的定时越不准，PAD 要放得越大：`PAD ≥ 调度最大延迟 + 交班执行时长 + 安全余量`，预热窗同理 `预热窗 ≥ 调度最大延迟 + resume 生效时长`。示例：GitHub Actions 定时延迟几分钟到几十分钟都有可能，按最大延迟 20 分钟估，PAD 至少 20 + 交班 5 + 余量 5 = 30 分钟（此时有效班长 = 120 − 30 = 90，再代回公式 1 验算休息窗口）。另外注意 GitHub 的现实限制：**公开仓库的定时 workflow 在连续 60 天无 commit 后会被自动停用**，且定时任务只在默认分支上运行——用 Actions 当 keeper 要有「workflow 还活着」的监控，停用即等于 keeper 长期 down。

代码里有同名校验函数可直接验算：`scheduler.rotation_feasibility(n, shift_minutes, run_cap_minutes, ...)` 返回有效班长、休息窗口与不成立的约束清单，排班/改配置前先跑一遍。

### API 长时间故障恢复后：先对账，再恢复调度（冷恢复）

Fail-Closed 保证了故障期不乱碰，但故障恢复那一刻（可能一小时没拿到真实状态，各机运行钟已与本地预测严重偏离）直接按原时间表执行，同样危险：本地以为 A 在值班，实际 A 已冷却、B 被外部唤醒在跑。冷恢复流程：

1. **冻结一轮**：API 恢复后的第一个 tick 只读不写——逐台查平台状态（状态/运行钟/冷却结束时间），与本地预测逐项对账，差异全部记录告警。
2. **以平台状态为准重建相位**：谁在跑、谁在冷却、谁暂停，按实测重排下一班顺序（优先选休息最久、运行钟最干净的接班），不要硬套故障前的轮班表；fence 递增一档，让故障期可能残留的旧指令全部失效。
3. **只动一台**：对账后第一步只确保「有一台健康值班机 + 入口指向它」，其余机器保持现状等它们自然暂停/冷却结束；确认值班稳定一个完整预热窗后，再恢复正常轮班节奏。
4. **对账不通过就继续 Fail-Closed**：状态查不全、字段看不懂、两台同时 running 且分不清谁是值班——保持不动并告警，人工介入。冷恢复的目标是「恢复到已知状态」，不是「尽快恢复原时间表」。

## 进阶验证与平台对接细节

入口就是首屏的 `examples/keeper_main.py`：`--init` 生成 `config.json` + `.env` 模板（通用平台加 `--platform generic_http`，台数 `--machines 2~5`、协调机 `--coordinator`），`--check` 只读验证，无参数主循环与 `--once` 都是默认影子模式，`--execute` 才真正执行。完整部署顺序见 `docs/deployment.md`。想先自查原理与本机环境，可跑测试与模拟：

```bash
python3 -m unittest discover -s tests -v
node --test tests/sentinel.test.mjs   # 哨兵测试 (需 Node, 无网络)
python3 sim/sim_n.py            # 30 天极端/残余, 结果写入 sim/RESULTS.md
python3 sim/extreme.py          # 90 天长跑/keeper 宕机/端到端故障注入, sim/EXTREME_RESULTS.md
```

平台对接的默认路径是改配置，不是写代码：init 时先用 `--platform generic_http`（或默认 InstaBox 形状）选对模板，再在 `config.json` 每台机器的 `machines[].provider` 段填接口地址 env 名/路径/鉴权/状态映射，密钥只从 `.env`/环境变量读；`platform` 段只是被每机 `provider` 逐键覆盖的全队默认值，只改它而每机已有同名键时静默无效（`platform.type` 与每机 `provider.type` 全不一致时 `--check`/启动直接报错，部分不一致醒目警告）。API 失败必须抛错/返回未知，不许猜状态。主配置未知键在顶层/各段/每台机器/provider/platform 每一层都启动报错并给拼写建议（`shift_minuts` 这类 typo 不再静默让默认值继续跑；`_` 开头的注释键如 `_comment` 任意层放行），provider/platform 还按有效 `type` 上下文判：generic_http 专属键（`paths`/`auth_header`/`max_attempts` 等）写在 instabox 机器上、或写进没有任何 generic_http 机器继承的 `platform` 默认值里，同样启动报错（死配置不静默）；provider/platform 非对象与未知键一次报全。配置与 `.env` 均有界读（普通文件、1 MiB 上限，FIFO/设备/超限干净退出码 2 不挂死），配置带 UTF-8 BOM 可读；`.env` 重复键与畸形引号（未闭合/错配/闭合后跟垃圾）直接报错退出 2（不猜哪行生效、不带引号猜值，报错不带值；引号值可带行尾 `# 注释`，引号内的 `#` 是数据），双引号转义单遍扫描（`\\n` 是字面反斜杠+n、`\n` 是换行）。三个入口的命令行参数都不接受缩写（`--exec`/`--dev`/`--force-` 一律拒绝，危险开关必须写全）。全部状态文件（fence/epoch/keeper 账本/duty/entry/handover/node-health/计数器等）同样共享有界普通文件读（1 MiB 上限，待部署队列 PendingQueue 用 64 MiB 宽上限容纳合法大 payload），FIFO/目录/超限一律进各加载器的 corrupt 处理（execute Fail-Closed、shadow 警告、队列隔离重启），不挂死不无界缓冲不静默重置。holder id 必须是显式唯一值：`--init` 模板 `keeper-main-CHANGE-ME` 及一切占位子串拼写（`change-me`/`placeholder`/`your-`/`example` 等，任意来源任意大小写）与 hostname 派生回退都只许 shadow/`--check` 警告，`--execute` 直接拒绝（runtime 构造 execute 时对占位 holder 亦防御拒绝；`KeeperRunner` 的 `holder_id` 默认 `None`、无显式 holder 的 execute 直接拒绝、`execute` 非 bool 直接报错，不再有共享默认身份）。`platform.ready_url` 一律拒绝（全队继承同一就绪端点等于每台机探同一台机），`ready_url` 只能逐机写，且各机有效就绪端点（`ready_url` 或 `base_url + ready_path`）不得重复、不得指向他机 `base_url` 之下。fleet/handover 时长数值有统一上限（分钟类 ≤100000、handover 秒类有界），巨值配置启动即拒。运行时路径（config/env/`entry.target_file`/state）两两别名（同 realpath 或硬链接）一律拒绝启动，entry 推送绝不覆写配置/密钥/fence 状态。哨兵心跳与入口 webhook 的 POST 是 10 秒**总时限**（watchdog，慢滴响应头/体不钉死 tick），且不走环境代理（`ProxyHandler({})`，token 不经 `http_proxy`/`https_proxy`）。只有当平台形状超出 `provider` 段能表达的范围时，才需要按 `src/keeper.py` 的 `PlatformClient` 接口写适配器（InstaBox 形状可参考 `examples/instabox_adapter.py`）。无论哪条路径，都要按平台最新 API 文档逐项核对端点/字段，并走完下方「真实 API 验证」。

影子运行的语义不变：只记录「本会做什么」、不执行，与真实状态对照 1~2 周无分歧后再打开 `--execute`。注意影子运行是与现有值班方式并行对照，不是让机器无人值班；执行模式下冷启动时值班机处于 suspended，keeper 会 resume 值班机本身（`duty_suspended_cold_start`），错过预热窗也会迟到补唤醒下一班；交班（包括 PAD/cover 提前交班）后，新 serving 机确认 running（handover 模式还须 app-ready）、entry 切流并排空 `suspend_after_minutes`（示例 5 分钟）后，keeper 主动 suspend 被取代的旧机重置其运行钟，serving 机本身永不 suspend。

### 三个账号三台机器：多账号适配器（常见情况）

很多免费档是一人一账号一台机器，三台机器分属三个账号——**一把 API Key 管不了三台**，旧版单账号配置（`INSTABOX_API_KEY` + `INSTABOX_MACHINE_IDS`）在这种结构下根本跑不通。适配器现在支持每账号独立凭据，按显式的 machine → account 映射路由：

```bash
# 每账号一把 key + 它名下的机器; API 地址可共享, 也可每账号单独设
export INSTABOX_API_BASE="https://api.example.com"   # 占位, 换成平台真实地址
export ACCOUNT_A_API_KEY="..."        # 只进 env/secret, 永不进仓库
export ACCOUNT_A_MACHINE_ID="machine-a"
export ACCOUNT_B_API_KEY="..."
export ACCOUNT_B_MACHINE_ID="machine-b"
export ACCOUNT_C_API_KEY="..."
export ACCOUNT_C_MACHINE_ID="machine-c"
# 可选: ACCOUNT_A_API_BASE 覆盖共享地址; ACCOUNT_A_MACHINE_IDS=a1,a2
# 表示一个账号名下多台机器
python3 examples/instabox_adapter.py  # 只读冒烟: 打印每台状态, 不唤醒不暂停
```

隔离规矩（都有单元测试覆盖）：

- **跨账号拒绝**：机器 ID 不在映射里、或拿 A 账号的 client 查 B 的机器，网络调用之前就抛错。适配器**绝不**拿其他账号的 key 挨个试「哪个能查到」。
- **单账号故障隔离**：A 账号 API 挂了、key 填错（401）、被限流（429），`get_all_states()` 只把 A 的机器标 `null`（内部 `None`），B/C 照常报告。`null` 不是 keeper 状态，按 `api_ok=False` 处理、什么都不碰。跨云 `ProviderRegistry.get_all_states()` 有界并行（`min(8, N)`、结果保配置序、单机失败只标自己 unknown）；同一 client 对象被多台机器共用时串行调用不并发，不同对象才并行。
- **配置不全 Fail-Closed**：有 key 没机器、同一台机器配了两个账号、占位符没换——直接拒绝运行，不猜。`ACCOUNT_<LABEL>_` 前缀为本适配器保留，变量名打错（如 `ACCOUNT_C_KEY`）也会直接报错，不会静默丢掉 C 账号；别拿这个前缀给其他程序用。
- **单账号兼容**：三台真在同一账号下时，旧 `INSTABOX_API_KEY` 配置照常可用；迁移就是把 key 拆到各账号、机器 ID 挪到所属账号下，keeper 接口不变（`adapter_from_env()` 自动选形状）。

### 真实 API 验证：先只读，再影子，最后才写

适配器里的端点路径、鉴权头、状态字段是**泛化示例形状，未经任何平台官方背书，也没有拿真实账号验证过**；单元测试用的是假响应，只能证明程序逻辑，不能证明真实 API 长这样。接真实机器前按顺序来，一步都别跳：

1. **对文档**：拿平台最新 API 文档逐项核对端点、鉴权方式、状态字段与取值，改适配器里不一致的地方；文档没写的行为不要假设。
2. **只读验证**：平台支持只读 key 就先用只读 key。只跑 `get_state`（上面的冒烟命令就是），逐台与平台控制台显示的状态对照；故意填错一把 key、查一个不存在的机器 ID，确认得到的是抛错（`--check` / `states` 里为 `null`），而不是猜出来的状态。
3. **影子运行 1~2 周**：keeper 只记录「本会做什么」、不执行，与真实值班状态对照，分歧归零才算过。
4. **小步打开写操作**：先在一台非值班机器、有人盯着的窗口手动验证一次 resume/suspend 的真实效果与状态回读，再打开自动执行；保留随时关回影子模式的开关。

跳过只读+影子直接打开写操作，等于拿三台机器的冷却相位做实验。

协调机部署窗口：协调机永远不当值班机，所以「等它值班时补 pending」的规则对它不成立，pending 会永远卡住。协调机的部署/重活改走 `coordinator_deploy_window()`：只在班次中间的安全窗执行（离上次交班和下次交班都至少 `guard_minutes`，示例 45 分钟；有效班长被 PAD 压到 105 分钟时窗口只剩第 45–60 分钟），状态未知/冷却/down 或 API 不明时一律等（Fail-Closed）；协调机处于 suspended 时，窗口内 resume 它就是计划内的刷新窗，不算探活。若有效班长 ≤ 2×guard，窗口不存在——要么调小 guard，要么等上限升档后拉长班次，不要硬闯交班点。

哨兵（`sentinel/worker.js`）是可选的最后兜底，`examples/deploy/` 下的一键部署脚本默认以 `probe_only` 部署；用 `SENTINEL_MODE` 显式二选一：**A 唤醒版（`SENTINEL_MODE=wake`）**——自己实现 `wakeMachine()` 对接平台 API（示例端点同样未经真实 API 验证，按上文只读验证流程走），平台凭据只放 Worker secret；三账号结构下要按账号各绑一把（`PROVIDER_CREDENTIAL_A/B/C`，与机器表里的 `account` 标签对应），某账号没绑凭据时绝不拿其他账号的 key 顶替——一把 key 唤醒不了别人账号的机器，硬试只会 401。接受「Worker 被攻破 = 全部机器被接管」的风险，凭据尽量收窄权限；三账号场景更推荐 B 版，别把三把平台 key 放在第三方 Worker 里；**B 无密钥仅探活版（`SENTINEL_MODE=probe_only`，推荐默认）**——不设置平台凭据，哨兵只观察值班机、记录状态，值班机持续联系不上时在状态里置 `needsWake`（`/status` 可查），唤醒交给外部 keeper/告警通道；即使误绑了凭据，`probe_only` 也拒绝使用。`SENTINEL_MODE` 不设时默认 `probe_only`（最小权限：只绑凭据不会悄悄激活唤醒，必须显式设 `wake`），写了别的值一律 Fail-Closed 不唤醒；唤醒失败有 10 分钟重试冷却，不会拿 cron 锤平台 API。部署到 Cloudflare Workers，绑定 KV 命名空间 `SENTINEL_KV`，用 secret 绑定设置 `SENTINEL_TOKEN`，把机器表换成你的占位配置。它的规矩：KV 与 Cache 两份状态取较新的一份；**所有角色**（含协调机）都受保护、只探值班机；平台状态说 down 时先查 health 再决定是否唤醒（状态可能滞后）；冷启动容忍 + 连续失败阈值后最多唤醒一台；fence 超上限拒绝；公开端点限流，token 只走 `X-Sentinel-Token` 请求头，URL 里带 token 直接拒绝（URL 会进日志）。`/health` 的 `configError` 除机器表/模式/token 外还查 `SENTINEL_KV` 绑定与（`wake` 模式下）每台服务机的 provider 凭据/API base，配置坏了先在健康检查里暴露，不要等事故时才发现唤不醒；KV 状态只要有值就必须通过状态校验（空字符串、`"null"`/`"{}`/`"[]"`/`"123"`、fence 越界、远未来时间戳都算损坏），否则按读失败 Fail-Closed、Cache 副本不救援，不当首次运行；只有 KV 返回 null/undefined 才是首次运行。手写机器表的 `baseUrl` 与 `load_config` 同口径规范化后查重（尾随根点、`%70` 等 unreserved 转义、`:0443` 等等价拼写规范化后重复拒绝，非 ASCII host 须写 punycode；路径里的 `;params` 是路径的一部分、末段/非末段/尾斜杠拼写一律保留后查重，但 `;params` 藏不住点段：段先按 `%2f`/`%5c` 切分、逐片剥本片 `;...`/`%3b...` 并 `%2e` 归一后再判，`/a/..;x`/`/a/..%3bx`/`/a%2f..`/`/a;b%2f..`（params 在编码分隔符前不遮蔽其后点片）任意位置拒绝，点只在本片 params 里（`/a;..%2fb`）合法，`load_config`/入口 core/生成 Worker 同口径）。机器 `id` 须 1–128 字符、首字符字母数字、其余 `[A-Za-z0-9._-]` 且不含 `..`（`load_config` 与生成器双拒）；哨兵表上限 64 台，`--generate-sentinel` 对 >64 台拒绝生成、不写文件（`load_config` 仍可加载更大舰队）。

### 哨兵定位与跨文件契约（别把两个示例当同一平台）

**哨兵只处理一种情况**：keeper 活着、心跳新鲜，但它声明的值班机联系不上（wake 版唤醒指定替补一台；probe_only 版置 `needsWake` 告警）。**心跳停了（keeper 死了）时哨兵什么都不探、什么都不唤醒**，只置 `needsWake`/`heartbeat_stale`——因为值班指派已不可信，点名的机器可能正在休息，探它就是亲手对齐运行钟。所以哨兵**不是**「无 keeper 兜底复活轮班」的工具；必须另配 keeper 存活告警（盯 `/status` 的 `needsWake` + `lastHeartbeatAt` 年龄），由告警去重启 keeper。陈旧判定只看 `lastHeartbeatAt`（仅 `POST /heartbeat` 更新），cron 自己的 `updatedAt` 刷新不算心跳。

两层监控要分开接、都要真的通知到人：①**哨兵 `probe_only` + 告警**：它只记录 `needsWake`，必须有外部告警盯 `/status` 并通知（区分「keeper 活着、值班机失联」与「心跳过期」两种 `needsWake`，前者等 keeper 拉替补、后者去重启 keeper），装完人工触发一次测试告警确认收到；没接告警的 `probe_only` 等于没装。②**keeper 存活监控**：进程守护自动重启（systemd `Restart=`/容器 restart/cron + `flock` 防双开）+ 外部 dead-man 告警（心跳年龄超过 2~3 个 tick 周期就通知，告警通道不能只依赖 keeper 自己——它死了就发不出来）；定期演练停掉 keeper 验证告警真的响。

适配器示例与哨兵示例是**两个独立的形状示例**，默认假设并不一致，接真实平台时以你核实过的那一套为准并统一两边：

| 契约项 | `examples/instabox_adapter.py` | `sentinel/worker.js` wakeMachine |
|---|---|---|
| resume 路径 | `POST {base}/v1/machines/{id}/resume` | `POST {base}/machines/{id}/resume` |
| 鉴权头 | `X-API-Key` | `Authorization: Bearer` |
| body | `{}` + `Content-Type: application/json` | 同左 |
| 幂等头 | `Idempotency-Key`（每逻辑动作一个、重试复用） | `Idempotency-Key`（每唤醒冷却窗一个） |
| id 编码 | `quote(safe="")` | `encodeURIComponent` |
| 重定向 | 拒绝（不跟随） | `redirect:"manual"`，只认 2xx |
| base 校验 | https、无 userinfo/query/fragment、ASCII/punycode host | 同左且规范化（尾随根点/`%70` 转义/默认端口等价拼写归一，重复拒绝） |

keeper 内部 `Heartbeat`（`src/keeper.py`，机器存活证明：`machine_id/boot_id/seq/monotonic_ts/wall_ts/fence_token`）与哨兵 `POST /heartbeat`（值班指派：`dutyId/nextDutyId/fence/seq/platformStatus/dutyResumedAt`）是**两条不同的通道**，字段不通用。映射关系：哨兵的 `fence` = keeper 当前任期的 `fence_token`；哨兵的 `seq` 是 **keeper 全局单调序号**（整个轮班一个计数器、每次发心跳 +1，必须是非负安全整数，同 fence 内严格递增，与 dutyId 无关），不是内部 Heartbeat 的每机 seq。`dutyResumedAt` 线上单位为 **epoch 秒**（Python keeper 惯例），毫秒值也接受，未来超过 5 分钟的值直接 400。哨兵心跳由 keeper 内置自动发送，不用部署者写胶水代码：配好 `sentinel.enabled=true`、真实 https `sentinel.base_url` 与 `sentinel.token_env` 指向的密钥（≥16 字符、非占位符）后，`--execute` 模式下 runtime 每 tick（fence 仍属本 keeper 时）自动 `POST /heartbeat`，其中 `dutyId` 是实际 serving 机（含 cover，不是轮班表上 down 的 duty）、`nextDutyId` 是 serving 的下一班、`platformStatus` 是 serving 机的状态；影子模式不发心跳（也不签 fence、不推入口）。

KV 无 CAS 的根本解是单写者强一致存储（如 Durable Objects）；示例用「回写前重读、版本变了放弃本 tick」把 lost-update 降为漏一轮，不冒充强一致。**生产建议直接迁 Durable Object**：状态读写、cron/alarm、唤醒互斥放进单实例串行执行，KV 只作分发缓存。

**fencing 的边界说清**：平台 API 不校验 fence token，所以它不是完整的分布式锁——它只能拦住「守规矩的旧 keeper」（执行前自查 arbiter），拦不住一个绕过 keeper 直接调平台 API 的进程。真正的单写者靠部署纪律：只有一个 keeper 实例持有平台凭据、凭据不分发到第二处、keeper 宿主用 flock/systemd 单实例防重入；fence 是第二道防线，不是唯一防线。租约（lease）同理：没有平台侧校验时，租约过期后旧持有者仍可能发出已排队的请求，靠执行前复核状态 + 幂等键兜底。

### 影子运行量化验收（「无分歧」要能数出来）

影子期每天把 keeper 的决策日志与平台真实状态对照，达标才打开 `execute()`：

| 指标 | 验收线（示例，按你的平台调） | 不达标怎么办 |
|---|---|---|
| 决策一致率（预期值班机 = 平台实际 running 的值班机） | ≥ 99%，且每一次不一致都有可解释原因（API 故障、人工干预） | 查适配器字段/状态映射，别打开执行 |
| 时钟漂移（本地预测交班时刻 vs 实际状态变化时刻） | P95 ≤ 预热窗的一半（示例 ≤ 2~3 分钟） | 放大 PAD/预热窗（见参数公式第 5 条） |
| 非预期休息机运行记录 | **0 次**（影子期休息机被摸醒 = 有探活源没清干净） | 逐个排查监控/入口/爬虫，清理后重新计时 |
| Fail-Closed 触发 | 每次 API 故障都只记录、不发令；故障恢复后走冷恢复对账 | 检查适配器是否把失败猜成了状态 |
| fence/heartbeat | 无旧 fence 被接受、无重放 heartbeat 被判新鲜 | 检查状态文件持久化与单写者 |
| 覆盖时长 | 至少覆盖 1 次完整轮班周期 × 多轮、含 1 次真实 API 抖动或人工模拟故障 | 没覆盖到就延长影子期，别赶工 |

## 先说前提（不符合就别指望它救你）


这个包不是装上就自动高可用的魔法，它只解决一个问题：**多台「闲置暂停 + 连跑冷却」的免费机器轮班时不要同时冷却**。用之前请确认：

1. **你的平台得有 API**：能查机器状态、能 resume / suspend。没有 API、只能靠访问 URL 唤醒的平台，本包的 Fail-Closed 和禁探活都无从落地。
2. **你得有地方跑 keeper**：keeper 是唯一执行者，要跑在一个相对常驻的位置（家里的小主机、另一台常开的免费实例、定时任务平台都行）。keeper 长期 down 就没人交班，哨兵只能兜底唤醒一台，替代不了调度。模拟里 keeper 挂 24 小时（叠加周期 API 故障）可用性掉到 96.610%~96.725%。所以 keeper 必须配存活监控 + 自动重启（见上文），这不是可选装饰。
3. **入口必须收敛**：对外只暴露值班入口，休息机的直达链接不要公开、不要放进任何监控/探活列表。直链一旦被爬虫持续打，休息机永远睡不着，任何调度都救不了（模拟残余场景；与 API 长时间故障叠加时会出现全冷却）。
4. **它不包含你的应用**：没有网站代码、没有数据同步、没有部署流水线。平台对接默认 init 时选 `--platform` 形状、再改每台机器的 `machines[].provider` 段即可（`platform` 段只是被覆盖的默认值），超出配置表达范围才需写适配器；应用本身的双写合并、数据库同步等问题不在本包范围——但数据层形态决定交班是否无感：独立 DB/对象存储/共享 session 是前提，本机 SQLite/内存 session 交班必丢（见数据层一节）。入口本包已含可运行实现（`examples/entry_proxy.py` 只读 keeper 推送的 serving 目标反代，外加 nginx/Caddy/Cloudflare Worker 配置生成，见入口层一节与 [docs/访客访问层.md](docs/访客访问层.md)），不是只推送一个目标就完事；但入口部署在哪里仍须由你定：固定域名/DNS/TLS、入口进程或反代的常驻位置、allowlist（`--config` 的 `machines[].base_url` 或 `--upstream`）与目标通道（`entry.target_file`/`webhook_url`）都要你配好并部署，本包不替你托管入口。
5. **可用性预期放现实**：免费档规则不是承诺，平台随时能改暂停/上限/冷却规则。模拟里 3 台 30 天极端场景可用性 99.859%、90 天长跑 99.924%，剩余不可用主要来自 API 故障期 Fail-Closed 不敢交班与单机 down 的孤机冷却——这是有意取舍与物理极限，不是 bug。需要稳定 99.9% 以上就别用免费机器扛。
6. **先影子运行**：`keeper.plan()` 先只记录不执行，与真实状态对照 1~2 周无分歧再打开执行。直接上真实机器是最快的翻车方式。

不符合上面任何一条，先解决前提，再谈轮班。

### keeper 放哪里？（先拍板这个，再写代码）

keeper 是唯一能 resume/suspend 的执行者，它自己必须相对常驻，且平台密钥只能存它所在的那一处。下表是常见选项的取舍，没有免费又完美的答案：

| 放置位置 | 优点 | 代价 / 风险 |
|---|---|---|
| **外部常驻主机**（家里小主机、另一台常开实例、VPS） | 不受轮班机器冷却影响，调度最可靠；密钥只存这一处 | 多一台要维护的机器；家里断电/断网时 keeper 一起 down（哨兵只能兜底唤醒一台） |
| **三机中的协调机** | 零新增成本，密钥不出机器组 | 协调机也要休息重置运行钟，它睡着/冷却时没人交班——必须接受「keeper 随协调机作息」的降级，或让值班机在协调机缺席时自接管（复杂度陡增）；三台全睡死时无人唤醒，只能靠哨兵 |
| **GitHub Actions 定时任务** | 免费档够用、无需常驻进程 | 定时精度差（延迟几分钟到几十分钟都有可能），交班/预热窗口要放宽；平台密钥要存进仓库 Secrets，仓库被攻破 = 机器被接管；公开仓库跑私有调度，日志与配置要格外小心 |
| **Cloudflare Worker（cron）** | 免费档 cron 精度较好、全球边缘常驻 | 平台密钥要放 Worker secret，等于把机器控制权托付给第三方平台；Worker 只能做轻量决策+API 调用，长任务/本地状态要另想办法；与哨兵同平台时故障域重叠，哨兵兜底意义打折 |
| **自己的手机** | 零成本、随身 | 手机会关机/没网/被系统杀后台，只能当临时告警接收端，**不能**当 keeper 唯一宿主 |

选定后还要定：keeper 停机超过多久算降级、降级时谁告警、密钥轮换怎么做。这三件事没定之前，不要打开 `execute()`。

## 2 台 / 3 台 / 4 台以上怎么选


| 档位 | 定位 | 取舍 |
|---|---|---|
| **2 台（最小）** | 能跑，但余量最薄 | 无协调机，轻量刷新下放值班机本地跑，靠 per-shift epoch 防交班双跑（旧值班的迟到定时器 epoch 已过期，直接拒绝）。安全窗最紧：班长 180 分钟、两侧各避让 45 分钟，重活只剩中间 90 分钟，和「每小时刷新」天然冲突——轻重任务必须拆开。单机 down 时只剩孤机，孤机撞上限冷却无人接班，是物理极限（见模拟）。 |
| **3 台（推荐）** | 值班 + 预热 + 协调/休息 | 有一台专门跑刷新、备份、协调，且始终有一台真正在休息重置运行钟。模拟里 30 天极端与爬虫残余场景均无双/全冷却（不可用 304/245 分钟）。 |
| **4 台以上（扩展）** | 服务池轮班 | 1 值班 + 1 预热 + 其余全休息（`generate_pool_rotation`）。每台休息更久、冷却风险更低，但可用性收益递减，配置、补丁、密钥分发的运维面变大。模拟中 4/5 台与 3 台的差异属于故障相位噪声量级，不要为这点数字加机器；为「一台长期 down 还有冗余」加，才是真理由。 |

## 模拟结果（节选，全文见 sim/RESULTS.md 与 sim/EXTREME_RESULTS.md）

开箱版另跑了极端全套（`python3 sim/extreme.py`）：90 天长跑
N=2/3/4/5 双/全冷却均为 0，可用性 99.851%~99.926%
（N=2 99.851%、N=3 99.924%、N=4 99.926%、N=5 99.915%）；
keeper 宕机 24 小时（第 5 天，叠加周期 API 故障，30 天）可用性
96.610%~96.725%（没人交班的物理代价，哨兵只能兜底记录/唤醒，
替代不了 keeper 存活监控）；开箱入口端到端故障注入 14 天
（KeeperRunner + 假平台，注入 API 故障 90 分钟、单机 down
12 小时、keeper 重启）可用性 99.995%（不可用 1 分钟；按
serving 机——入口目标、含 cover——是否 running 计），双冷却
分钟 0、冷却机·分钟 0、suspend 191 次、单 tick 最大唤醒数 1
（永不双唤醒）。此前同场景曾暴露降级循环（冷却机·分钟
5760、suspend 仅 104 次，旧机靠撞上限冷却下班）；serving
感知 retire suspend 修复后（新 serving 机确认 running、
handover 模式还须 app-ready，entry 切流并排空后主动 suspend
被取代旧机，serving 机永不 suspend，刚 suspend 的机器不立即
被 cover 候选重唤醒），复跑冷却机·分钟降为 0。另一面如实
说：同场景轮班 duty 非 running 9858 分钟、serving≠duty
9872 分钟——故障后 serving 相位与轮班表错开、由 cover/提前
交班机实际服务，duty 槽位常指向已 retire 的机器；这不等于
不可用，但轮班表本身不再是实际服务顺序。可用性数字不能
单独引用。详见 `sim/EXTREME_RESULTS.md`，数字是模型结果
不是 SLA。

> 本仓是开箱版（tribox-anticooldown-ready）：填配置+密钥即可跑。
> 只想要框架/原理版，见
> [tribox-anticooldown-kit](https://github.com/xuyi3258-byte/tribox-anticooldown-kit)；
> 两者同源但内容不完全相同——本仓多了完整运行入口、配置向导、
> 通用平台适配、Docker/systemd 与极端模拟（见文首）。


> **数字性质先说清**：下表是作者在自设故障模型下跑出的**模拟结果**（固定随机种子、可复现），不是任何平台的真实运行数据，更不是可用性承诺 / SLA。你的平台规则、故障率、流量形态不同，结果就会不同；引用这些数字时请连同故障模型一起引用，不要只摘可用性百分比。

固定种子集 seeds=[42, 43, 44, 45, 46]、每档每种子 30 天逐分钟模拟后汇总（可用性按总分钟计）：上限阶梯 120→240→480 分钟、冷却 60 分钟后升档，注入随机外部唤醒、单机 down 12 小时、每 7 天一次 90 分钟 API 故障（期间 keeper Fail-Closed，不做任何 resume/suspend/交班）；prewarm 显式建模（交班前 5 分钟 resume 接班机、运行钟自 prewarm 起算，被故障错过时交班 resume 有 3 分钟服务延迟）。

极端场景（无爬虫）：

| 机器数 N | 双冷却次数 | 全冷却次数 | 不可用分钟 | 可用性 | PAD 触发 |
|---|---|---|---|---|---|
| 2 | 0 | 0 | 857 | 99.603% | 1229 |
| 3 | 0 | 0 | 304 | 99.859% | 2058 |
| 4 | 0 | 0 | 252 | 99.883% | 2057 |
| 5 | 0 | 0 | 322 | 99.851% | 2057 |

残余场景（休息机直链被爬虫每 10 分钟打，单独标注）：

| 机器数 N | 双冷却次数 | 全冷却次数 | 不可用分钟 | 可用性 | PAD 触发 |
|---|---|---|---|---|---|
| 2 | 1 | 1 | 780 | 99.639% | 1062 |
| 3 | 0 | 0 | 245 | 99.887% | 1815 |
| 4 | 0 | 0 | 641 | 99.703% | 1884 |
| 5 | 0 | 0 | 343 | 99.841% | 2063 |

如实解读（与 `sim/RESULTS.md` 一致，不挑好看的说）：极端场景全档双/全冷却均为 0，剩余不可用主要来自 API 故障期 Fail-Closed 无法交班、值班机撞上限冷却后等 API 恢复、prewarm 被故障错过时交班 resume 的服务延迟。2 台可用性 99.603% 明显低于其余档（99.851%~99.883%）：单机 down 12 小时期间只剩孤机，孤机跑满上限就冷却 60 分钟无人接班，这是物理极限不是调度 bug；且 2 台安全窗最紧（班长 180 分钟、两侧各避让 45 分钟只剩中间 90 分钟）。爬虫残余下只有 2 台出现 1 次双冷却/1 次全冷却，3/4/5 台均为 0；但 4 台残余可用性（99.703%）低于 3 台（99.887%），属故障相位噪声量级——机器越多余量越大、收益递减、运维面变大，3 台仍是推荐档，不要为噪声级数字加机器。PAD 触发多是预期行为：成功避开冷却就不会升档，上限停在 120 分钟，班次长期被 PAD 压短（全局班长按最低上限算，105 分钟）；本包**不**故意触发冷却换升档，那等于主动制造不可用窗口，是否值得由使用者自己判断。

## 配置说明


`--init` 生成的 `config.json`（模板参考 `config.example.json`），用 `scheduler.load_config(path)` 加载校验（单一配置源：机器/账号/角色/时序参数只在这里声明，适配器 machine→account 映射与哨兵 MACHINES 表都从它派生，不要三处手同步；密钥仍只走 `.env`/env）。字段含义：

| 字段 | 含义 |
|---|---|
| `machines[]` | `id`（占位 `machine-a/b/c`）、`account`（所属账号的 `ACCOUNT_<LABEL>` env 前缀，如 `A`）、`role`（`service` / `coordinator`）、`base_url`（占位 `example.com`）、`provider`（**每机自己的平台对接段**：`type`/接口地址与密钥的 env 名/路径/鉴权/状态映射/超时/上限，平台对接改这里；混云时每机 `type` 可不同） |
| `platform` | 全队默认值段：只作 `machines[].provider` 缺键时的兜底，被每机 `provider` 逐键覆盖。**只改这里、每机已有同名键时静默无效**（尤其 `type`）；密钥本身不写这里，只在 `.env` 里按账号填 |
| `shift_minutes` | 名义班长（示例 180） |
| `idle_pause_minutes` | 平台闲置暂停阈值（示例 30） |
| `run_cap_minutes` | 当前连续运行上限（示例 120，升档后改大） |
| `run_cap_tiers` | 连续运行上限阶梯（示例 `[120, 240, 480]`；旧名 `cooldown_tiers` 兼容） |
| `cooldown_minutes` | 冷却时长规划值（示例 60） |
| `cooldown_tier_minutes` | 可选：升档冷却时长列表（示例 `[15, 75, 135]`），规划按最坏一档 |
| `prewarm_minutes` | 交班前预热窗（示例 5） |
| `pad_skip.pad_minutes` | 撞上限前提前交班的 PAD 余量（示例 15） |
| `pad_skip.guard_minutes` | 协调机重活离交班点的避让距离（示例 45） |
| `keeper.fail_closed` | 必须为 `true`，不要改 |
| `keeper.tick_seconds` | keeper tick 间隔秒数（示例 60，**下限 5**：配置/runtime/`--interval` 同口径，低于 5 启动报错，防高频锤平台 API） |

## 安全警告


- **密钥只存 env / secret 绑定**：配置文件、代码、仓库里永远不出现真实凭据、机器 ID、真实域名。`.gitignore` 已排除 `.env`、`config.json`、生成的 `wrangler.toml`（含真实机器 id/baseUrl）、状态目录 `.keeper-state/` 与全部 keeper 状态文件名（任意深度，非默认 `--state-dir` 放仓库里也覆盖；自定义文件名的状态/配置不在名单内，状态尽量放仓库外）、`entry-config/`、密钥、数据、日志，但它只是防线之一，提交前自己再 grep 一遍。含直链的生成文件权限收紧：`config.json`/`wrangler.toml` 生成即 0600，entry 生成配置与 `entry.target_file` 默认 0640（组读；keeper/入口异用户靠 `chown`/state 目录 setgid，不要放宽权限）。**日志含真实机器 ID 与各机状态**（tick/handover 日志与 `--once`/`--check` JSON，运维对账与监控解析靠它；不含 token 与直连 URL），按敏感文件保管（cron 日志 0600、勿整段公开贴）；**公开仓库的 GitHub Actions 日志人人可读，不要在公开仓库跑 keeper**（机器名单、状态与交班时序会全暴露），要用 Actions 用私有仓库。详见 [SECURITY.md](SECURITY.md)。
- **休息机禁探活**：包括你自己的监控系统、uptime 探测、健康检查 cron。把休息机的公开 URL 从所有探测列表里拿掉；对外只暴露值班入口，休息机直链不要公开。
- **Fail-Closed 的代价**：API 故障期间交班会推迟，值班机可能撞上限冷却、出现不可用窗口（模拟里这正是主要不可用来源）。这是用可用性换「绝不亲手制造双机对齐」。如果你把这里改成 Fail-Open，等于把本包要防的事故请回来。
- **先影子运行再执行**：`keeper.plan()` 是纯函数，先只记录不执行，对照 1~2 周无分歧再打开 `execute()`。直接上真实机器是最快的翻车方式。

## 验收清单对照（P0/P1/P2）


| 优先级 | 项 | 状态 |
|---|---|---|
| P0 | 三账号适配器 / 机器-账号映射 / 跨账号拒绝 | ✅ `examples/instabox_adapter.py`，有隔离测试 |
| P0 | 429/409/5xx 分类 | ✅ 429/5xx 有界重试（尊重 Retry-After）、409 等 4xx 立即抛错不盲重试 |
| P1 | Keeper 重启持久化 | ✅ 给 `Keeper(state_path=...)`、`FencingArbiter(state_path=...)`、`RefreshEpoch(state_path=...)` 配状态文件（原子写）；不配则状态只在内存，重启会丢——生产必须配 |
| P1 | Fencing 旧令拒绝 | ✅ 持久化令牌跨重启单调递增，旧 holder 执行被拒；哨兵拒绝旧 fence/旧 seq |
| P1 | 重复执行幂等 | ◐ 分层证据、勿混为一谈：keeper `already`/同 tick 去重见验收 B10；适配器 `Idempotency-Key` 重试复用见适配器测试；入口已发送写不重放见入口测试；**应用层写幂等键是你的应用责任，本仓无证据**。残余 at-least-once 窗口见 keeper 文档 |
| P1 | Sentinel 无密钥 | ✅ 默认 `probe_only`，只探值班机，心跳过期不探不唤醒，协调机不能被当值班/接班唤醒 |
| P2 | 影子运行 1~2 周 | ⚠️ 流程要求，代码无法替你完成 |
| P2 | 回滚 | ⚠️ 保留影子开关与上一版配置/状态文件备份；切换前先备份 keeper/fence/epoch 状态，异常先关 `execute()` 回影子模式，不要删状态文件（删了令牌会重置） |

并发说明：pending 队列、fencing、epoch、keeper 执行均有进程内锁；队列与 fencing 另有跨进程文件锁（POSIX flock）。哨兵的 KV 无 CAS，cron 与心跳并发写靠 fence/seq 取新，极端竞态下以 Fail-Closed 为准（心跳过期即不动作）。

## 已知残余 / 物理极限


这些是调度器从外部解决不了的，写明是为了不给你虚假的安全感：

- **休息机直链被持续打**：链接一旦泄露，爬虫/扫描器持续访问就能让休息机永远暂停不了、运行钟持续累积（模拟残余场景）。缓解只有不公开直链、入口收敛到值班机、必要时换链接；2 台档在此场景下出现 1 次双冷却/1 次全冷却，3 台以上模拟中为 0，但余量不是保证。
- **keeper 长期 down**：唯一执行者挂了就没人交班。哨兵只能在全机睡死时唤醒一台（`probe_only` 更是只记录、必须接告警），不能替代调度。keeper 本身要跑在相对常驻的位置，配进程守护自动重启 + 外部 dead-man 存活告警（心跳年龄超 2~3 个 tick 通知）；模拟中 keeper 挂 24 小时可用性掉到 96.610%~96.725%，这就是没人交班的物理代价。
- **共享依赖单点**：独立 DB/对象存储/session 服务挂了，所有机器一起不就绪（`/readyz` 全 503），唤醒任何休息机都修不好。跨云部署还要算 DB 延迟、出站流量与故障域：值班机活着但够不着 DB，就是不可用，入口只能降级。
- **本机状态交班必丢**：数据在本机磁盘/SQLite、session 在本机内存时，「无感交班」物理上不成立（丢数据/掉登录/分叉）。这是数据层形态问题，调度与入口层都救不了，先外置共享状态。
- **通知是 at-least-once**：事故通知可能重复发送。按事故 ID 去重，ID 不要用时间取整生成（取整会吞掉相邻的真实事故）；宁可重复通知，不可漏报后装作无事。
- **孤机极限**：只剩一台能跑时，它撞上限必然冷却，任何调度都变不出第二台。2 台档单机 down 即进入此状态（30 天极端模拟 2 台不可用 857 分钟、可用性 99.603%，主要就来自这里）。
- **平台规则会变**：免费档的暂停/上限/冷却规则不是承诺。把数字都放配置里，规则变了改配置，不要改代码里的魔法数。

## 与 tribox 目标架构的关系


tribox 是这套原理的目标架构形态：三机分工（值班 / 协调 / 休息）+ 控制面收敛到单一宿主 + 影子对照验证后再迁移。本包是它的**通用化抽取**：把与具体平台、具体业务无关的调度核心、Fail-Closed keeper、外部哨兵和极端模拟单独拿出来，机器数从 2 台到服务池都适用。落地顺序建议与 tribox 的门槛一致：先定控制面宿主与密钥存放，再把每台机器的 `provider` 段按平台文档核实并 `--check` 只读验证（不要留占位符；`platform` 段只是被覆盖的默认值），然后影子对照 1~2 周，分歧归零后按「调度 → 部署队列 → 数据同步 → 通知」逐项迁移并保留回滚。**不要推倒重来、不要跳过影子对照直接切换。**

## 目录


```
config.example.json   配置占位示例
src/scheduler.py      调度核心: 轮班/相位/eff duty/may_touch/fencing/pending 队列
src/keeper.py         Fail-Closed keeper + heartbeat 防假活
src/runtime.py        开箱运行层: 轮班时钟/tick 循环/交班状态机/心跳与入口推送 (影子模式只读)
src/provider_registry.py  每机 provider 注册表: 跨云各机独立类型/凭据 env 名/状态映射/就绪探针
src/patrol.py         巡检/告警判定小件: 配置完整性/pending 对账/多签名告警去重/唤醒宽限/观测计数/stale 枚举 (纯函数, 未接入 keeper tick 与哨兵)
examples/instabox_adapter.py  InstaBox 形状适配器示例 (env 配置, 部署前按平台文档核对)
examples/generic_http_adapter.py  通用 HTTP 平台适配器: 配置驱动, 密钥只走 env
sentinel/worker.js    外部哨兵通用版 (Cloudflare Workers 风格, 唤醒版/仅探活版二选一)
sim/sim_n.py          N=2/3/4/5 极端模拟 (种子固定可复现)
sim/extreme.py        极端全套: 90 天长跑/keeper 宕机/端到端故障注入 (结果 sim/EXTREME_RESULTS.md)
sim/RESULTS.md        模拟结果表与解读
tests/                单元测试 (python -m unittest discover -s tests)
docs/deployment.md    部署清单: keeper 放置/入口层/影子验收/冷恢复
docs/使用指引.md      通俗版指引: 适合谁/一步步部署/红线/故障排查/FAQ
docs/访客访问层.md    访客入口规矩: 只落值班机/无感交班时序与极限/禁探活休息机
docs/验收场景.md      验收场景清单: 已测范围/人工项/物理极限
docs/production-lessons.md  生产教训: 真实三机审计与巡检修复通用教训 (脱敏; 第 12-17 条对应 src/patrol.py 小件, 跨周期验收状态如实标注)
examples/keeper_main.py  开箱入口: --init / --check / 影子主循环·--once / --execute
examples/entry_proxy.py  访客入口反代: 只读 duty 目标、禁探活休息机; python3 examples/entry_proxy.py --init <目录> 生成 nginx/Caddy/Worker 配置 (docs/访客访问层.md)
examples/health_server.py  业务健康示例: /healthz 存活 vs /readyz 就绪 (进程/DB/依赖/版本, 回调或 env 文件可配)
examples/deploy/      Docker / systemd / cron 常驻模板 + 哨兵一键部署脚本 (默认 probe_only)
CHANGELOG.md / SECURITY.md / README.en.md  变更记录 / 安全说明 / 英文版
```

## License


MIT，见 [LICENSE](LICENSE)。
