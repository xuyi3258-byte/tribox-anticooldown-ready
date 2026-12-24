# Changelog

本项目直接接管线上机器的启停，请不要盲目跟 `main` 最新提交：用 tag 版本，
升级前看本文件里标注的破坏性变更（调度算法 / 配置字段变化会明确写出）。

## Unreleased

- 巡检修复经验回补（脱敏，只回补已证实的通用经验）：
  `docs/production-lessons.md` 新增第 12–17 条——配置完整性
  校验（节点清单与 receiver 表对账、缺一台持续 degraded、
  各查各的、校验不探机器）、pending 对账清账（补推前比对
  对方 `generatedAt` epoch、对方大于等于欠账清账不重发、
  解析失败不清账、只在交班窗/对方为有效值班机时读对方
  status）、告警多签名去重（每签名独立 `last_notified`、
  只在明确健康时清零、未检查/休眠/不可达保留不重复通知、
  告警带详情）、刚唤醒 unreachable 宽限（示例 3 分钟内
  只记日志、超宽限或连续两轮才告警并带持续时长、与哨兵
  冷启动容忍分层）、观测计数（`status_fetch_failed`/
  `pad_probe_failed`/`eff_unconfirmed` 窗内计数、只观测
  不改接管逻辑）、状态枚举 stale 变体（`collision-stale`
  不压缩成实时 `collision`、映射附 stale 标记、未知枚举
  整包拒收）。新增 `src/patrol.py` 纯函数小件承载上述判定
  （`config_completeness`、`may_probe_peer_status`、
  `pending_reconcile_decision`、`AlertDeduper`、
  `unreachable_alert_decision`、`ObservationCounters`、
  `normalize_status`、`parse_status_payload`）与
  `tests/test_patrol.py` 41 项测试。**未实现事项写清**：
  `patrol.py` 未接入 keeper tick/哨兵、不发请求不送告警
  不持久化，`load_config` 无 receiver 表字段，runtime 不
  产生观测计数，已知枚举集合由接入方提供——不接线就不
  改变运行行为。来源系统验证状态如实标注：本地测试与
  模拟已过、单机部署后 `configDegraded` 转假、告警去重
  `notify` 真转假实测；**交班/唤醒跨周期验收尚未完成**，
  不宣称已验收。README 目录补 `src/patrol.py`。全量回归：
  Python 890 项 OK（skipped=1，含新增 41 项）、sentinel
  44/44、`sim/sim_n.py` 与 `sim/extreme.py` 均 exit 0 且
  结果文件哈希未变。无调度行为变更。

- 生产通用改进脱敏同步：新增 `docs/production-lessons.md`
  （来自真实三机生产审计第 5–9 轮的通用教训，已脱敏、
  架构不同处只给原则不给代码）：fence 上限覆盖签发方
  真实量级+夹具真实量级、manual 维护保护来源/TTL/
  逐角色过期/空数组不覆盖、invalid/jump/epoch 受控
  接纳 pending 确认、capture 备份标记原子+sha 清单、
  受控同步删除 symlink 父段 realpath+源缺失不删、
  回滚 re-gate/wait 不累计 bypass/manual 永不
  bypass/双 pending 只处理最旧、verify 分
  TRANSIENT 重试不计次 vs CONFIRMED 才回滚+exec
  信封拆包+空格文件名分隔、manifest epoch 数值
  比较/坏行隔离/重复行取 max、密钥轮换锁+哈希
  复查、告警去重键按事故不按时间取整、统一入口
  原则（单公开地址/休息直链不公开/入口不摸休息机
  单飞负缓存/ready 门控/静态 stale 限静态/客户端
  切备用防循环）。代码小改：`rotation_feasibility`
  新增 handover 须小于 shift 一条（此前
  `handover_minutes >= shift_minutes` 仍报 feasible，
  现记入 problems；**行为变更**：交班时长不小于
  一个班长的参数组合现在判不可行）。README 顶部
  与目录加生产教训链接。补跑测试确认：Python 849 项
  OK（skipped=1）、sentinel 44/44、模拟 exit 0。

- Gemini 审计轮（基于截断上传，逐条核实后修真问题）：fence
  resync CAS+耗尽告警、PendingQueue 损坏隔离告警+.corrupt
  只留 5、executed_ticks 容量 1000→16384、未来时间戳拒收
  不钳制、handover 硬超时+回滚锚定 last_confirmed_healthy、
  entry floor-reset 协议明示、凭证目的地 IP 字面量私网/
  元数据拒绝（entry 上游保留 RFC1918）、URL 查重规范化、
  not_ready/候选 flap 锚定、p95 线性插值、影子零写入
  回归、http 看门狗 socket 关闭+worker 上限、may_touch
  状态年龄 TTL、RefreshEpoch 祖先 fsync、队列条数上限。
  假/不适用项（双重编码一层解码契约、mkstemp 权限窗口、
  _OversizedQueueInt 下游）已核实不改。Python 849 项 OK
  （skipped=1）、sentinel 44/44。行为变更均为 fail-closed：
  未来 >300s 时间戳、私网凭证 URL、队列 >10000 条以前
  放行现在拒绝。

- tick 超时/日志口径/env 冲突/生成文件权限/entry 内存预算/
  deployment Docker 口径/health reserve 释放时序七项必修：
  ① **cron/systemd 单 tick 超时 110/120 秒放大到 300 秒**——
  此前最坏 tick（串行逐台 `get_state` + resume/suspend +
  ready 探针，各至多 `provider.api_timeout_seconds` 上限
  30 秒，另加心跳/entry webhook 各 10 秒）在
  `api_timeout=30`、N=5 时约 260 秒，会被模板超时中途
  杀掉（resume 已发、suspend/entry 未发）。现两模板均
  300 秒并注明换算 `最坏 ≈ (N + 约 3) ×
  max(api_timeout_seconds) + 20 秒`
  （`keeper.api_timeout_seconds` 只是默认值），N 或
  api_timeout 更大按公式同步调大；长 tick 期间触发被
  `flock -n` 跳过、PAD 吸收。② **SECURITY 日志口径改与
  代码一致**——此前 SECURITY 声称日志不打印真实机器 ID，
  实际 tick/handover 日志与 `--once`/`--check` JSON 都带
  真实 ID 与状态（运维对账/监控解析靠它）。现明说：不
  打印 token 与直连 URL、**会打印真实机器 ID**、日志按
  config 同级敏感文件保管（cron 日志 0600、勿整段公开
  贴），并警告**公开仓库 GitHub Actions 日志人人可读、
  不要在公开仓库跑 keeper**（机器名单/状态/交班时序全
  暴露，靠 Secret 打码也不够）。③ **宿主 env 与 `.env`
  同名不同值不静默**——此前宿主变量悄悄压过 `.env`，
  轮换后的文件密钥/holder 可能从没生效。现 holder/密钥/
  API base/机器 ID 映射冲突启动报错（只点名不打值、
  整文件不应用，删掉一边定义、占位行也算），其他名字
  醒目警告后宿主胜出，同值静默；优先级写进
  SECURITY/deployment/README。**行为变更**：宿主与
  `.env` 有敏感同名冲突的部署升级前先删一边。④
  **含直链生成文件权限收紧 + 状态文件名任意深度忽略**
  ——`--init` 的 `config.json`（填后含真实 ID/直链）与
  `--generate-sentinel` 的 `wrangler.toml` 生成即 0600
  （原 0644），entry 生成配置与 `entry.target_file`
  默认 0640（原 0644，显式 world 可读模式每 tick 警告），
  生成输出与模板给出 `chown`/state 目录 setgid 指引
  （entry 目标每 tick 原子重写，一次性 chgrp 不持久）；
  `.gitignore`/`.dockerignore` 补齐全部 keeper 状态
  文件名（`fence.json`/`handover-state.json` 等 11 个，
  裸名任意深度，非默认 `--state-dir` 放仓库里也覆盖）
  与临时/备份文件，并警告自定义文件名的状态/配置不在
  名单内、状态尽量放仓库外。**行为变更**：异用户读
  config/entry 目标的部署升级前改属主/组。⑤ **entry
  全局在途 body 字节预算**——此前缓冲内存只界到
  `max_concurrent × max_body`（默认 64 × 16 MiB =
  1 GiB + 副本），并发大上传可打爆小内存入口。现
  `--max-inflight-body-bytes`（默认 64 MiB，库参数
  `max_inflight_body_bytes`）给全部连接在途 body 之和
  封顶：声明长度读前（发 100 前）预留、chunked 逐块
  预留，超限回 `503` + `Retry-After: 5` 不联系上游
  （与超单请求 cap 的 413 区分），上游交换返回后、
  响应交付前释放；访客访问层文档给出内存公式
  （`2~3 × 预算 + 连接数 × (head cap + 128 KiB) +
  缓存上限`，默认约 256 MiB 预留口径）。⑥
  **deployment.md Docker 密钥口径对齐**——此前写
  「`.env` 以 secret/env 注入」，与模板实际（只读挂载
  文件、keeper `--env-file` 解析、不用 compose
  `env_file:`/`docker --env-file`）矛盾。现写明挂载
  路径、单一解析口径、不用 `environment:` 明文、
  `chown -R 10001:10001 data`，并有守卫测试防回退。
  ⑦ **health reserve 槽释放时序（flaky 约 15%）**——
  reserve 探活带 Expect+未发 body 时，FIN 到达客户端
  后服务端线程还没释放保留槽，紧接着的探活被误 shed
  503。现 entry 与 health_server 同修：health 短路/
  保留槽拒绝改 `MSG_PEEK` 判断 drain（未读字节已在
  内核才 drain、声明未发不 pin 槽）、响应发出后
  **FIN 前释放保留槽**、入场侧保留槽忙时有界等待
  1 秒（有界 admission 线程、不堵 accept 循环）而非
  立即 shed/关闭。回归新增：模板超时/公式与
  SECURITY/deployment 口径守卫、状态文件名任意深度
  忽略表、env 冲突表（敏感报错不打值/非敏感警告/
  同值静默）、生成文件权限表（config/wrangler 0600、
  entry 配置/target 0640）、entry 预算表（声明超限
  503 无 100 无上游、并发共享与释放、chunked 中途
  503、参数/CLI 校验）、health reserve 镜像测试；
  `test_health_reserve_body_does_not_pin_slot` 循环
  加强到 5 探活并连跑 30 次全过；全量回归 Python
  770 项（跳过 1）+ sentinel Node 44 项全过。
- fleet/handover 上限/ready 跨机/路径别名/holder 默认/模板
  解析口径五组必修：① **fleet/handover 数值统一上限 +
  feasibility 非有限判 infeasible**——此前 shift/run_cap/
  cooldown/prewarm/pad/tiers 与 handover drain/entry/
  fault-exclude/startup-margin 无上限（handover 在
  `load_config` 甚至不校验），`1e308` shift 使
  `(N-1)*eff` 溢出 inf、feasibility 把无限休息窗报
  feasible，巨型 drain/fault-exclude 静默禁用 suspend/
  cover，巨型 machine_count 直接 `OverflowError`。现分钟类
  一律 ≤100000（与 provider 每机 cap 同口径）、handover
  drain ≤86400 秒、entry/startup ≤3600 秒、tick
  [5,3600]、api_timeout ≤30、anchor ≤2100 年、
  max_consecutive_failures ≤100000，`load_config`/
  `rotation_feasibility`/`eff_duty_minutes`/`KeeperRunner`
  同口径拒绝，派生 eff/休息窗非有限一律判 infeasible。
  **行为变更**：超上限的巨值配置现在启动即拒。②
  **ready_url 跨机去重 + 指向他机报错 +
  `platform.ready_url` 拒绝**——此前全队继承同一
  `platform.ready_url`、两机共用同一就绪端点、或 a 机
  `ready_url` 指向 b 机 `base_url` 之下都放行：探 a 等于
  唤醒 b 并拿 b 的就绪冒充 a。现 `platform.ready_url`
  非空一律拒（继承即全队探一台、全覆盖即死配置），
  逐机 `ready_url` 规范形跨机去重、指向他机 base 前缀
  （最长前缀判定，路径路由同 host 不误杀）报错，有效
  端点（`ready_url` 或 `base_url + ready_path`）在
  `specs_from_config`/`ProviderRegistry` 同判。
  **行为变更**：用了 `platform.ready_url` 或共用/错指
  就绪端点的配置升级前改逐机端点。③ **运行时路径两两
  别名拒绝**——此前 `entry.target_file` 可指向
  config.json/.env/fence.json，首次 entry 推送就覆写
  配置/密钥/fence；config 与 env 同文件也照常启动。现
  config/env/entry target（及生成哨兵输出）两两之间、
  与 state 目录及其 keeper 状态文件之间，同 realpath
  （`./`/`..`/符号链接父目录）或同 inode（硬链接）一律
  拒绝启动（main 加载 env 前先判 config/env/state，
  preflight 判全，runtime 构造判 target vs state）；
  target/config 住在 state 目录内用自己的名字
  （entry.json/config.json）仍合法。④ **KeeperRunner
  holder 默认 `None` + execute 非 bool 报错**——此前
  `holder_id` 默认 `"keeper-main"`，手搭 runner 忘传
  holder 就全队共用一个 fence 身份互认 token；
  `execute="false"` 还被真值判定成真执行。现默认
  `None`（显式参数或 `keeper.holder_id` 才算显式），
  无显式 holder 的 execute 直接拒绝（shadow 仍可构造），
  `execute` 非 bool 一律 `ValueError`。**行为变更**：
  靠默认 holder 跑 execute 的手搭代码升级前显式传唯一
  holder。⑤ **systemd/Docker 模板改走 keeper
  `--env-file`**——此前 systemd `EnvironmentFile=` 与
  Docker/compose `env_file` 用各自引号/注释规则解析
  同一 `.env`，与 keeper 解析器读出两个密钥值。现三套
  模板（systemd/Docker/compose，cron 本就如此）统一把
  `.env` 交 keeper `--env-file` 解析（Docker 改只读
  挂载到 `/run/secrets/keeper.env`），模板内声明单一
  解析口径并有同步回归守卫。**行为变更**：Docker
  部署改挂载 `.env` 文件而非 `--env-file` 注入，
  systemd 单元去掉 `EnvironmentFile=` 行。回归新增：
  fleet/handover 巨值表与边界、feasibility 溢出表、
  platform/共用/错指 ready_url 表（含路径路由）、
  路径别名表（realpath/硬链接/state 文件/合法布局）、
  holder 默认/execute 非 bool 表、模板解析口径守卫；
  全量回归 Python 755 项（跳过 1）+ sentinel Node 44
  项全过。
- argparse 缩写/.env 引号注释/tick 下限三项必修：① **三处
  `ArgumentParser` 全部 `allow_abbrev=False`**
  （keeper/health/entry）——此前 argparse 前缀匹配静默接受
  `--exec`（→`--execute` 真启停）、`--force-`
  （→`--force-env` 销毁已填 `.env` 密钥）、`--dev`
  （→`--dev-allow-empty-allowlist` 信任无 allowlist 目标）；
  现危险开关必须写全，缩写一律退出码 2。② **`.env` 引号值
  + 行尾注释正确解析、畸形引号硬报错**——此前
  `KEY="secret" # comment` 把引号一起当值（密钥带引号静默
  失效），未闭合/错配引号也照单全收。现引号值可带行尾
  `# 注释`（引号内 `#` 是数据、双引号转义照旧单遍）；
  以引号开头却未闭合、错配、或闭合后跟垃圾（只许空白/
  注释）一律 `ValueError`、main 退出码 2，报错只带
  路径/行号/键名**不回显值**，整文件解析完才应用（报错时
  一个键都不进 `os.environ`）。**行为变更**：带畸形引号的
  `.env` 现在启动即拒，升级前修好引号。③
  **`keeper.tick_seconds` 下限 5 秒全口径统一**——此前只有
  `--interval` 有 5 秒下限，配置 `tick_seconds: 1` 与
  runtime 直搭都放行（每 tick 全队 `get_state` 高频锤平台
  API）。现 `load_config`（`>= 5`）、`KeeperRunner`
  （`[5, 3600]`）、keeper 配置回退与 `run(interval_seconds=)`
  （`[5, 86400]`）同口径，4.999 拒、恰好 5 放行。
  **行为变更**：`tick_seconds < 5` 的配置升级前改到 ≥5。
  回归新增：三入口缩写拒绝表（`--exec`/`--force-`/`--dev`
  等）、引号+注释/引号内 `#`/转义表、畸形引号表（不回显、
  不应用、退出 2）、tick 配置/runtime/`run` 5 秒边界；
  全量回归 Python 741 项（跳过 1）+ sentinel Node 44 项全过。
- POST 总时限/状态有界读/holder/.env 四项必修：① **runtime
  `_http_post_json` 总时限 watchdog + 不走环境代理**——此前
  只有 per-recv socket timeout 10 秒，慢滴响应头/体（每字节
  重置超时）能无限钉死 keeper tick，且默认 opener 读环境
  `http_proxy`/`https_proxy`，哨兵/entry 的 bearer token 可能
  被路由进代理。现 10 秒为**总时限**：整调用进 daemon
  watchdog 线程只 join 到 deadline、body 分块读并把 socket
  超时缩到剩余、到期 best-effort shutdown 响应 socket、
  超时抛 `TimeoutError`（心跳/entry 调用方照旧跳过本 tick/
  下 tick 重试，迟到状态不报成功），与 ready probe/适配器
  同口径；opener 固定 `ProxyHandler({})`。**行为变更**：
  靠环境代理才能达哨兵/entry 的部署将直连失败，升级前改
  直连可达地址。② **状态文件共享有界普通文件读**——此前
  epoch/fence/keeper 账本与 runtime 全部状态（duty/entry/
  entry-at/cover/handover/node-health/启动样本/计数器/
  pending intent）都是无界 `read_text`：FIFO 挂死 tick、
  巨文件无界缓冲。现 scheduler 一份共享实现（config 同源）：
  `O_NONBLOCK` + `fstat` 普通文件判定 + 上限（普通状态
  1 MiB，`MAX_STATE_FILE_BYTES`；**PendingQueue 64 MiB 宽
  上限** `PENDING_QUEUE_MAX_FILE_BYTES`，容纳 100 个 done +
  未截断 pending 的合法大 payload 队列）+ cap+1 截读防
  读中增长；非普通/超限抛 `_BoundedStateReadError`
  （ValueError）进各加载器既有 **corrupt** 处理（execute
  Fail-Closed、shadow 警告保内存、队列隔离重启、entry-state
  记 present 重推），缺失/权限等真 IO 错误仍 OSError 分开
  判定（队列权限错误不隔离）。**行为变更**：超 1 MiB 的
  状态文件（队列超 64 MiB）现在按 corrupt 拒绝，升级前
  检查状态目录无异常膨胀文件。③ **holder-id 占位子串判定
  + 非显式拒绝 execute + runtime 防御**——此前 env 只查
  大写 `CHANGE-ME` 子串且命中静默回退 hostname、flag/config
  占位不查、hostname 派生 holder 在 `--execute` 只警告：
  两台 keeper 留在模板 holder 上共用 fence 身份互认 token。
  现 flag/env/config 最高优先级值按密钥同口径子串判定
  （`keeper-main-CHANGE-ME`/`keeper-change-me-1`/
  `placeholder-*`/`your-*`/`example-*`/`todo-*` 等，任意
  大小写），占位不算显式且不静默回退低优先级来源；
  非显式（占位或 hostname 派生）holder 在 preflight
  `--execute` 直接报错、shadow/`--check` 警告；
  `KeeperRunner(execute=True)` 构造时对占位 holder 同样
  拒绝（手搭 runner 防御，shadow 放行）。**行为变更**：
  靠 hostname 回退或模板 holder 跑 `--execute` 的部署升级
  前必须显式设唯一 `--holder-id`/`KEEPER_HOLDER_ID`/
  `keeper.holder_id`。④ **`.env` 重复键报错 + 双引号转义
  单遍扫描**——此前重复键 first-wins 静默（改了第二行不
  生效还不自知），双引号 `replace` 链重读自身输出
  （文件里 `a\\nb` 字面反斜杠+n 被改成反斜杠+换行）。
  现重复键 `ValueError`、main 退出码 2，报错只带键名与
  行号不带值，整文件解析完才写入 `os.environ`（报错时
  一个键都不应用；真实环境已有该键也照样报错）；双引号
  `\n`/`\"`/`\\` 左到右单遍消费，未知转义原样保留。
  **行为变更**：带重复键的 `.env` 现在启动即拒，升级前
  删掉重复行。回归新增：慢滴头/体总时限、代理 handler
  为空、FIFO/超限状态 corrupt 路由、队列宽上限合法大文件
  与权限不隔离、holder 占位表/非显式 execute 拒绝、
  `.env` 重复/转义表；全量回归 Python 734 项（跳过 1）+
  sentinel Node 44 项全过。
- ready_path/webhook/Location/pcfg/库入口数值/密钥花括号六组必修：
  ① **ready_path 纯斜杠拒绝**——`//`/`///`/`/readyz//` 此前被
  `rstrip("/")` 吞掉空段而放行，现 registry spec 构建一律拒
  （`/` 与 `/readyz/` 仍合法）。② **HTTPS:// webhook 发送端
  大小写不敏感**——校验层接受、`load_config` 保留拼写的
  `HTTPS://host/hook` 此前被 runtime 发送端小写
  `startswith("https://")` 拒发，现 scheme 规范化小写后发送
  同一 URL（heartbeat 同口径）。③ **core Location 反斜杠失效
  对齐 Worker**——相对/authority 拼写（`\host\app.css`、
  `/\host/app.css`、`https:\\host\app.css`、`..\app.css`、
  `a\b.css`）在解析前把 `?`/`#` 前的反斜杠折 `/`，与生成
  Worker 的 WHATWG `new URL` 同一解析（`/\app.css` 按
  authority `app.css` 跨 host 处理）；**query/fragment 里
  反斜杠是数据不折**。④ **pcfg `allowed_machine_ids` 声明
  校验**——声明不再被过滤静默替换成派生 allowlist：须为非空
  无重复的 service 机器 id 列表、只含 fleet 内机器、且包含
  本 client 派生服务的每台（platform fleet 声明对 per-machine
  client 合法、收窄不放宽；legacy 派生==fleet 即精确一致；
  instabox client 同判）；裸字符串/重复/未知 id/不可哈希
  条目/`null` 一律启动报错。**行为变更**：此前被忽略的矛盾
  声明现在报错，升级前修正或删除。⑤ **库入口数值巨值上限
  （溢出安全）**——`EntryProxy`（retries 0..10、retry_delay
  [0,60]、static/stale 0..30 天、cache 条目/单条/总量
  100k/64MiB/256MiB、trial (0,3600]）、`TargetStore.max_age`
  (0,30 天]、`wait_until_ready`（ready/app (0,3600]、poll
  (0,60]，含手搭 spec）、`http_ready_probe` api timeout
  (0,30]、health（秒数校验改范围判定、`max_concurrent`/
  `liveness_reserve` ≤10000）、instabox timeout/attempts
  clamp 改比较判定；同口径补 entry `make_handler`
  max_body ≤1GiB、min-rate ≤1e12 与连接槽 ≤10000，CLI 共用
  常量。`1e308`/`10**400`/nan/inf/bool 一律干净
  `ValueError`（instabox 巨值按文档 clamp 到 30/3），不
  `OverflowError`、不静默钉死。**行为变更**：超上限的库
  入口数值现在构造即拒。⑥ **密钥花括号全层一致**——
  `{key}`/`{{key}}`/`${KEY}`/`<key>` 及半包裹拼写（首
  `{`、尾 `}`/`>`）在 provider_registry/runtime/
  keeper_main/两适配器/哨兵同一判定为占位密钥（此前只有
  适配器判尾 `}`/`>`、单 `{` 全层不判）；密钥内部花括号
  不误杀。差分语料（占位密钥/ready_path）与各入口巨值/
  Location/pcfg/webhook 回归同步新增；全量回归 Python
  720 项（跳过 1）+ sentinel Node 44 项全过。
- **`allow_insecure_localhost` 经 keeper 可达**——generic
  适配器文档化的本地测试键（默认 false，只许 loopback
  host 的 `http://`，绝不用于真实平台）此前在
  `load_config` 白名单内、适配器构造也接受，却被
  keeper 预检 `validate_specs` 的 https-only API base
  校验一律拒绝，registry 与 legacy platform-only 两条
  路径都走不通。现预检与构造同口径：generic_http 机器
  `allow_insecure_localhost=true` 时 API base（env 或字面
  `provider.base_url`）可为 http loopback
  （`localhost`/`127.0.0.1`/`[::1]`，含 platform 默认值
  继承、每机 false 覆盖 platform true），其余 URL 规则
  （占位主机、query、userinfo、端口 0、重解释 IP 等）
  照常拒绝；未开该键、非 loopback http、instabox 机器
  （适配器硬编码 https-only，`load_config` 本就拒该键）
  仍 https-only。非 bool 的该键值（如 `"true"`/`1`）改
  为预检直接报错，不再预检放行、构造才拒。**行为
  变更**仅限此前被误拒的本地测试配置，真实平台配置
  不受影响。新增回归测试覆盖 loopback 放行表、拒绝表、
  platform 继承/覆盖、字面 base 与 keeper 两条构建路径
  端到端。
- 占位口径全层对齐两项必修：① **占位主机判定全层对齐
  scheduler/哨兵**（`example.com/org/net` 及子域、
  `.example`/`.invalid`/`.test`/`.localhost` 后缀、
  `placeholder`/`replace-me` 主机内任意位置、`your-`/
  `your_` 前缀）——此前 provider_registry 漏
  `.localhost` 与 `placeholder`/`replace-me`/`your-*`
  主机、runtime 只认 `example.*`、两适配器漏
  `placeholder`/`replace-me` 子串主机、keeper_main 只认
  `example.*`/`replace-me`，同一占位主机一层放行一层
  拒绝。现 provider_registry/runtime（直接委托
  scheduler 校验）/两适配器/keeper_main（委托
  provider_registry）/哨兵同一判定，URL 上下文只判
  host（路径段与非前缀拼写不误杀）。**适配器主机校验
  补齐**：重解释 IP（`999.1.1.1`/`0177.0.0.1`/
  `0x7f.1`/`127.1`/`2130706433`/`a.b.c.123`）、空端口
  （`https://host:/`）、IPv6 zone id
  （`[fe80::1%25eth0]`）、label 1–63/总长 ≤253、路径
  字符集与 512 上限，与 load_config/哨兵同严格；
  `runtime._valid_https_url` 同严格（query/fragment/
  空 userinfo/端口 0/百分号 host/填充空白一律拒，不再
  strip 放行）。**`ready_url` 格式+占位校验**：
  `load_config`（机器与 platform 默认值，格式恒判、
  占位仅 `allow_placeholders` 豁免）、registry spec
  构建、handover 就绪检查与探针本身（手搭 spec 也不
  探占位/畸形 URL，http 仅 loopback 例外保留）同口径；
  `ready_path` 同步拒 `//`/点段/query 拼接。
  **行为变更**：此前能加载的占位/畸形 `ready_url`
  （含带 query 的就绪端点）、占位主机 API base、
  重解释 IP/空端口/zone/超长 label 的适配器 base，
  现在启动/构建即拒，升级前换真实地址。② **密钥占位
  加后缀绕过封堵**——`placeholder`/`replace-me`/
  `replace_me`/`changeme`/`change-me`/`your-`/`your_`/
  `example` 改**子串判定**（`placeholder-123…`、
  `changeme123…`、`xx-your-key-…` 不再靠凑够长度冒充
  真密钥），短词 `todo`/`xxx` 粘连前缀、其余模板词
  exact 或分隔符后缀，全层同口径（provider_registry/
  runtime/keeper_main/两适配器/哨兵）；仅含 `xxx`/
  `replace` 的真密钥不误杀。哨兵新增
  `sentinel_token_placeholder` /
  `provider_credential_placeholder[_for_account_*]`
  configError，占位凭据绝不发出。差分语料回归新增
  `tests/test_placeholder_alignment.py`（占位主机/格式/
  密钥/ready_url 四表逐层断言，含哨兵 Worker Node
  差分；入口层格式-only 加入格式表）；全量回归
  Python 714 项（跳过 1）+ sentinel Node 44 项全过。
- 生成清理/反斜杠/时限/pcfg 四项必修：① **备份清理部分成功
  不冒充回滚**（keeper 与入口两生成器同口径）——整组提交后
  清理备份只成功一部分、随后失败时，此前「备份已删」与
  「原本不存在」同为 `backup=None`，回滚会把已覆盖文件的
  **新内容删掉**冒充已回滚（原文件已随备份删除、只剩新
  内容一份）。现按原本是否存在区分：原本不存在的新建文件
  照常删除回滚；备份仍在的照常恢复；备份已被清理的**保留
  新内容**并在报错里列入 NOT rolled back（注明备份已在清理
  中删除、无法回滚）。两生成器各加混合场景测试（新建/
  已清理/仍有备份三类同组）。② **core `_normalize_uri`
  字面反斜杠折 `/`（仅路径）**——此前 `/a\b.css` 与
  `/a/b.css` 不同键，同源 `Location`/`Content-Location` 用
  反斜杠拼写命名被写资源时失效落空、写前副本可能 stale
  供出（生成的 Worker 经 URL 解析早已折叠，core 与之对齐）。
  重复/混合 `\\`、`\/`、`/\` 折叠如 `//` 且结果幂等；
  **`%5C` 保留原拼写**（与字面斜杠不同键），query 里反斜杠
  是数据原样保留。**行为变更**仅限这类 Location 失效拼写
  的归一结果；访客目标带反斜杠仍 400、访客键控不变，无需
  重新生成 Worker。③ **deadline/timeout 巨值上限（CLI+库
  入口同口径）**——`--upstream-connect-timeout`/
  `--header-deadline` (0, 3600]、`--upstream-read-timeout`/
  `--body-deadline`/`--response-deadline` (0, 86400]、
  `--body-grace`/`--response-grace` [0, 86400]，并入入口
  CLI 统一数值表（退出码 2）；库入口 `http_transport`/
  `make_handler`（含 `create_entry_server`）共用同一
  `MAX_*` 常量。**行为变更**：`1e308` 等此前能启动、把连接
  槽钉死到近乎永久（或溢出 socket 算术）的巨值现在启动即
  拒；bool/nan/inf/400 位整数一律干净 `ValueError`，不
  `OverflowError`。④ **legacy/registry pcfg 共用过滤归一**
  ——两条 generic_http 构建路径共用 `_generic_pcfg`：common/
  spec 键（`ready_*`/`run_cap_minutes`/`cooldown_minutes`/
  `api_timeout_seconds` 等）一律过滤后只回填单一来源的解析
  值，此前 legacy 路径把 common 键原样喂给适配器、白名单
  内的合法配置反而报 unknown key；timeout 单一来源
  （`api_timeout_seconds` > `timeout_seconds` > `timeout` >
  `keeper.api_timeout_seconds` > 10，适配器只见
  `timeout_seconds`，不再被残留的 `timeout` 抢先），凭据
  env 单一拼写（`api_key_env` > `auth_env` > `secret_env`，
  残留别名不再与解析值冲突报错），空 `auth_header` 省略走
  适配器默认（不再残留成非法空头）、`auth_prefix=None`
  省略走按头默认；真未知键仍透传适配器 fail-closed。
  **行为变更**：legacy 无凭据 env 时默认名与
  `validate_specs` 对齐为 `PLATFORM_API_KEY`（原适配器独立
  默认 `PROVIDER_API_KEY`），API base env（默认
  `PLATFORM_API_BASE`）优先于字面 `base_url`，与 registry
  路径一致。测试：legacy/registry 同组 common 键+timeout/
  auth 别名全拼写断言适配器实际值与 spec 一致。全量回归：
  Python 714 项（跳过 1）+ sentinel Node 44 项全过。

- 生成/入口/配置六项必修（4+2）：① **生成 commit 失败回滚**——
  keeper `--init`/`--generate-sentinel` 与入口 `--init` 的生成
  文件集：预检加**别名判定**（realpath 同文件——`./`/`..`/父目录
  符号链接拼写——与 hardlink 同 inode 一律整组拒绝；`--init` 的
  `--config`/`--env-file` 别名同一文件也拒，kept 的 .env 不被
  `--force` 写 config 时顺手覆盖）；force 覆盖前先给每个已存在
  目标做 **hardlink 备份**（同 inode，内容/权限/属主原样），
  原不存在的目标一律 `link` 提交（竞态出现的文件绝不覆盖，
  force 也不例外），覆盖前复核 inode（预检后被换掉的文件不
  误覆盖）；commit 中途失败**逆序回滚已写文件**（覆盖的从备份
  恢复、新建的删除、回滚前核对仍是自己写的那份），备份只在
  整组提交成功后删除（清理失败同样回滚，不留第二份 .env
  密钥副本）；回滚不了的在报错里**列清单**（已回滚哪些、未
  回滚哪些、原文件保留在哪个备份路径待手工恢复），绝不静默
  留半套。残余：force 覆盖他人属主文件需 hardlink 权限，
  无权限时生成在 commit 前干净失败、不动任何目标。
  ② **入口 CLI 数值统一校验**——`--port` 1..65535、
  `--max-age` 有限 (0, 30 天]、`--retries` 0..10、
  `--stale-if-error` 0..30 天、`--trial-interval` 有限
  (0, 3600]，一张表在所有模式先判、`ap.error` 退出码 2。
  **行为变更**：`--max-age inf`/`--trial-interval 0|inf`/
  `--retries` 超 10/负 stale 等此前静默失效或 traceback 的
  拼写现在启动即拒。③ **白名单按 provider type 上下文**——
  generic_http 专属键（`paths`/`methods`/`bodies`/`headers`/
  `auth_header`/`auth_prefix`/`state_field`/`max_attempts` 等）
  写在 instabox 机器上、或写进没有任何 generic_http 机器
  继承的 `platform` 默认值，启动报错（死配置不静默）；有效
  type = `provider.type` → `platform.type` → 默认 instabox，
  混合机队里喂给 generic 机器的 platform 默认值照常合法。
  **行为变更**：此前被忽略的错 type 键现在报错，升级前删掉
  或改 type。④ **keeper `.env`/config 有界读**——普通文件
  only + 1 MiB 上限 + `O_NONBLOCK`（与入口有界读同口径）：
  FIFO/设备/目录/超限干净退出码 2、绝不挂死不无界缓冲；
  `.env` 缺失仍放行。⑤ **目录 fsync 的 close 吞 OSError**
  （scheduler/runtime/keeper/入口四处）：rename 已落地后
  close 失败不再抛错撕裂盘/内存状态，best-effort 口径补全。
  ⑥ **未知键一次报全**——`provider`/`platform` 非对象并入
  problems 与未知键/不适用键同一份报告，不再提前抛错丢弃
  已发现的问题、其余机器照常查完。全量回归：Python 704 项
  （跳过 1）+ sentinel Node 44 项全过。

- 点片残留空片 `//` 非幂等必修（`examples/entry_proxy.py`
  core `_normalize_uri` + 生成的入口 Worker
  `normalizedUri`，两处同口径）：此前点片被 piece-aware
  解析掉后，残留的空片会与紧随的字面 `/` 重拼成 `//`
  ——首段 `/.%2f/app.css`、`/%2f./app.css` 归一成
  `//app.css`，中段 `/a/%2f./b.css` 归一成
  `/a//b.css`，`..` 弹出后残留的 `/a/..%2f/b.css`
  归一成 `//b.css`。`//` 拼写再归一一次又折叠成
  `/app.css` 等单斜杠形，即归一**非幂等**：同源
  `Location`/`Content-Location` 用这类拼写命名被写
  资源时，失效键落在 `//…`、与已存副本的 `/…` 键
  分叉，写前副本不被失效、故障时仍可能 stale
  供出。现重拼时只折叠会与已输出斜杠重叠的**字面**
  `/` 分隔符（连续多个残留空片一并折叠，query 里的
  `//` 是数据不折叠），归一结果幂等且路径不再含
  字面 `//`；**编码分隔符拼写原样保留**——
  `/%2f/app.css`、`/a/%2f/b.css`、`/a%2f/b.css`、
  存活空片由编码分隔符本身引导的 `/a/.%2f/b.css`
  （→`/a%2F/b.css`）、`/x/a/%2f..%2f/b.css`
  （→`/x%2F/b.css`）仍与字面斜杠形不同键，近失误
  `/a;..%2fb.css` 等不变。**行为变更**仅限这类
  Location 失效拼写的归一结果（`//…`→`/…`，失效
  从此命中已存副本）；访客路径带点片仍一律 400、
  访客键控不变。升级须重新生成并部署入口 Worker
  （core 侧随入口一并更新），无需清缓存——旧 `//…`
  键下从未存过访客副本。测试：四类表（首段残留/
  中段残留/`..` 弹出残留/编码分隔符保留，含
  `%5c`、反斜杠与 query `//`）逐行断言归一值、
  幂等与路径无字面 `//`，core 与 Worker 各加
  Location/Content-Location 残留空片失效集成
  （Worker 另断言编码分隔符 Location 不误失效
  字面斜杠副本）；`tests/test_entry_proxy.py`
  206 项全过。
- 启动/生成/绑定七项必修 + 两项顺手：① **跨云状态有界并行**——
  `ProviderRegistry.get_all_states()` 改 `min(8, N)` 并行、结果保
  配置序、单机失败只标自己 `unknown`（串行扫 N 台死 API 不再叠满
  keeper tick 窗）；**线程安全口径**：不同 client 对象可被并发
  `get_state`（自带适配器构造后无状态），同一 client 对象被多台
  机器共用时注册表串行调用、绝不并发。② **主配置未知键白名单**
  ——`load_config` 在顶层/各段（keeper/pad_skip/rotation/sentinel/
  entry/handover）/每台机器/provider/platform 每一层拒绝未知键，
  一次报全并给拼写建议（`shift_minuts` → `shift_minutes`）；
  `_` 开头注释键（`_comment` 等）任意层放行，派生键
  `machine_to_account`/`sentinel_machines` 写进 config.json 也拒。
  **行为变更**：此前被静默忽略的 typo/自定义键现在启动报错，
  升级前按报错逐个改名或加 `_` 前缀。③ **replace 后目录 fsync
  best-effort**（runtime 状态写 + 入口 fence floor，与 scheduler
  同口径）：rename 已落地后目录 fsync 失败不再报失败撕裂
  盘/内存状态。④ **入口空 allowlist 拒绝启动**——serving /
  `--check-target` / `--init` 三模式无 `--config`/`--upstream`
  一律退出码 2，绝不信任 payload `base_url`；只有显式
  `--dev-allow-empty-allowlist` 放行并醒目警告（仅本地 dev）。
  **行为变更**：靠空 allowlist 跑的部署升级前必须配 allowlist。
  `--state-file` 父目录 serving 启动时创建并实测可写，建不了/
  不可写/路径是目录醒目报错；`--check-target` 只读不创建、
  父目录缺失同样报错。⑤ **IPv6 双栈绑定**——入口与 health
  `--host ::`（含 `[::1]`/zone 拼写）走 AF_INET6 并清
  IPV6_V6ONLY（平台允许时 IPv4 以 v4-mapped 到达，强制 V6ONLY
  时只服务 IPv6）；生成的 nginx 模板加 `listen [::]:443 ssl;`
  与 v4 成对（主机无 IPv6 时删该行）。⑥ **生成文件全量预检再写**
  ——入口 `--init` 与 keeper `--init`/`--generate-sentinel`：
  全部目标先预检（已存在无 force、符号链接——force 也不跟随/
  不替换、非常规文件，整组拒绝一个字节不写），再逐个暂存
  fsync 后原子提交（force 用 replace 换目标本身、无 force 用
  link 拒绝覆盖竞态出现的文件），不留半套配置、不写穿链接。
  ⑦ **TargetFile 刷新异常清理**——未枚举 Exception 记
  `last_error=target_refresh_failed:<类型>`、旧 duty 继续服务，
  finally 必清单飞状态并置 done，`wait=True` 不再可能挂死在
  死掉的刷新上。顺手：`--env-file` 不可读（目录/权限/非法
  UTF-8）干净退出码 2 不再 traceback；主配置与入口 `--config`
  容忍 UTF-8 BOM（utf-8-sig 口径）。全量回归：Python 693 项
  （跳过 1）+ sentinel Node 44 项全过。

- 访客路径点片必修（`examples/entry_proxy.py` 四形态）：
  **行为变更**——访客请求路径带点片一律 400
  `no-store`、不查缓存不联系上游，判定顺序与
  base_url 同口径（每段先按编码分隔符 `%2f`/`%5c`
  切分，再逐片剥该片自己的 `;params`——`;` 或
  `%3b`——`%2e` 归一后判 `.`/`..`）：core
  `_valid_request_target` 拒 `/a/../b`、`/a/..;x/b`、
  `/a/..%3bx/b`、`/a%2f../b`、`/a;b%2f..`（params
  在分隔符前不遮蔽其后点片）等首/中/末段拼写；
  生成的入口 Worker 在 `collapsedPath` 上同顺序
  判定（plain/`%2e` 点段与反斜杠已被 URL 解析器
  解析/折叠、fetch 与键同用解析后拼写，不单独
  拒绝）；nginx 模板在原始 `$request_uri` 上正则
  同口径拒绝（反斜杠一并拒，query 里的点不误杀）；
  Caddy 模板因 `path_regexp` 先解码且 clean、判定
  不了 plain/编码分隔符点片，改用 expression
  matcher 读解码未 clean 的
  `{http.request.orig_uri.path}` 拒绝（模板无本体
  二进制实测，部署前须真实二进制验证）。近失误
  照常合法：点只在本片 params 里（`/a;..%2fb`、
  `/a;b%2f;..`、`/a/;..`）、`...;x`/`..a;x`/
  `.hidden`、`a%2fb`、裸 `/%2f`、query 里的点。
  此前这类拼写能过访客层、原样转发值班机，而入口
  按归一形键控/失效，下游按 params/分隔符/点段
  解析时实际资源与键控拼写分叉。升级前清理站内
  链接/重定向里带点片的访客路径（改写成解析后
  路径）。配套 `_normalize_uri`（core）/
  `normalizedUri`（Worker）改 **piece-aware 解析**
  覆盖 Location 失效等价：同源
  `Location`/`Content-Location` 用点片拼写被写
  资源（`/a/..;x/app.css`、`/a;b%2f../app.css`、
  `/a%2f../app.css`、core 另含 `/a\..\app.css`）
  时归一落到已存副本的键、不漏失效，`..` 片弹出
  最后一个非空片；存活片保留原分隔符拼写
  （`/a%2fb.css` 仍与 `/a/b.css` 不同键，近失误
  `/a;..%2fb.css` 原样保留不解析）。core/Worker
  访客表、Location 失效集成与模板正则模拟测试
  覆盖。
- 访客层必修（`examples/entry_proxy.py` 生成的入口
  Worker）：early response **迟到块**不再误杀已存活
  响应——此前 fetch settle 后逐块上传预算检查仍在，
  迟到块越总时限/速率/cap 时仍
  `headController.abort()` + throw：共享 signal 同时
  管响应 body、throw 又 error readable 侧，两者都
  可能杀掉已存活的 SSE/流式响应。现 settle 后超限
  只 `controller.terminate()` 丢弃上传侧（迟到块不
  入队、readable 侧干净 EOF、访客上传源经 pipe
  取消），绝不 abort/throw/error readable；settle
  前不变（仍 abort+throw、走降级、写绝不重放）。
  **行为变更**：early response 后越界的上传被静默
  截断、无状态码可告知（响应已发出），值班机只
  看到提前 EOF；需要完整上传才处理的应用不要在
  读完 body 前先回响应。速率界/cap 界两条 SSE
  存活测试覆盖（Node 跑生成文件）；workerd 的
  `terminate()` 语义按 WHATWG Streams 标准推导、
  未实机验证，见访客访问层「Worker 时限」残余。
- `;params` 顺序绕过必修（七处同口径：
  `src/scheduler.py` `load_config` 规范化、
  `src/runtime.py` `_valid_https_url`、
  `sentinel/worker.js` `_canonicalBaseUrl`、
  `examples/instabox_adapter.py` /
  `examples/generic_http_adapter.py` 双适配器
  `_validate_base_url`、`examples/entry_proxy.py`
  入口 core `_valid_base_url` 与生成的入口 Worker
  `validBaseUrl`）：**行为变更**——路径段判定顺序
  反转：每段**先**按编码分隔符 `%2f`/`%5c` 切分，
  再逐片剥该片自己的 `;params`（`;` 或 `%3b`，先到
  者为准）、`%2e` 归一后判 `.`/`..`。此前先剥整段
  params 再切分隔符，params 写在分隔符前即可遮蔽
  其后点片：`/a;b%2f..`、`/;a%2f..`、`/a%3bb%5c..`
  等能过校验，而先解码分隔符、再剥 params/解析
  点段的下游会把 `/a;b%2f..` 读成 `/a;b/..` →
  `/a/..`，实际探活/请求/转发前缀与白名单前缀
  分叉；现这类拼写（`;`/`%3b` params × `%2f`/`%5c`
  分隔符、点片 plain/`%2e` 拼写、首/中/末段与尾
  斜杠、重复分隔符）在七处一律拒绝。近失误保留、
  且只限点写在本片 params 里：`/a;..%2fb`、
  `/a%3b..%2fb`、`/a;b%2f;..`、`/a;b%2f%3b..` 不是
  点段，`a%2fb`、裸 `/%2f`、`/a;b%2f...`、
  `/a;b%2f..a` 照常合法（原样保留口径不变）。
  升级前清理含「params 在编码分隔符前 + 其后点片」
  段的 API base / base_url。同表差分测试覆盖七处
  全表一致（`load_config` 含
  `sentinel.base_url`/`entry.webhook_url`、哨兵机器
  表、双适配器、runtime、入口两形态），哨兵与入口
  两形态另有同表子集锁定。
- 访客层两项必修（`examples/entry_proxy.py`）：① Worker
  early response 不再被上传计时器误杀——fetch settle
  （响应头到达）后置 `fetchSettled` 标志，
  `armHeadTimer`/`armUploadTimer`/`flush` 一律 no-op：
  此前响应头先于上传完成到达时，之后上传进度或
  flush 会重 arm 计时器，停滞/完成后的 abort 经共享
  `AbortController` 杀掉已存活的 SSE/流式响应；现
  settle 后停滞的上传不 abort 响应（逐块预算检查
  的迟到块处置见本节 early response 迟到块条）。
  ② **行为变更**：
  `body_grace=0` 且 `body_min_rate>0` 一律拒绝
  （`make_handler`/`create_entry_server` 抛
  `ValueError`、CLI `--body-grace 0` 配正
  `--body-min-rate` 干净报错退出），与
  `response_grace` 对称——此前该组合能启动、首字节
  即已迟到、每个上传都被速率界误切；升级前改给正
  grace，或 `--body-min-rate 0` 只留总时限（此时
  grace 0 仍合法）。文档顺手补 lingering-close 的
  RST 残余：drain 有界（0.5 秒/64 KiB），超 cap
  持续发送或 drain 窗后到达的字节仍可能 RST 冲掉
  最终响应，降低概率、不保证送达。
- API base 路径段对齐 + `%2f`/`%5c` 拼接点段两项必修
  （`examples/instabox_adapter.py` /
  `examples/generic_http_adapter.py` / `src/scheduler.py` /
  `sentinel/worker.js` / `src/runtime.py` /
  `examples/entry_proxy.py`）：① **行为变更**：
  instabox/generic 适配器 API base 路径段与四处
  （`load_config`、哨兵机器表与 provider API base、入口
  core、入口 Worker）同口径——此前适配器只拒字面 `..`
  段，`/./`、`/%2e%2e/`、`/a/..;x`、`/a/..%3bx`、空段
  `//` 都能过，实际请求前缀可与白名单前缀分叉；现段先
  按 `%2f`/`%5c` 切分、逐片剥本片 `;params`（`;` 或
  `%3b`，先到者为准）再 `%2e` 归一判 `.`/`..`，空段
  （尾斜杠先剥）与坏百分号编码
  一律拒绝，`runtime._valid_https_url`（哨兵/webhook
  纵深复查）顺手同口径。② **行为变更**：编码分隔符
  拼接的点段拒绝——段先按 `%2f`/`%5c` 切分、逐片剥
  本片 params 后 `%2e` 归一判 `.`/`..`，`/a%2f..`、
  `/..%5cb`、`/%2f..`、`/a;b%2f..`（params 在分隔符前
  不遮蔽其后点片）等在 `load_config`、哨兵（机器表
  + provider API base）、双适配器、runtime 与入口两形态
  （core `_valid_base_url`、生成的入口 Worker
  `validBaseUrl`）一律拒绝
  （先解码分隔符再解析点段的下游会把它读成父目录）。
  近失误不误杀：`a%2fb`、`a%5cb`、`a%2f%2fb` 合法，
  裸 `/%2f` 合法保留（`load_config`/哨兵规范形 `/%2F`，
  适配器与入口两形态原样保留），
  点只在本片 params 里（`/a;..%2fb`、`/a;b%2f;..`）
  不是点段。升级前
  清理含这类段的 API base / base_url。同表差分测试
  覆盖 `load_config`/哨兵/双适配器/runtime/入口两形态
  全表一致。
  文档提醒：640 进程 int 上限下分块只覆盖队列自身
  解析/编码，调用方自己对含 >640 位整数的 payload 做
  `repr()`/`json.dumps()`/日志格式化仍会抛错（见
  README 队列条）。
- 访客层四项必修（`examples/entry_proxy.py` /
  `examples/health_server.py`）：① Worker 后台写注册
  `ctx.waitUntil`：floor 泵 / 生成链 / stale store 链的
  **chain tail**（含排队更新写；cap/supersede 丢弃时
  注册既有 tail 续窗）一律注册，`ctx` 传入
  `readTarget`/`invalidateForWrite`/
  `bumpCacheGeneration`/`storeStaleCopy`——调用方超时
  或响应返回后 put 不再随 invocation 取消。残余如实：
  `waitUntil` 至多延长到响应/断开后 **30 秒**、同请求
  全部 `waitUntil` 共享，届时未 settle 的链被取消、
  写可能不落地，靠 tombstone/高水位/supersede 丢弃 +
  下一请求重试保安全，非持久保证。② Worker 流式上传
  带 `duplex: "half"`，**仅**有流式上传 body 时（无
  body/GET/HEAD 不带）：Node/undici 强制要求（真实
  Node fetch 对本地 echo server 测试覆盖，缺了直接
  抛错），workerd 不需要且接受/忽略该成员（其
  `RequestInit` 无 `duplex` 字段、未知字典成员被
  忽略），同一生成文件两边可跑。③ drain 口径修正：
  已读进用户态缓冲的字节**不抵**内核 drain cap（此前
  buffered ≥64 KiB 时内核一字节不 drain、关连接 RST
  冲响应），cap 恒为从内核 drain 的字节；一切只服务
  一次/恒关响应（health 保留槽、降级 503、
  `Connection: close`、HTTP/1.0 close-delimited、截断
  body，`health_server.py` 同）统一 lingering close，
  由 `MSG_PEEK` 判内核未读——有才有界 drain、没有
  立即关不 pin 槽。④ **行为变更**：core 响应慢读
  有界——`--response-deadline`（默认 300 秒）总时限 +
  `--response-grace`（默认 15 秒）后
  `--response-min-rate`（默认 1024 字节/秒）最低平均
  速率，按整个交付计时，超限中途关连接截断（不发假
  完整终止符）；**SSE 豁免**两项（归一
  `text/event-stream` essence），只剩 per-send 超时。
  合法大下载耗时超总时限的调大
  `--response-deadline`，`--response-min-rate 0` 只留
  总时限。Worker 上传对齐 core body 预算：总时限
  300 秒 + grace 15 秒后最低速率 1024 字节/秒 + 大小
  cap 16 MiB（`UPLOAD_*` 常量）；声明超 cap fetch 前
  413，未声明流式越 cap 中途 abort 降级、绝不重放
  （core 缓冲能预先 413 的差异如实标注）。升级注意：
  慢读/慢上传/超大上传此前能拖满的连接现在会被界
  切断，见 `docs/访客访问层.md`「入口自身有界」。
- `;params` 点段 / 队列整数固定口径两项必修
  （`src/scheduler.py` / `sentinel/worker.js` /
  `examples/entry_proxy.py`）：① **行为变更**：base URL
  路径段先按 `%2f`/`%5c` 切分、逐片剥本片 `;params`
  （`;` 或 `%3b`，先到者为准）、再把 `%2e` 归一为 `.`
  后判点段——`/a/..;x`、`/a/.;x`、`/a;b%2f..`、
  `/%2e%2e;x`、`/a/..%3bx` 等在任意位置（首段/中段/
  末段/尾斜杠）一律拒绝，四处同口径：`load_config`
  （机器/`sentinel.base_url`/`entry.webhook_url`）、哨兵
  机器表与 provider API base、入口 core `_valid_base_url`、
  生成的入口 Worker `validBaseUrl`。此前这类拼写能过
  校验，而解码分隔符/剥 params 后再解析点段的下游
  （Java servlet 容器等）会把它读成父目录，实际探活/
  转发前缀与白名单前缀分叉。近失误不误杀：`;...` 本身
  仍是路径的一部分（`/a;b`、`/;x` 照常保留查重）、点
  只在本片 params 里（`/a/;..`、`/a;..%2fb`）不是点段、
  段头不是恰好 `.`/`..`（`...;x`、`..a;x`）照常合法。
  升级前清理含这类段的
  base_url。② 队列单个整数 ≤4300 位是**固定口径**，
  不随进程 int 上限缩水：进程上限调低
  （`PYTHONINTMAXSTRDIGITS=640`，可配置最小值）时，
  ≤4300 位整数改为**分块解析/分块编码**（100 位一块，
  单块转换永不触发进程上限；绝不抬高进程上限——那是
  操作者为加固调低的全局状态），1000 位乃至 4300 位
  payload 整数照常 `enqueue`/保存/重载/再保存原样
  往返，1000 位正数 `claim_expires_at` 照常按已过期
  归一 `0.0`、token 保留、其余待办保留。此前这类值在
  640 上限进程里会在解析/编码时爆掉：payload 入队
  失败、expiry 整份队列被隔离。超 4300 位口径不变：
  payload 审计拒绝不改值、正 expiry 哨兵归一、负
  expiry 按损坏隔离。
- 访客层五项必修（`examples/entry_proxy.py` /
  `examples/health_server.py`）：① **行为变更**：入口
  `GET`/`HEAD /__tribox_entry_health`（保留槽与普通槽）
  在读 body 前短路——先校验 Expect/framing（未知
  Expect 417、畸形 framing 400、超限声明 413），带
  Expect/body 的探活回最终健康状态并关连接，永不发
  100、永不读 body，慢滴/不发的 body 钉不住保留槽；
  `health_server.py` 同口径收紧 framing 校验（CL+TE/
  冲突非法 CL/非 chunked TE/下划线变体 400，不再带
  病 framing 回 200）。② floor fsync 移出 store 锁：
  offer 单写者串行落盘、fsync 后复查当时状态，
  `current()`/`pending()` 无锁快照；目标刷新改单飞
  **异步**（访客/health 只触发后台刷新、用已接受目标
  立即服务，启动/`--check-target` 仍同步），访客/
  health 不等 fsync——**行为变更**：新目标拾取改为
  后台落地，拾取前旧 duty 继续服务。③ Worker 被
  await 的写（KV floor put、Cache 生成 put、stale
  store put）都与 `KV_CACHE_WRITE_TIMEOUT_MS`（默认
  3 秒）竞速，调用方不被挂死 put 拖住；迟到落地不
  回滚/复活/覆写：floor 单泵串行+高水位合并丢弃
  supersede、生成 bump 按 URI 串行链+超时先
  tombstone、stale store 按 key 串行链+排队 supersede
  丢弃，各链长/键数有上限。④ Worker head abort 不再
  覆盖 body 上传期：body 经 `TransformStream` 转发，
  上传进度续期、传完启动 head 计时，停滞上传/传完
  后 head 不来才 abort，写 abort 绝不重放。⑤
  `_reject`/`send_error`/health 带 body/请求头
  408/431/shed 503 关连接统一 `shutdown(SHUT_WR)` +
  有界 drain（0.5 秒/64 KiB），防未读字节 RST 冲掉
  最终响应；health `send_error` 改通用 no-store
  JSON + 关连接。升级注意：带 body 的 health 探活
  不再 keepalive、目标拾取异步化，见
  `docs/访客访问层.md`。
- config/queue/sentinel-table 三项必修（`src/scheduler.py` /
  `examples/keeper_main.py`）：① **行为变更**：https URL
  规范化改 `urlsplit`，不再用 `urlparse`——后者把末段路径的
  `;params` 吞掉（`/a;b`→`/a`、`/;x`→`/`），而非末段
  （`/a;b/c`）与尾斜杠拼写（`/a;b/`）保留，与哨兵 JS 的
  URL 解析不一致：`/a;b` 与 `/a` 曾误报重复 `base_url`、
  `/a;b` 与 `/a;b/` 曾漏报重复，派生哨兵表探的也是被吞
  后的路径。现末段/非末段/尾斜杠拼写一律保留 `;...` 后
  规范化查重，`sentinel.base_url` 同口径；含 `;` 的
  base_url 规范形随之改变，升级后按新规范形重新生成
  哨兵表。② 队列 >4300 位整数：队列文件加载以
  `parse_int` 把超 4300 位整数封顶为哨兵（只记符号/位数，
  不物化、不改值；其余 loader 不受影响），逐字段分类——
  正数 `claim_expires_at` 按已过期归一为 `0.0`、token
  保留、其余待办保留，不再被 JSON 解析器整份隔离；负数
  仍按损坏隔离。**行为变更**：payload 单个整数上限
  4300 位（`PENDING_QUEUE_MAX_PAYLOAD_INT_DIGITS`，符号
  不计）——超限审计拒绝、绝不静默改值：`enqueue` 碰
  文件前明确报错（此前审计放行、保存时才在编码器里
  爆），盘上超限整份隔离且原值留在隔离文件取证；4300
  位恰好可存可读、原样往返。升级前清理 payload 里
  >4300 位的整数（改字符串/拆分）。③ **行为变更**：
  机器 `id` 口径收紧为哨兵表∩入口层——1–128 字符、首
  字符字母数字、其余 `[A-Za-z0-9._-]`、不含 `..`，
  `load_config` 与 `--generate-sentinel` 生成器双拒
  （`..`/`a..b`/129 字符/首字符非字母数字此前能生成
  哨兵/入口层拒绝的表）；>64 台在生成哨兵表时拒绝、
  不写文件（哨兵表上限 64；`load_config` 仍可加载
  更大舰队，不用哨兵时不受影响）。升级前把不合口径的
  机器 id 改名（注意同步状态文件/心跳里的旧 id）。

- 访客层六项必修（`examples/entry_proxy.py` /
  `examples/health_server.py`）：① core 入口有界 server
  （`EntryHTTPServer` / `create_entry_server`）——
  `--max-concurrent`（默认 64）普通槽、超额立即 503/关、
  `--health-reserve`（默认 4）保留槽只准 GET/HEAD
  `/__tribox_entry_health` 且只服务一次；请求头总时限
  `--header-deadline`（默认 10 秒）+ 总量 cap
  `--max-header-bytes`（默认 32768），滴灌回 408/431；
  请求体总时限 `--body-deadline`（默认 300 秒）+ 最低速率
  `--body-min-rate`（默认 1024 B/s，`--body-grace` 默认
  15 秒后绑定），慢滴灌 408 不联系上游。② Worker 上游
  `fetch` 加 `AbortController` 只限响应头
  （`UPSTREAM_HEAD_TIMEOUT_MS` 默认 15 秒，headers 到即
  clear、SSE body 不杀，写 abort 绝不重放）；KV/Cache
  **读**与 `KV_CACHE_READ_TIMEOUT_MS`（默认 3 秒）竞速，
  超时 fail-closed 走 stale/降级。③ **行为变更**：core
  上游 `--upstream-read-timeout` 改为 connect+发送+响应头+
  首 chunk 的**一个总预算**（每次 send/recv 按剩余重设
  超时），首 chunk 后才切换每读一次——此前每阶段各一份
  完整超时，SSE 首事件慢的部署按需调大。④
  `Expect: 100-continue` 抑制标准库自动答：core 校验
  framing/size 后读 body 前手动发 100，超限/畸形回
  413/400 不带 100、未知 Expect 回 417，`Expect` 四形态
  不透传上游；health 同修（不读 body 故永不发 100、回
  最终状态关连接）。⑤ **行为变更**：core
  `X-Forwarded-Proto` 默认改 `http`（明文 server 不再
  谎报 https），入口前有 TLS 终结器时显式
  `--forwarded-proto https`（`EntryProxy(forwarded_proto=)`)。
  ⑥ 目标文件/floor/`--config` 有界读：`fstat` 常规文件 +
  64 KiB 上限、读取封顶 cap+1，FIFO/设备/超限不挂——
  目标超限保留旧目标、floor 判损坏、config 拒绝启动；
  目标刷新单飞非阻塞，访客不排队等刷新。升级前清理
  >64 KiB 的 config/目标/floor 文件，并按部署形态确认
  `--forwarded-proto` 与上游总预算。

- sentinel/config/queue 四项必修（`sentinel/worker.js` /
  `src/scheduler.py`）：① **行为变更**：哨兵 KV 状态只要
  **有值**就必须通过状态校验，否则按读失败 Fail-Closed
  （tick 不探不唤不写、心跳 503 不写、Cache 副本不救援）——
  空字符串、`"null"`/`"{}"`/`"[]"`/`"123"`、fence/seq 越界、
  远未来时间戳都不再当「无状态/首次运行」被心跳盲覆盖；
  只有 KV get 返回 null/undefined 才是无状态。升级前若
  KV 里存着这类损坏值，先清掉再部署，否则哨兵会一直
  Fail-Closed（这正是预期）。② **行为变更**：`load_config`
  的 hostname 与入口层同口径——只许严格 ASCII DNS 标签
  （字符集白名单：字母数字/连字符、无下划线与 `a^b`/`a|b`
  类标点、无首尾连字符），非 ASCII host 一律拒绝、IDN 须
  写 punycode（`xn--...`），不再本地 IDNA 编码（`faß` 本地
  编成 `fass`、哨兵 URL 解析成 `xn--fa-hia`，双胞胎拼写
  曾各指一台机；`ς` 的有损映射同理）；数字四段只认
  ASCII 数字（阿拉伯-印度数字拼的 `١٢٧.٠.٠.١` 不再冒充
  IPv4），hex 末段、双尾随根点同样拒绝。升级前把配置里
  的 Unicode/下划线 host 改成 punycode/合法标签。
  ③ 手写哨兵机器表（`SENTINEL_MACHINES_JSON`）的
  `baseUrl` 与 `load_config` 同口径规范化后查重：尾随
  根点、`%70` 等 unreserved 百分号转义、保留转义大小写、
  `:0443`/大小写/尾随斜杠、IPv6 压缩等价拼写规范化后
  **重复一律报 `machines_table_duplicate_base_url`**；
  非 ASCII/百分号编码 host、空端口、空 `?`/`#`、反斜杠、
  点段/空段、被重解释的 IPv4 拼写报
  `machines_table_invalid_base_url`（provider API base
  同一规范化口径，唤醒请求也发规范形）。④ 盘上
  `claim_expires_at` 超大到不可表示（`10**400`、
  `1e999`→+inf）按已过期处理、不再整份队列隔离：加载时
  归一为可表示的 `0.0`（已过期、可 reclaim/supersede），
  claim token 保留到被 reclaim/supersede 为止、持有者
  在此之前仍可完成，与普通租约过期同口径；负的不可
  表示值/bool 仍按损坏隔离。

- sentinel/config 三项必修（`sentinel/worker.js` /
  `src/scheduler.py`）：① **行为变更**：`load_config` 与哨兵
  机器表同口径校验——机器 `base_url` 规范化（小写
  scheme/host、去尾随根点与默认 `:443`、IPv6 压缩、去尾随
  斜杠）后回写配置与派生哨兵表，规范化后**重复
  `base_url` 拒绝**（两 id 共用一台物理机）；query/fragment
  （含空 `?`/`#`）、userinfo、空白/控制/反斜杠、点段/空段、
  端口 0/空/越界一律拒绝；`account` 标签收紧为
  `[A-Z0-9]{1,16}`；占位 host 与哨兵一致（example.* 及
  `.example`/`.invalid`/`.test`/`.localhost` 后缀、
  placeholder/replace-me/your-*，`allow_placeholders` 只豁免
  占位判定、不豁免格式与重复）；`sentinel.base_url` 同口径
  规范化回写，`entry.webhook_url` 同校验但保留原拼写；
  `handover` 段出现时必须是对象。升级前清理带 query/0
  端口/占位后缀/超长 account/重复 base_url 的配置。
  ② 哨兵 `configError`（`/health`、`/status`）新增检查：
  `SENTINEL_KV` 绑定缺失/形状非法报
  `sentinel_kv_missing`/`sentinel_kv_invalid`；`wake` 模式逐台
  服务机查 provider 凭据与 API base（缺失/非字符串绑定/
  占位/非法 base 分别报 `provider_not_configured_for_account_*`/
  `provider_credential_invalid_for_account_*`/
  `provider_base_placeholder_for_account_*`/
  `provider_base_invalid_for_account_*`，协调机不查、
  `probe_only` 不查）；`SENTINEL_MODE`/`SENTINEL_TOKEN` 非
  字符串绑定 Fail-Closed 报 `invalid_sentinel_mode`/
  `sentinel_token_invalid`，不再 `.trim()` 崩成 500。
  ③ KV 状态读回**空字符串**判读失败（`state_read_failed`：
  tick 不探不唤不写、心跳 503 不写、Cache 副本不救援），
  不再当首次运行；只有 KV get 返回 null/undefined 才算
  无状态。

- config/queue/health 四项必修（`src/scheduler.py` /
  `examples/health_server.py`）：① **行为变更**：规划冷却
  `cooldown_minutes` 取显式标量与 `cooldown_tier_minutes`
  最差一档的 **max**，标量大于最差档时不再被档位值缩小；
  显式标量非法（负数/非数字/null/超大整数）一律报错，
  不再被档位值静默覆盖掩盖。② 盘上 `claim_expires_at`
  远于 `now + 30 天（最长租约）+ 300 秒` 时钟偏差 allowance
  的，一律**视为已过期**（可重新 claim / 被 supersede，
  恰在界上仍算 live），不再把待办卡到远期年份；不按损坏
  隔离、旧 token 在被 reclaim/supersede 前仍可完成，与
  普通租约过期同口径。③ `PendingQueue` 构造时对路径
  `Path.resolve()`：相对路径在进程 chdir 后仍指同一队列
  文件与同一把锁，软链/`..` 别名不再分裂成两个队列。
  ④ **行为变更**：health 检查只认枚举成功返回
  `True` / `None` / `{"ok": True}` / `(True, ...)`，
  其余一律 not ready——`1`、`"ok"`、`[True]` 等 truthy
  但未枚举的返回值（及 `{"ok": 1}`、`(1, ...)` 等
  近似值）不再按真值判健康；升级前把返回计数/状态
  字符串的检查改成返回上述枚举形态。

- queue/health/config 四项必修（`src/scheduler.py` /
  `examples/health_server.py`）：① claim token 比较改 UTF-8
  **bytes** 比对，呈现非 ASCII / 孤立代理 / 超长 token 只
  判不匹配、不再抛 `TypeError` 卡死已 claim 待办；盘上
  token 字符集收紧为可打印 ASCII 无空白（1–256 字符），
  非 ASCII / 带空白 / 控制字符 token 按损坏整份隔离。
  ② **行为变更**：queue target 统一 trimmed 口径——
  `enqueue` / `pending` / `claim` 一律拒绝首尾带空白、
  空或非字符串 target（不静默 trim 成另一拼写），盘上
  padded target 按损坏隔离；升级前清理 padded target /
  非 ASCII token 的队列文件。③ health `/readyz` 已完成
  flight 的 drain 分享以**完成时刻 + `cache_ttl`** 为界：
  `cache_ttl=0` 时已完成结果不与后来探活分享，参与者
  卡住收集也不能无限延长分享，超界后新探活重新评估
  （旧参与者仍取自己 flight 的结果）。④ **行为变更**：
  配置旧别名 `cooldown_tiers` 与新键 `run_cap_tiers`
  **同现一律拒绝**（值相等或一侧为 null 也拒），只留
  `run_cap_tiers`；别名单独出现仍兼容归一。

- 哨兵三项必修（`sentinel/worker.js`）：① wake claim 写后
  verify 改比对**完整**状态（指派 duty/next/fence/seq/
  platformStatus/dutyResumedAt/心跳时间与全部唤醒账本，
  仅 claim 写本身刷新的 `updatedAt` 除外）——同 duty 心跳
  在 claim 与 verify 之间改掉指派（claim 字段会被保留）
  时一律 abort、不发 provider 唤醒，claim 不回滚、
  attempt 冷却照常绑定；wake outcome 合并同理只认
  duty/next/fence 未变的同一指派（seq/platformStatus
  前进仍合并），指派已变则最新状态原样保留、outcome
  不盖章不回滚，心跳已清的 needsWake/失败计数也不被
  合并滚回。② **行为变更**：哨兵全部 JSON 边界拒绝
  重复键（复用 entry Worker 的重复键扫描，任意嵌套、
  含转义拼写碰撞，不再 last-wins）——心跳体重复键回
  400、`SENTINEL_MACHINES_JSON` 重复键判配置无效、
  health 体 `{"ok":false,"ok":true}` 不算健康、wake
  响应体重复键算未确认（`provider_body_duplicate_keys`，
  不落 `lastWakeAt`）、KV 状态改文本读取严格解析
  （重复键/不可解析/超 64KiB 判读失败 Fail-Closed：
  tick 不探不唤、心跳 503 不写）、Cache 状态副本重复
  键忽略、以 KV 为准。升级前清理带重复键的机器表
  配置与 KV 状态。③ `stateVersion` 改
  `JSON.stringify` 字段数组，不再冒号拼接——含冒号的
  存储字符串字段拼不出版本碰撞，版本校验写不再被
  假「未变化」绕过。

- health 滴灌 + 状态/queue 四项必修：① `examples/health_server.py`
  已准入连接（普通槽与存活保留槽都算）必须在**总时限**
  `header_deadline`（默认 5 秒，`--header-deadline` /
  `HEALTH_HEADER_DEADLINE_SECONDS`）内交完整请求头、且请求头
  总大小 ≤ `max_header_bytes`（默认 32768，`--max-header-bytes` /
  `HEALTH_MAX_HEADER_BYTES`），超时回 408、超限回 431 并释放
  槽位——逐字节滴灌重置不了总时限；存活保留槽只准
  `GET`/`HEAD` 的 `/healthz`/`/health`（`POST /healthz` 不再
  占保留槽，超额 `/readyz` shed 同样只答 GET/HEAD）。
  ② **行为变更**：`duty-state.json` 损坏（解析失败、重复键、
  结构/时间戳非法）时 execute 拒绝启动/拒绝 tick
  （Fail-Closed），影子只警告只读；损坏文件原样保留、绝不
  被新 `running_since` 覆盖，须人工检查修复后再开 execute
  （缺失文件=新部署、旧格式缺 section 仍可加载）。
  ③ `PendingQueue` 原子 claim：`claim(lease_seconds=...)`
  在锁内落盘 claim token + 租约并返回待办（同 target 只
  claim 队首），`enqueue` 只 supersede **未 claim**（或租约
  已过期）的同 target 待办，`mark_done(id, claim_token)` /
  `renew_claim` / `release_claim` 校验当前 token（旧 token
  一律拒绝；无 token 完成仅限从未 claim 的旧调用），
  `pending()` 默认不含 claim 中的待办。**单执行者**：
  只许一个执行者 claim-执行，claim/租约是崩溃竞态守卫、
  不是 exactly-once，执行须幂等、租约须大于最坏执行时长。
  ④ `_loads_strict` 以 `object_pairs_hook` 拒绝任意层级
  重复 JSON 键（含转义拼写碰撞），不再 last-wins：配置/
  状态类加载按各自损坏口径 Fail-Closed，queue 文件整份
  隔离。升级前清理带重复键的配置/状态与损坏 duty-state。

- 访客入口 allowlist / 模板转义 / `base_url` 规范化 / 重复键
  大改（`examples/entry_proxy.py` 四形态同口径：core、nginx、
  Caddy、Worker；细节见 `docs/访客访问层.md`）：allowlist
  fail-closed——给了 `--config` 就必须能提取出 service 机
  allowlist，`machines` 形状畸形、提取为 0 台且无
  `--upstream`、重复 id（config 内 / `--upstream` 内 /
  两者之间，含 service 与 coordinator 同 id）、service 条目
  present 的 `base_url` 非法或非字符串，一律拒绝启动，
  绝不静默降级为空 allowlist 后转而信任目标自带
  `base_url`，`--upstream` 只能补充新 id、不能覆盖已有 id；
  id / hostname / `--public-host` 过字符集白名单后才许裸插
  进 nginx/Caddy/Worker 模板，Worker 内嵌兜底映射改以转义
  后的 JS 字符串字面量嵌入（给 `JSON.parse` 的数据，永不
  用模板字面量），env allowlist 拒绝 Array、按自有属性查
  id；`base_url` 存规范形（小写 scheme/host、去尾随根点与
  默认端口、IPv6 压缩、去尾随斜杠，http 只许 loopback），
  空白/控制符、`?`/`#`/`\`、userinfo、非法 hostname
  （下划线、百分号编码、空 label、首尾连字符、会被重解释
  的 IPv4 写法等）与坏路径段一律拒绝，目标自带
  `base_url` 必须是字符串且与 allowlist 规范形对规范形
  比较（等价拼写算同一上游）；重复 JSON 键整份拒绝——
  core 的目标文件 / floor / `--config` 走
  `object_pairs_hook`（任意嵌套、含转义拼写碰撞），Worker
  的 KV `duty` / `fence_floor_v2` / env
  `ENTRY_UPSTREAMS_JSON` / 内嵌映射走重复键扫描解析，
  不再 last-wins。**行为变更**：此前能靠 last-wins、空
  allowlist 降级或非规范 `base_url` 勉强跑起来的配置/目标，
  现在拒绝启动或拒绝该目标（目标畸形时上一份已接受目标
  继续服务、floor 畸形判损坏 fail-closed），升级前先按
  新口径清理配置。

- health 并发加固（`examples/health_server.py`）：`/readyz`
  检查并发跑、共用一个 deadline（`check_timeout`，默认
  2 秒，超时算未就绪），并加两层 single-flight——单个检查
  还在跑时永不重复提交（挂死的依赖不会让执行队列随探活
  无界增长，后续评估复用同一 future 并报失败），并发
  `/readyz` 探活共享同一次评估及结果；连接容量有界
  （`max_concurrent` 默认 32），`/readyz` 有独立信号量、
  超额立即回 503 而不排队，`/healthz`/`/health` 有独立
  存活保留槽位，静默/滴灌连接的准入与 shed 都在有界
  worker 上处理——`/readyz` 洪泛或依赖挂死不再饿死存活
  探活。

- **行为变更**：`PendingQueue` payload 上限——深度上限
  64（`PENDING_QUEUE_MAX_PAYLOAD_DEPTH`，容器层数计）与
  展开大小上限 100_000
  （`PENDING_QUEUE_MAX_PAYLOAD_EXPANDED_SIZE`）：共享子
  对象/字符串/大整数按**每次出现**计数（字符串按长度、
  大整数按十进制位数、键也计），浅层 DAG 展开爆炸、
  循环、非 JSON 类型（非字符串键、tuple、非有限浮点等）
  与孤立代理字符同样拒绝。`enqueue` 在碰队列文件之前就
  以 `ValueError` 拒绝这类 payload（队列文件原样不动）；
  盘上已有超限/非法 payload 的队列文件在加载/重载时按
  损坏处理——整份文件隔离改名、空队列重启（其余待办也
  随之隔离，留作取证），升级前先清理超限 payload，
  不要等它把整个队列带走。README（中英）pending 节已同步。

- 文档更正（仅文档/测试，未改代码逻辑）：README 哨兵心跳
  改为与 runtime 一致——心跳由 keeper 内置自动发送
  （`sentinel.enabled` + 真实 https `sentinel.base_url` +
  `token_env` 密钥配好后，`--execute` 每 tick 自动 POST，
  `dutyId` 是实际 serving 机、含 cover，影子模式不发），
  不再说胶水代码由部署者写；「先说前提」入口表述更正为
  本包已含可运行入口（`examples/entry_proxy.py` 与
  nginx/Caddy/Worker 配置生成）、部署者仍须把入口部署到
  固定域名并配好 allowlist/目标通道，`docs/deployment.md`
  补 README / 使用指引 / 访客访问层 / 验收场景 / SECURITY /
  CHANGELOG 链接。`tests/test_config_docs.py` 新增防回归
  断言。

- 文档更正（仅文档/测试，未改代码逻辑）：`--once` / `--check`
  输出 JSON 的 `states` 中未知状态为 `null`（内部 `None`），
  不是字符串 `"unknown"`，README（中英）/ `docs/deployment.md` /
  `docs/使用指引.md` 已统一更正；并澄清
  `--check` 配置/启动校验（含适配器构建）失败退出码 2、
  适配器只读验证失败（`check FAILED`）退出码 1。
  `tests/test_config_docs.py` 新增防回归断言。

- 测试假主机与 `--once` 退出码语义（仅 tests/docs，未改
  代码逻辑）：tests 里旧的真实感假域名清零——哨兵自身
  请求 URL 改 RFC 2606 保留域 `sentinel.example.test`；
  必须被当作真实主机接受的 fixture 改
  `*.provider.internal`（`.internal` 为 ICANN 保留、
  永不委派），因为 RFC 2606 `example.*` / `.test` 主机
  会被占位符守卫按设计拒绝、无法用于「合法主机」用例
  （占位符用例仍用 `example.*` / `.test` / `.invalid`）。
  README（中英）/ `docs/deployment.md` / `docs/使用指引.md`
  明示：影子 `--once`（及 `--execute --once`）在 API
  全挂、各机状态 `null`、Fail-Closed 不发令时退出码仍为
  0，监控不能只看退出码、须解析输出 JSON 的
  `api_ok` / `states`。`tests/test_config_docs.py` 新增
  两项防回归断言。

- 仓名对齐小修：`pyproject.toml` 包名、`LICENSE` 版权行与
  `examples/deploy/keeper.service` /
  `keeper.cron.example` 的安装路径统一为本仓名
  tribox-anticooldown-ready（`/opt/tribox-anticooldown-ready`）；
  指向框架/原理版姊妹仓的合法链接保留不改。README 目录
  清单补 `src/runtime.py`、`src/provider_registry.py`、
  `examples/generic_http_adapter.py`、`sim/extreme.py` 与
  `docs/使用指引.md`、`docs/访客访问层.md`、
  `docs/验收场景.md`。`tests/test_config_docs.py` 新增
  包名/版权/部署路径与目录清单断言防回归。仅命名、文档
  与测试，未改代码逻辑。

- 文档定位更正：README 模拟结果节删去旧仓名残留与把两仓
  说成等同的错误说法，改为与文首一致——本仓为开箱版
  tribox-anticooldown-ready，框架/原理版为
  tribox-anticooldown-kit 并链向该仓；两者同源但内容不完全
  相同。`tests/test_config_docs.py` 新增全仓旧仓名零残留与
  两仓定位断言防回归。仅文档与测试，未改代码。

- 终轮修复概括（保守表述，细节与证据范围以代码和测试为准，
  不夸大为实机验证）：handover 与其它唤醒路径的同 tick
  双唤醒互斥；entry 目标回滚的崩溃窗口修复；handover DRAIN
  阶段加 deadline 约束，排空不再无界等待；legacy 配置校验
  ——`entry` 已配置、`handover.enabled` 关闭且无可用 ready
  探针时，入口试切晋升 keeper 不可见、旧机排空/suspend
  时序可能对不齐，要求开启 handover 或配好 ready 探针
  （访客访问层/使用指引已同步写明）；访客层 7 项修复。
  另 `.gitignore`/`.dockerignore` 补 `*.env`/`*.env.*`
  （含 `keeper.env` 这类命名 env 文件），`*.env.example`
  模板保持不误伤。

- e2e 降级循环修复（serving 感知 retire suspend）：根因是
  keeper plan 不知道实际 serving/cover——PAD 提前交班只
  resume 下一班、serving 不切换，suspend 只锚轮班边界后
  5 分钟的 prev duty 且 guard 只认 duty running，cover 服务
  时旧机被拦下、提前开跑的旧机先撞上限冷却；cover 候选
  还会逐分钟唤醒/停掉刚 suspend 的 prev 机抖动。修复：
  PAD/serving-PAD 唤醒确认 running（handover 模式还须
  app-ready）即切 serving，entry 切流并排空
  （suspend_after）后主动 suspend 被取代旧机（prev duty、
  被取代的轮班 duty、近上限的旧 serving 机），serving 机
  永不 suspend，刚 suspend 的机器在滞回窗内不被 cover
  候选重唤醒（无人服务时仍可作紧急 cover），relief cover
  在边界前接管后不翻回近上限旧机。单 tick 单唤醒、fence、
  影子只读、legacy plan 调用兼容不变。复跑
  `sim/extreme.py` 全套：e2e 14 天不可用 93→1 分钟
  （99.539%→99.995%）、冷却机·分钟 5760→0、suspend
  104→191 次、双冷却 0、单 tick 最大唤醒 1；轮班 duty
  非 running 9858 分钟、serving≠duty 9872 分钟（故障后
  serving 相位与轮班表错开、cover 实际服务，如实披露）。
  README/README.en/使用指引/`sim/EXTREME_RESULTS.md` 与
  `tests/test_feasibility_sim.py` 钉子已同步校准；新增
  keeper/runtime 回归测试复现单机 down 多班次、cover 服务
  时 prev suspend、prev 不抖动。

- 模拟 e2e 口径修正与数字重生成（`sim/extreme.py`）：可用性与
  流量闲置豁免改按 runtime 的 serving 机（入口目标、含
  cover）计，不再按轮班 duty 计——旧口径把 cover 正在服务
  的分钟算不可用、且让 serving 机在假平台里闲置暂停，复跑
  得到 1051 分钟/94.787%，与文档旧声明 337 分钟/98.328%
  均已过期。现结果：不可用 93 分钟/99.539%（API 故障占
  90）、双冷却 0、单 tick 最大唤醒 1；同时新增披露轮班
  duty 非 running 8610 分钟、冷却机·分钟 5760、suspend
  104 次——单机 down 后存在「旧机未被主动 suspend、靠撞
  上限冷却下班」的降级循环（假平台上限固定 120 无升档），
  serving 可用性不掩盖这一面，修复在状态机侧跟进、
  修后须复跑校准本组数字。`tests/test_feasibility_sim.py`
  新增 e2e 量级钉子防数字悄悄过期。README/README.en/
  使用指引/`sim/EXTREME_RESULTS.md` 已同步。

- 本轮状态机/访客层修复概括（保守表述，细节与证据范围以
  代码和测试为准、不夸大为实机验证）：runtime 增加实际
  serving/cover 持久化（入口与心跳指向 cover 而非 down 的
  轮班 duty）、跨云交班状态机（预热/就绪/切流/排空/
  suspend 旧机分阶段持久化、失败旧机继续服务）与访客入口
  就绪门控/被动重试/写不重放等机制；已知残余见验收场景
  的未测范围（nginx/Caddy 模板未实机解析、长连接为
  人工项）。

- 配置/文档一致性修复（本轮三组，细节以代码与测试为准，
  不夸大为实机验证）：①交班状态机与访客层已有机制的文档
  结论降级到已测范围——验收清单去掉「全覆盖」表述，明示
  自动测试为假 transport/假平台、nginx/Caddy 模板未实机
  解析、B09 长连接为纯人工项、B10 写幂等拆 keeper
  `already`/适配器幂等键/入口写不重放/应用层幂等键四层
  各自证据位置（应用层无本仓证据）；README/访客访问层
  「零失败/无感」改为已测场景内结论。②配置文档纠错：
  `--init` 默认每机带 `provider` 覆盖 `platform`，旧文档
  「通用平台只改 platform 段」照做静默无效——README/
  README.en/deployment/使用指引全部改为 init 时加
  `--platform generic_http`（含 `--machines`/`--coordinator`
  用法）、之后改每机 `provider` 段，`platform` 只是被覆盖
  的默认值；`keeper_main.py` preflight 新增不一致检查：
  `platform.type` 与每机 `provider.type` 全不一致（或 type
  非法）时 `--check`/启动报错、部分不一致（混云）醒目
  警告，不再静默忽略，`--init` 帮助文本同步说明。
  ③`.gitignore` 补生成的 `wrangler.toml`（含真实机器
  id/baseUrl）、默认状态目录 `.keeper-state/`（含 fence/
  entry 状态与休息机直链）、`.wrangler/`、`entry-config/`、
  `.entry-floor.json`/`entry.json`、`*.local`/`*.local.json`
  等生成物，并与 `.dockerignore` 对齐（后者补状态文件/
  pending/entry 生成物等）。新增
  `tests/test_config_docs.py` 做文档一致性与上述检查的断言。

- 修复 `keeper_main.py` generic 平台 `--check` 必报错：
  `platform` 段先剥离 `type`/`api_base_env`、由 env 补
  `base_url`、`paths.state` 兼容映射为 `get_state` 后再
  传 `GenericHttpAdapter.from_config`；`--init` 模板
  路径键同步改 `get_state`。

- 新增通俗版使用指引 `docs/使用指引.md`（适合谁/不适合谁、
  准备清单、一步步部署、注意事项红线、故障排查表、FAQ），
  README/README.en 首屏加指引链接；修正部署清单克隆地址
  指向开箱版仓库。

- 开箱即用版：入口 `examples/keeper_main.py` 提供 `--init`
  （生成 `config.json` + `.env` 模板）、`--check` 只读验证、
  默认影子运行（主循环/`--once`）、确认后 `--execute`；
  通用平台 init 时选 `--platform generic_http`、再改每台机器
  的 `provider` 段即可，不必改调度代码（`platform` 段只是被
  覆盖的默认值；旧文档「只改 platform 段」说法已更正，见下）。常驻提供 Docker/systemd/cron 三种模板，哨兵提供
  一键部署脚本且默认 `probe_only`。README/README.en 首屏
  改为 5 分钟快速开始（跑到影子模式），`docs/deployment.md`
  改为新流程清单；明示仍须用户提供平台 API 密钥、keeper
  常驻位置与入口流量切换方式，不夸大为零配置，安全铁律
  （休息机禁探活、Fail-Closed）与影子运行 1~2 周建议不变。

- 代码级审查（6 高危+7 中危+低危）+ 自发深度审计一次性修复：
  `Keeper.plan` 同 tick 双唤醒防护（cover/prewarm 与冷启动互斥、
  duty==next 配置保护）、keeper 跨进程 flock 内重载磁盘状态、
  心跳 fence 必须等于 arbiter 当前令牌（未来令牌毒化防护）、
  哨兵 8 秒探活后唤醒前复核版本/心跳新鲜度、Cache API 内部
  快照改可缓存头、模拟孤机冷却后自恢复（结果表已更新，
  现口径以 `sim/RESULTS.md` 为准：N=2 极端不可用 857
  分钟、爬虫残余 780 分钟，旧数字 3032/2622/859 已过期
  勿引用）；
  RefreshEpoch.should_run 跨进程重载、arbiter/epoch/keeper/队列
  先写盘后提交内存（防状态撕裂）、execute 崩溃恢复 Fail-Closed
  （预期前置状态才重放、空 tick_id 拒绝、未决 intent 不覆盖、
  循环内 fence 复核、恢复重放存储的 intent）、适配器冷却不
  降级为 suspended + cooldown_until 严格校验（NaN/无时区/类型/
  外层 id）、哨兵状态字段校验/stale 恢复清失败计数/冷启动期
  不累加失败/wake 冷却返回值如实、PendingQueue 初始化加锁+
  隔离失败 Fail-Closed、心跳跨 boot 墙钟顺序+seq 类型；
  低危：load_config 严格校验、预热窗抖动公式、fd 泄漏、ticks
  裁剪、适配器空串不回退 env/URL 细节/Retry-After/env 拼写、
  哨兵限流同分钟淘汰。新增模糊/性质测试（plan 不变量 4000 例
  随机状态：永不双唤醒、永不 suspend 值班机）。**破坏性**：
  心跳 fence 必须等于 arbiter 当前令牌；未决 intent 期间新
  tick 写操作被拒（须重试原 tick）；`rotation_feasibility`
  新增预热窗抖动检查（旧参数可能新报不可行）。

- Gemini + ChatGPT 合并审查一次性修复：keeper 交班后 suspend 前确认
  新值班 running、冷启动 Fail-Closed（未知/他人 running 不冷启动）、
  duty down 可 start、probe 结果上报、执行意图账本+崩溃恢复复核、
  tick 账本按龄修剪、心跳跨 boot 重放退役+5 秒时钟容忍、fence 与
  arbiter 对齐、keeper/epoch 跨进程 flock；scheduler 严格数值校验、
  PendingQueue 缺失清幽灵/OSError 不隔离健康队列/`__len__` 重载、
  `phase_offsets` 改为与轮班表一致的 index×班长；适配器 HTTPException
  捕获、Retry-After 不跨 attempt、cooldown_until 毫秒/ISO、占位符
  子域名、machine id 逐个校验、env 前缀收窄、get_all_states 并行；
  哨兵 seq 安全整数、dutyResumedAt 秒制、lastWakeAt 保留、
  heartbeat_stale 恢复清除、限流前置、probe_only 不再报 wake_one、
  baseUrl 尾斜杠/凭据 trim/cache-control/响应体 cancel；模拟
  suspend 漏触发、全局最低上限、冷却精确 60 分钟、pick_next 避近
  上限（结果表已更新）；单一配置源 `load_config`（`run_cap_tiers`
  更名、`cooldown_tier_minutes`）、生产入口 `examples/keeper_main.py`。
  **破坏性**：`phase_offsets` 语义变更；哨兵 `dutyResumedAt` 按秒
  解读（毫秒兼容）；config `cooldown_tiers` 更名为 `run_cap_tiers`
  （旧名仍兼容）。KV→Durable Object 与 fencing 非完整分布式锁的
  边界已在 README 写明。

- Gemini 代码级审查修复：哨兵 `lastHeartbeatAt` 与 cron `updatedAt` 拆分
  （陈旧判定不再被 cron 自刷新掩盖）、heartbeat `seq` 强制非负整数且
  同 fence 全局单调（防跨 dutyId 重放回滚）、唤醒冷却成功失败都约束、
  健康探活要求 JSON `ok:true` 且不跟随重定向、wake base/id/幂等头校验、
  KV 回写前重读防 lost-update、限流按过期淘汰、token 定长哈希比对；
  适配器移除歧义状态别名（idle/stopped/offline 改为未知处理，`states` 中为 `null`）、占位符
  精确匹配、base URL 结构校验、timeout 有限性、Retry-After HTTP-date、
  响应字节上限、单逻辑调用 deadline 预算。README 新增哨兵定位与
  跨文件契约表。**破坏性**：哨兵心跳 `seq` 现在必填非负整数；
  `/health` 必须返回 JSON `{"ok": true}` 才算健康。

## v0.1.0

首个带 tag 的版本。此前的主要演进（按时间顺序，细节见 git 历史）：

- 调度核心：相位错开轮班（班长 / N）、eff duty 与 PAD 提前交班、
  `may_touch` Fail-Closed 探活门控、fencing token 单调仲裁、
  pending 部署队列（只 supersede 同 target、永不截断、原子写）。
- Fail-Closed keeper 骨架 + heartbeat 防假活（boot_id / seq / 单调钟 /
  墙钟年龄四重校验）；keeper / fencing / epoch 状态可持久化跨重启。
- 外部哨兵（Cloudflare Workers 风格）：只探值班机、冷启动容忍、
  最多唤醒一台；`SENTINEL_MODE=probe_only`（默认，无密钥）/ `wake`
  显式二选一，心跳过期不探不唤醒。
- 多账号适配器示例：每账号独立 key + machine→account 映射、跨账号
  拒绝、单账号故障隔离、配置不全 Fail-Closed；429/5xx 有界重试、
  409 不盲重试。
- 极端模拟 N=2/3/4/5（固定种子可复现，见 `sim/RESULTS.md`）与
  全新部署冷启动修复（无人唤醒、错过预热窗、交班后 suspend 旧值班）。
- 文档补强：入口层防误探活硬约束、查状态 API 无副作用验证、
  fencing 存储与 KV 一致性边界、哨兵/keeper 脑裂窗口、
  参数可行性公式（含代码校验 `rotation_feasibility`）、
  API 长故障冷恢复对账、影子运行量化验收、Mermaid 架构/甘特图、
  英文版 README。
- 工程化：本地测试命令（Python unittest + Node 哨兵测试 +
  模拟结果回归，见 README；仓库当前无 `.github/workflows`，
  不声称有 CI 在跑）、`pyproject.toml`（零第三方依赖）、
  `SECURITY.md`、部署模板（systemd / cron flock /
  wrangler.toml 示例）。
