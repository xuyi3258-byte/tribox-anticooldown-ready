# 部署清单

[README](../README.md) 讲原理与边界，本文是照着做的顺序清单：克隆 → `--init` → 填配置 →
`--check` 只读验证 → 默认影子运行 → 确认后 `--execute`。每一步没过，
不要进下一步。开箱即用不等于零配置：平台 API 密钥、keeper 常驻位置、
入口流量切换方式这三件事仍须由你提供。配套文档：
[使用指引](使用指引.md)（通俗版：适合谁/红线/故障排查/FAQ）、
[访客访问层](访客访问层.md)（入口 allowlist/ready 门控/禁探活）、
[验收场景](验收场景.md)（已测范围/人工项）、
[SECURITY.md](../SECURITY.md)、[CHANGELOG.md](../CHANGELOG.md)
（升级前先看行为变更）。

## 0. 前提自查（先拍板三件事）

- [ ] **平台 API 密钥**已备好（多账号则每账号一把），机器 ID 与
      账号对应关系清楚；平台有查状态 / resume / suspend 的 API，
      且**查状态无副作用**（验证方法见 [README](../README.md)
      「查状态 API 必须无副作用」）。
- [ ] **keeper 常驻位置**已拍板（放置选项与取舍见
      [README](../README.md)「keeper 放哪里？」），密钥只存那一处；
      keeper 停机多久算降级、谁告警、密钥怎么轮换
      （见 [SECURITY.md](../SECURITY.md)）都已定。
- [ ] **入口流量切换方式**已定：固定入口按 keeper 推送的
      「当前值班机 + fence」转发，或受控 DNS 切换（见第 3 步）。
- [ ] 参数过可行性公式：`scheduler.rotation_feasibility(...)` 返回
      `feasible=True`（休息窗口、冷却覆盖、PAD 吸收调度抖动）。
      keeper 在 GitHub Actions 上跑的，PAD 按最大定时延迟放大，
      并监控「公开仓库 60 天无 commit 定时 workflow 被停用」。

## 1. 初始化与填配置

```bash
git clone https://github.com/xuyi3258-byte/tribox-anticooldown-ready.git
cd tribox-anticooldown-ready
# 生成 config.json + .env 模板。下面两条 --init 是替代关系，
# 按平台二选一、只跑一条（不要连着跑两条）：
# InstaBox 形状（默认、3 台服务机）：
python3 examples/keeper_main.py --init
# 通用平台（必须在 init 时就选对形状，之后只改 platform 段无效）：
python3 examples/keeper_main.py --init --platform generic_http
# --machines N 改服务机台数（2~5，默认 3）；协调机另加 --coordinator
# （不值班、不进轮班），如 --init --platform generic_http --machines 2 --coordinator
```

- [ ] `config.json`：填机器 ID/账号映射/角色与时序参数；平台对接
      改**每台机器的 `machines[].provider` 段**（type/接口地址与
      密钥的 env 名/路径/鉴权/状态映射），不改调度代码。
      `platform` 段只是被每机 `provider` 逐键覆盖的全队默认值，
      只改它、每机已有同名键时静默无效（尤其 `platform.type`：
      与每机 `provider.type` 全不一致时 `--check`/启动直接报错，
      部分不一致醒目警告）。占位符（`machine-a`、`example.com`）
      全部换掉。
- [ ] `.env`：只在这里填平台 API 密钥（多账号每账号一把，见
      [README](../README.md)「多账号」一节）；密钥不进
      `config.json`、不进仓库，
      `.env` 权限收紧且确认已被 `.gitignore` 排除。
- [ ] 配置只改 `config.json` 一处（`scheduler.load_config` 校验），
      哨兵 MACHINES 与适配器映射从配置派生，不要三处手同步。
      `load_config` 与哨兵机器表同口径：机器 `base_url` 规范化
      后重复拒绝（两 id 不能共用一台物理机；手写哨兵表同理，
      尾随根点/`%70` 等等价拼写规范化后重复也拒绝），
      query/fragment、端口 0/空端口、占位 host（`example.com/
      org/net`、`.example`/`.invalid`/`.test`/`.localhost`
      后缀、`placeholder`/`replace-me`/`your-*` 主机名——
      `provider.ready_url` 与机器/`sentinel`/`entry` URL
      同口径校验）、重解释 IP 拼写（`999.1.1.1`、
      `0177.0.0.1`、`0x7f.1`）、IPv6 zone id、超长 label、
      `;params`/编码分隔符藏的点段（`/a/..;x`、
      `/a/..%3bx`、`/a%2f..`、`/a;b%2f..` 任意位置——段先
      按 `%2f`/`%5c` 切分、逐片剥 params 再判，params 在
      分隔符前不遮蔽其后点片；点只在本片 params 里如
      `/a;..%2fb` 合法）、超过 16 字符的 `account` 标签、
      非对象的 `handover` 段都会在加载时直接报错，不要等
      部署后哨兵
      才拒绝。hostname 只许严格 ASCII DNS 标签（与入口层
      同口径）：非 ASCII host 拒绝、IDN 写 punycode
      （`xn--...`），下划线/`a^b` 类标点标签、阿拉伯-印度
      数字拼的 IPv4 同样拒绝。

## 2. 只读验证（--check）

```bash
python3 examples/keeper_main.py --check
```

- [ ] `--check` 只查配置与各机状态，不 resume、不 suspend；
      逐台与平台控制台显示对照一致。
- [ ] 按平台最新文档逐项核对每台机器 `provider` 段的端点/鉴权/
      状态字段（`platform` 段只是被覆盖的默认值，别只核对它）；
      故意填错一把 key、查不存在的机器，确认抛错（`--check` / `states` 里为 `null`）
      而不是猜状态（Fail-Closed）。
- [ ] 多账号结构：跨账号拒绝与单账号故障隔离成立
      （一账号挂了只标它名下机器 `null`，其余照常）。

## 3. 入口层收敛

入口实现本包已含（`examples/entry_proxy.py` 与
nginx/Caddy/Cloudflare Worker 配置生成），规矩细节见
[访客访问层](访客访问层.md)；固定域名/DNS/TLS、入口常驻位置、
allowlist 与目标通道仍须你部署配好。

- [ ] 对外只有一个固定入口，按 keeper 推送的「当前 serving 机
      （含 cover）+ fence」转发；旧 fence 的推送丢弃。
- [ ] allowlist 已配且 fail-closed：`--config` 的
      `machines[].base_url`（或 `--upstream id=https://...`）
      无重复 id、`base_url` 为规范形；目标自带 `base_url`
      与 allowlist 不一致会被拒绝，不要靠它引流。空 allowlist
      在 serving / `--check-target` / `--init` 一律拒绝启动，
      `--dev-allow-empty-allowlist` 只许本地 dev、绝不进生产
      启动命令；`--state-file` 父目录 serving 启动时创建并
      实测可写，报错先修路径/权限再启动。
- [ ] 入口/反代/LB 的 active health check 只指向当前值班机或关闭
      （改被动判定），**绝不扫全部后端**——休息机禁探活。
- [ ] 休息机直链不公开、不进任何监控/探活/uptime 列表。
- [ ] 若靠 DNS 切换：TTL 压到最小，旧值班机延迟 suspend
      （≥ 2×TTL + 预热窗）；能用固定入口转发就不用 DNS 切换。

## 4. 影子运行 1~2 周（默认模式）

```bash
python3 examples/keeper_main.py          # 主循环，默认影子：只记录不执行
python3 examples/keeper_main.py --once   # 或单轮看决策
```

- [ ] 监控不能只看退出码：`--once`（影子及 `--execute --once`）
      即使平台 API 全挂、各机状态 `null`、Fail-Closed 不发令，
      退出码仍为 0（退出码只报进程级错误：配置/启动校验
      失败 2、未捕获异常 1；`--check` 配置/启动校验（含适配器构建）失败退出码 2、适配器只读验证失败（`check FAILED`）退出码 1）。cron / CI /
      监控必须解析输出 JSON 的 `api_ok` / `states`
      （`api_ok: false` = 至少一台状态为 `null`（不是字符串 `"unknown"`）/ API 失败），
      连续 `api_ok: false` 告警；首行是模式行，JSON 在其后。

- [ ] 影子决策与真实状态每日对照，按 [README](../README.md)
      「影子运行量化验收」表与 [验收场景](验收场景.md) 逐项达标
      （一致率、时钟漂移、非预期休息机运行 0 次、
      Fail-Closed 行为）；分歧未归零不要进下一步。
- [ ] 状态文件持久化已配（keeper / fencing / epoch 的
      `state_path`），重启后 fence 单调递增、旧令被拒，实测过一次。
- [ ] 常驻方式已选定并以影子模式在跑（见第 5 步），
      监控 keeper 自己的 heartbeat：停更告警，不要等全机睡死
      才发现 keeper 早挂了。

## 5. 常驻运行三选一（Docker / systemd / cron）

模板都在 `examples/deploy/`，先影子常驻、验收后在同一方式里
加 `--execute`；单实例防重入不可省，单次 API 慢时两个 keeper
进程绝不能重叠运行。

- [ ] **Docker**：适合已有容器环境；`.env` **只读挂载为文件**
      （compose 模板 `./.env:/run/secrets/keeper.env:ro`），由
      keeper 自己 `--env-file` 解析——**不用** compose
      `env_file:` / `docker --env-file` 注入（引号/注释规则
      与 keeper 解析器不同，同一文件会读出两个密钥值；与
      systemd 不用 `EnvironmentFile=` 同一口径，单一解析器）。
      也不要把密钥写进 compose 的 `environment:` 明文。
      `config.json` 与状态目录挂 `./data` 持久卷并
      `chown -R 10001:10001 data`（config 生成即 0600，
      容器 uid 读不到就改属主、不要放宽权限），容器重启
      策略与单实例约束确认过。
- [ ] **systemd**：`keeper.service` + `keeper.timer`，改好路径/
      用户后启用 timer；确认服务以影子模式启动、日志可查
      （journal 含真实机器 ID，只给运维看，见
      [SECURITY.md](../SECURITY.md)）。
- [ ] **cron**：`keeper.cron.example`，带 `flock -n` 防重入，
      日志文件 0600（日志含真实机器 ID/状态，按敏感文件
      保管）；定时精度差的平台按第 0 步放大 PAD/预热窗。
- [ ] **单 tick 超时覆盖最坏 tick**：cron `timeout 300` 与
      systemd `TimeoutStartSec=300` 已按最坏 tick 放大——
      tick 内平台调用是串行的（逐台 `get_state` + resume/
      suspend + ready 探针，各至多该机
      `provider.api_timeout_seconds`，上限 30 秒；
      `keeper.api_timeout_seconds` 只是默认值），另加哨兵
      心跳与 entry webhook 各至多 10 秒。换算：
      `最坏 tick ≈ (机器数 N + 约 3) × max(api_timeout_seconds)
      + 20 秒`（默认 N=3、10 秒约 80 秒；`api_timeout`
      拉满 30 秒、N=5 约 260 秒）。N 或 api_timeout 更大就
      按公式同步调大两个模板的超时；tick 被中途杀掉
      （resume 已发、suspend/entry 未发）虽可恢复，不该
      成为常态。长 tick 期间 cron/systemd 的下一分钟触发
      被 `flock -n` 跳过，PAD 要吸收跳过的分钟数。
- [ ] **宿主 env 与 `.env` 同名冲突**：宿主环境变量优先于
      `.env` 文件，但同名不同值不静默——holder/密钥/
      API base/机器 ID 映射冲突直接启动报错（只点名不打
      值），其他名字警告后宿主胜出。用 secret manager/
      宿主注入时删掉 `.env` 里同名行（占位行也删），别让
      旧宿主变量压过轮换后的文件密钥。

## 6. 小步打开执行（--execute）

- [ ] 先在一台非值班机、有人盯着的窗口手动验证 resume/suspend
      真实效果与状态回读延迟。
- [ ] 常驻命令加上 `--execute`，保留随时去掉它切回影子模式的
      开关；备份上一版配置与状态文件（回滚不要删状态文件，
      删了令牌重置）。

## 7. 哨兵（可选，最后兜底）

- [ ] 用 `examples/deploy/` 下的一键部署脚本部署，默认
      `SENTINEL_MODE=probe_only`（无平台凭据，只探值班机、只记录
      `needsWake`）；不装哨兵也能跑 keeper。
- [ ] keeper 侧心跳不用写胶水代码：`config.json` 配
      `sentinel.enabled=true`、真实 https `sentinel.base_url`，
      `sentinel.token_env` 指向的密钥（≥16 字符）放 `.env`；
      `--execute` 后 runtime 每 tick 自动发心跳，`dutyId` 是
      实际 serving 机（含 cover），影子模式不发。原理与契约见
      [README](../README.md)「哨兵定位与跨文件契约」。
- [ ] 确需 `wake` 先读 [README](../README.md) 脑裂窗口一节：
      失联阈值 > 一次正常交班时长、最多唤醒一台、避开刚下班机；
      凭据只放 Worker
      secret，多账号按账号各绑一把、绝不串用。
- [ ] `SENTINEL_TOKEN` 用 secret 绑定，不写进 toml/仓库；
      另配 keeper 存活告警盯 `/status` 的 `needsWake` 与心跳年龄
      （哨兵在心跳停时不探不唤醒，替代不了 keeper）。
- [ ] 部署后先看哨兵 `/health`：`configError` 会报机器表/
      模式/token 之外的问题——`SENTINEL_KV` 未绑定或形状
      非法（`sentinel_kv_missing`/`sentinel_kv_invalid`），
      以及 `wake` 模式下任一服务机缺 provider 凭据/API base
      或 base 是占位/非法（`provider_*_for_account_*`）；
      凭据/token 是占位词加后缀拼写（`placeholder-…`、
      `changeme…`、`your-…` 等子串判定，全层同口径）报
      `provider_credential_placeholder*` /
      `sentinel_token_placeholder`，不按真实密钥使用。
      `/health` 非 200 就先修配置，不要等事故时才发现唤不醒；
      KV 里只要存了值就必须通过状态校验：空字符串、
      `"null"`/`"{}"`/`"[]"`/`"123"`、fence 越界、远未来
      时间戳等损坏状态一律按读失败 Fail-Closed（不探不唤
      不写、Cache 副本不救援），只有 KV 返回
      null/undefined 才是首次运行；清掉损坏状态后恢复。

## 8. 故障恢复

- [ ] API 长故障恢复后走冷恢复：冻结一轮只读对账 → 以平台状态
      重建相位、fence 递增 → 只确保一台健康值班 + 入口指向它 →
      稳定一个预热窗后恢复轮班。对账不通过继续 Fail-Closed 告警。
