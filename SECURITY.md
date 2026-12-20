# Security

这个工具包持有能启停你机器的平台凭据，安全模型先说清：**keeper 所在
位置被攻破 = 机器被接管**。以下规矩不是建议，是部署前提。

## 密钥最小权限

- 平台 token 只给必需权限：指定机器的 read / resume / suspend。
  不要给删除机器、账号级管理、账单权限；平台支持按机器/按账号拆
  token 就拆开（一账号一 key，见 README 多账号适配器）。
- 只读验证阶段用只读 key；写权限等影子运行通过后再给。
- 哨兵默认 `probe_only` 不持有平台凭据；确需 `wake` 模式时，
  凭据只放 Worker secret 并收窄权限，接受「Worker 被攻破 =
  全部机器被接管」的风险——三账号结构下更推荐保持 `probe_only`。
- 密钥只存 env / secret 绑定 / keeper 宿主的受限文件（600 权限），
  永不进配置文件、代码、仓库、聊天记录。`.gitignore` 只是防线之一，
  提交前自己 grep 一遍真实机器 ID / 域名 / token 特征串。
- 宿主环境变量与 `.env` 文件同名时宿主优先，但**不一致不
  静默**：holder/密钥/API base/机器 ID 映射同名不同值直接
  启动报错（只点名不打值，删掉一边定义；占位行也算一边），
  其他名字醒目警告后宿主胜出。别让旧宿主变量悄悄压过刚
  轮换的 `.env` 密钥。

## 日志含什么、不含什么（按敏感文件保管）

口径与代码一致，不假装脱敏：

- **不打印**完整 token/密钥，token 不走 URL query（URL 会进
  访问日志与浏览器历史），只走请求头；机器直连 URL
  （`base_url`）不进 keeper 日志行。
- **会打印真实机器 ID**：tick 日志（duty/serving/states/plan）、
  handover 日志、`--once`/`--check` 的 JSON 输出都带真实机器
  ID 与各机状态——运维对照平台控制台、监控解析 `api_ok`
  都靠它，脱敏成短哈希反而没法对账。所以**日志按
  `config.json` 同级敏感文件保管**：cron 日志文件 0600、
  journald/Docker 日志只给运维看、贴 issue/聊天求助前先
  把机器 ID 与状态行删掉或打码，绝不整段公开贴。
- **公开仓库的 GitHub Actions 日志是公开的**：任何人都能读
  workflow 运行日志，机器 ID、各机状态、交班时刻（即哪台
  在休息、休息多久）会全部暴露，等于把休息机名单和作息
  送给爬虫。**不要在公开仓库跑 keeper**；要用 Actions 就
  用私有仓库（日志仍按敏感文件保管，Secrets 不回显、
  workflow 只在默认分支运行），并注意公开/私有仓库定时
  workflow 连续 60 天无 commit 会被自动停用。把机器 ID
  注册成 Secret 靠平台打码也不够：状态与时序仍在日志里。
- 含直链的生成文件同理收紧：`--init` 的 `config.json` 与
  `--generate-sentinel` 的 `wrangler.toml` 生成即 0600，
  entry 生成配置与 `entry.target_file`（默认 0640）只给
  入口进程的组读；keeper 以别的用户跑时 `chown` 给它
  （entry 目标文件每 tick 原子重写，组靠 state 目录
  setgid 继承），不要靠放宽权限解决属主不一致。
  `.gitignore` 已按文件名在任意深度排除全部 keeper 状态
  文件，非默认 `--state-dir` 放在仓库里也覆盖；但自定义
  文件名的状态/配置不在名单内，状态目录尽量放仓库外，
  提交前 `git status` 自己再看一遍。

## 密钥轮换与泄露处置

1. 轮换：先在平台新建一把同权限 token → 更新 keeper 宿主的
   env/secret → 只读冒烟验证（`get_state` 逐台对照）→ 撤销旧 token。
   不要先撤旧的再配新的，中间窗口 keeper 会 Fail-Closed 停摆。
2. 疑似泄露：立即撤销该 token、把 keeper 切回影子模式、检查平台
   审计日志里有没有非 keeper 发起的 resume/suspend；休息机直链
   若一并泄露，按「直链被爬虫持续打」的残余场景处理（换链接/
   收敛入口），调度本身救不了。
3. 仓库被攻破（Secrets 泄露）按全部机器被接管处理：逐账号撤销
   并重发 token，fence 递增一档使旧指令失效，走冷恢复对账
   （见 README）后再恢复调度。

## 报告问题

发现安全问题请私下联系仓库维护者，不要先公开 issue 贴细节；
报告里不要附真实机器 ID、域名或任何凭据。
