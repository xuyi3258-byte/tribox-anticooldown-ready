"""Config/docs consistency: platform-vs-provider guidance must match
what --init actually generates, generated artifacts must be ignored,
and acceptance claims must stay inside their tested scope.

Regression guard for the old documented shortcut "generic platforms:
just edit the platform section" -- --init bakes a provider block into
every machine, so editing platform alone silently did nothing.
"""
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "examples"))

DOCS = ["README.md", "README.en.md", "docs/deployment.md",
        "docs/使用指引.md"]
# Phrases from the old, silently-ineffective guidance.
OLD_PHRASES = [
    "通用平台只需改",
    "通用平台改 `config.json` 的 `platform`",
    "改 `config.json` 的 `platform` 段（接口",
    "改 `platform` 段（接口",
    "edit the `platform` section",
    "在 `config.json` 的 `platform` 段填",
]


def read(rel):
    return (ROOT / rel).read_text(encoding="utf-8")


def cfg(platform_type, provider_types):
    machines = []
    for i, ptype in enumerate(provider_types):
        machine = {"id": f"machine-{chr(97 + i)}", "role": "service",
                   "account": chr(65 + i),
                   "base_url": f"https://{chr(97 + i)}.example.org"}
        if ptype is not None:
            machine["provider"] = {"type": ptype}
        machines.append(machine)
    return {
        "platform": {"type": platform_type},
        "machines": machines,
        "shift_minutes": 180, "run_cap_minutes": 120,
        "idle_pause_minutes": 30, "cooldown_minutes": 60,
        "prewarm_minutes": 5,
        "pad_skip": {"pad_minutes": 15, "guard_minutes": 45},
        "rotation": {"anchor_epoch": 0},
        "keeper": {"fail_closed": True, "tick_seconds": 60},
        "sentinel": {"enabled": False},
        "entry": {},
    }


class TestPlatformProviderMismatch(unittest.TestCase):
    def preflight(self, config):
        import keeper_main
        return keeper_main.preflight(config)

    def test_all_mismatch_is_startup_error(self):
        # The old-docs trap: --init default (instabox providers),
        # then only platform.type edited to generic_http.
        errors, _ = self.preflight(
            cfg("generic_http", ["instabox", "instabox", "instabox"]))
        self.assertTrue(
            any("platform.type" in e and "provider" in e
                for e in errors), errors)

    def test_partial_mismatch_warns_loudly(self):
        # Mixed fleet is legitimate but must not be silent.
        errors, warnings = self.preflight(
            cfg("instabox", ["instabox", "instabox", "generic_http"]))
        self.assertFalse(
            any("platform.type" in e for e in errors), errors)
        self.assertTrue(
            any("platform.type" in w and "machine-c" in w
                for w in warnings), warnings)

    def test_matching_types_no_mismatch_message(self):
        errors, warnings = self.preflight(
            cfg("generic_http", ["generic_http", "generic_http"]))
        self.assertFalse(any("platform.type" in m
                             for m in errors + warnings),
                         errors + warnings)

    def test_no_explicit_provider_type_inherits_platform(self):
        errors, warnings = self.preflight(
            cfg("generic_http", [None, None]))
        self.assertFalse(any("platform.type" in m
                             for m in errors + warnings),
                         errors + warnings)

    def test_invalid_platform_type_is_error_not_overridden(self):
        errors, _ = self.preflight(
            cfg("bogus", ["instabox", "instabox"]))
        self.assertTrue(any("platform.type" in e for e in errors),
                        errors)


class TestDocsGuidance(unittest.TestCase):
    def test_generic_init_and_per_machine_provider_documented(self):
        for rel in DOCS:
            text = read(rel)
            self.assertIn("--platform generic_http", text, rel)
            self.assertIn("--machines", text, rel)
            self.assertIn("--coordinator", text, rel)
            self.assertIn("machines[].provider", text, rel)

    def test_quick_start_init_alternatives_documented(self):
        # The two quick-start --init commands (default
        # InstaBox shape vs --platform generic_http) are
        # alternatives, not steps: every quick-start copy
        # must say pick one / run exactly one, so nobody
        # copy-pastes both back to back.
        for rel in DOCS:
            text = read(rel)
            marker = ("run exactly one" if rel == "README.en.md"
                      else "二选一、只跑一条")
            self.assertIn(marker, text, rel)

    def test_legacy_entry_limitation_documented(self):
        # entry configured + handover off + no ready probe: the
        # entry trial-promotes invisibly to the keeper, so old
        # machine drain/suspend timing can misalign.  Both docs
        # must state the limit and the two remedies.
        for rel in ("docs/访客访问层.md", "docs/使用指引.md"):
            text = read(rel)
            for marker in ("legacy", "handover.enabled", "ready 探针",
                           "keeper 不可见", "suspend"):
                self.assertIn(marker, text, f"{rel}: {marker}")

    def test_old_platform_only_guidance_gone(self):
        for rel in DOCS + ["CHANGELOG.md"]:
            text = read(rel)
            for phrase in OLD_PHRASES:
                self.assertNotIn(phrase, text, f"{rel}: {phrase}")

    def test_repo_identity_no_stale_old_name(self):
        # This repo is the turnkey edition; the framework edition
        # is the sibling kit repo.  A stale pre-rename repo name
        # (and the "both repos identical" claim that came with it)
        # once survived in the README simulation section.  The
        # old name (and the stale phrases below) are spelled in
        # pieces so this guard itself does not reintroduce them
        # into a repo-wide grep.
        # join() at runtime: "+" of literals is constant-folded
        # into the .pyc, which would fail a binary grep.
        stale_name = "".join(("tribox-", "ready", "-to-", "run"))
        for path in sorted(ROOT.rglob("*")):
            if not path.is_file():
                continue
            if {".git", "__pycache__"} & set(path.parts):
                continue
            if path.suffix in (".pyc", ".png", ".jpg", ".jpeg",
                               ".gif", ".ico", ".zip", ".gz"):
                continue
            text = path.read_text(encoding="utf-8",
                                  errors="ignore")
            self.assertNotIn(stale_name, text,
                             str(path.relative_to(ROOT)))
        kit_url = ("https://github.com/xuyi3258-byte/"
                   "tribox-anticooldown-kit")
        readme = read("README.md")
        self.assertTrue(
            readme.startswith(
                "# tribox-anticooldown-ready（开箱版）"))
        self.assertIn("本仓是开箱版（tribox-anticooldown-ready）",
                      readme)
        self.assertIn(kit_url, readme)
        for phrase in ("".join(("两仓", "内容一致")),
                       "".join(("框架+开箱", "一体版")),
                       "".join(("任选", "其一"))):
            self.assertNotIn(phrase, readme, phrase)
        readme_en = read("README.en.md")
        self.assertTrue(
            readme_en.startswith(
                "# tribox-anticooldown-ready (turnkey edition)"))
        self.assertIn(kit_url, readme_en)

    def test_package_and_deploy_paths_use_ready_name(self):
        # Package name, license holder and the /opt install path in
        # the deploy templates must name THIS (ready) repo, not the
        # sibling framework repo.  The sibling name is spelled in
        # pieces so this guard does not add grep noise; its GitHub
        # links in the READMEs are legitimate and must stay.
        kit_name = "".join(("tribox-anticooldown-", "kit"))
        ready_name = "tribox-anticooldown-ready"
        pyproject = read("pyproject.toml")
        self.assertIn(f'name = "{ready_name}"', pyproject)
        self.assertNotIn(kit_name, pyproject)
        license_text = read("LICENSE")
        self.assertIn(
            f"Copyright (c) 2026 {ready_name} contributors",
            license_text)
        self.assertNotIn(kit_name, license_text)
        for rel in ("examples/deploy/keeper.service",
                    "examples/deploy/keeper.cron.example"):
            text = read(rel)
            self.assertIn(f"/opt/{ready_name}", text, rel)
            self.assertNotIn(f"/opt/{kit_name}", text, rel)
        kit_url = f"https://github.com/xuyi3258-byte/{kit_name}"
        self.assertIn(kit_url, read("README.md"))
        self.assertIn(kit_url, read("README.en.md"))

    def test_readme_directory_lists_turnkey_files(self):
        # The README directory listing must cover the turnkey-only
        # modules/docs, and every listed entry must really exist.
        readme = read("README.md")
        directory = readme.split("## 目录", 1)[1].split(
            "## License", 1)[0]
        for rel in ("src/runtime.py",
                    "src/provider_registry.py",
                    "examples/generic_http_adapter.py",
                    "sim/extreme.py",
                    "docs/使用指引.md",
                    "docs/访客访问层.md",
                    "docs/验收场景.md"):
            self.assertIn(rel, directory, rel)
            self.assertTrue((ROOT / rel).is_file(), rel)


class TestGeneratedArtifactsIgnored(unittest.TestCase):
    def test_gitignore_covers_generated_artifacts(self):
        ordered = [ln.strip() for ln in read(".gitignore").splitlines()]
        lines = set(ordered)
        for pattern in ("wrangler.toml", ".keeper-state/", ".wrangler/",
                        "entry-config/", ".entry-floor.json",
                        "entry.json", "config.json", ".env",
                        "*.local", "*.local.json"):
            self.assertIn(pattern, lines)
        # Named env files (keeper.env, keeper.env.local, ...) are
        # secrets too, not just a bare .env.
        for pattern in ("*.env", "*.env.*"):
            self.assertIn(pattern, lines)
        # Templates must stay tracked: the *.env.example exceptions
        # must come AFTER the broad patterns they exempt from, or
        # *.env.* re-ignores .env.example / keeper.env.example.
        for exception in ("!.env.example", "!*.env.example"):
            self.assertIn(exception, lines)
            self.assertGreater(ordered.index(exception),
                               ordered.index("*.env.*"))
        self.assertNotIn("config.example.json", lines)
        self.assertNotIn("wrangler.toml.example", lines)

    def test_dockerignore_aligned(self):
        ordered = [ln.strip()
                   for ln in read(".dockerignore").splitlines()]
        lines = set(ordered)
        for pattern in ("**/wrangler.toml", "**/.keeper-state/",
                        "**/.wrangler/", "**/entry-config/",
                        "**/.entry-floor.json", "**/entry.json",
                        "**/config.json", "**/.env", "**/*.local",
                        "**/*.local.json", "**/pending.json"):
            self.assertIn(pattern, lines)
        # Named env files at any depth, templates exempt (exception
        # after the broad pattern, same as .gitignore).
        for pattern in ("**/*.env", "**/*.env.*"):
            self.assertIn(pattern, lines)
        for exception in ("!**/.env.example", "!**/*.env.example"):
            self.assertIn(exception, lines)
            self.assertGreater(ordered.index(exception),
                               ordered.index("**/*.env.*"))


class TestAcceptanceScope(unittest.TestCase):
    def test_acceptance_doc_scoped_to_tested_scenarios(self):
        text = read("docs/验收场景.md")
        self.assertNotIn("全覆盖清单", text)
        self.assertNotIn("自动测试全覆盖", text)
        for marker in ("假 transport", "未用 nginx/Caddy 本体实机",
                       "B09", "纯人工项", "already",
                       "test_5xx_retried_then_success_same_"
                       "idempotency_key",
                       "test_post_not_replayed_after_sent_or_502",
                       "应用层幂等键", "本仓没有任何"):
            self.assertIn(marker, text, marker)

    def test_visitor_doc_zero_failure_scoped(self):
        text = read("docs/访客访问层.md")
        self.assertNotIn("全程零失败", text)
        self.assertNotIn("访客完全无感", text)
        self.assertIn("该模拟场景内零失败", text)
        self.assertIn("未用", text)


class TestFakeHostsAndOnceExitSemantics(unittest.TestCase):
    def test_no_real_looking_fake_hosts_in_tests(self):
        # Accepted-host fixtures use *.provider.internal (.internal
        # is ICANN-reserved, never delegated) because RFC 2606
        # example.*/.test hosts are rejected by the placeholder
        # guards; the old real-looking fake domains must not return.
        # (Names built dynamically so this test does not match
        # itself.)
        banned = ("acme" + "cloud.io", "invalid-" + "test.org")
        for path in sorted((ROOT / "tests").glob("*")):
            if path.suffix not in (".py", ".mjs"):
                continue
            text = path.read_text(encoding="utf-8")
            for name in banned:
                self.assertNotIn(name, text, f"{name} in {path.name}")

    def test_once_exit_code_semantics_documented(self):
        # --once exits 0 even when the provider API is fully down
        # (Fail-Closed, states null); docs must say monitoring
        # cannot rely on the exit code and must read api_ok.
        for rel in ("README.md", "docs/deployment.md",
                    "docs/使用指引.md"):
            text = read(rel)
            self.assertIn("api_ok", text, rel)
            self.assertIn("不能只看退出码", text, rel)
        en = read("README.en.md")
        self.assertIn("api_ok", en)
        self.assertIn("not** judge", en)

    def test_states_null_not_unknown_and_check_exit_codes(self):
        # Unknown machine states serialize as JSON null (internal
        # None), never the string "unknown"; --check config /
        # startup failures exit 2 while adapter read-only
        # verification failures (check FAILED) exit 1.  Docs once
        # said states were `unknown` and lumped --check as exit 1.
        banned = (
            "状态全为 `unknown`", "各机 `unknown`",
            "全为 `unknown`", "状态一直 `unknown`",
            "标 `unknown`", "抛错/`unknown`",
            "至少一台状态 unknown", "至少一台 unknown",
            "`states` 全为 `unknown`",
            "every machine state is\n> `unknown`",
            "at least one state\n> unknown",
            "is `unknown`)",
            "`--check` 校验失败为 1", "`--check` 失败 1",
            "`--check` 失败=1", "1 for a\n> failed `--check`",
        )
        for rel in DOCS + ["CHANGELOG.md"]:
            text = read(rel)
            for phrase in banned:
                self.assertNotIn(phrase, text, f"{rel}: {phrase}")
            self.assertIn("`null`", text, rel)
        for rel in ("README.md", "docs/deployment.md",
                    "docs/使用指引.md", "CHANGELOG.md"):
            text = read(rel)
            self.assertIn(
                "`--check` 配置/启动校验（含适配器构建）失败退出码 2",
                text, rel)
            self.assertIn(
                "适配器只读验证失败（`check FAILED`）退出码 1",
                text, rel)
        en = read("README.en.md")
        self.assertIn("every entry in `states`\n> is `null`", en)
        self.assertIn(
            "config/startup-check failure, including adapter "
            "construction,\n> exits 2", en)
        self.assertIn(
            "adapter read-only verification failure\n"
            "> (`check FAILED`) exits 1", en)


class TestPost2001ChangelogAndCorrections(unittest.TestCase):
    """The entry/health/pending hardening landed after the
    20:01 docs pass; CHANGELOG must record it (incl. the
    PendingQueue behaviour change), the README pending
    section must state the caps, the sentinel heartbeat /
    entry wording must match the built-in runtime, and
    deployment.md must link its sibling docs."""

    def test_changelog_records_entry_health_pending_hardening(self):
        text = read("CHANGELOG.md")
        for marker in (
                # Visitor allowlist / template escaping /
                # base_url canonicalisation / duplicate keys.
                "访客入口 allowlist", "模板转义",
                "`base_url` 规范化", "重复键",
                "绝不静默降级为空 allowlist",
                "转义\n  后的 JS 字符串字面量",
                "永不\n  用模板字面量",
                "规范形对规范形",
                "`object_pairs_hook`",
                "ENTRY_UPSTREAMS_JSON",
                "不再 last-wins",
                # Health concurrency.
                "health 并发加固", "single-flight",
                "永不重复提交", "共享同一次评估",
                "存活保留槽位",
                # PendingQueue payload caps + behaviour change.
                "**行为变更**：`PendingQueue` payload 上限",
                "深度上限\n  64",
                "PENDING_QUEUE_MAX_PAYLOAD_DEPTH",
                "展开大小上限 100_000",
                "PENDING_QUEUE_MAX_PAYLOAD_EXPANDED_SIZE",
                "按**每次出现**计数",
                "整份文件隔离改名、空队列重启",
                # Docs corrections recorded too.
                "哨兵心跳\n  改为与 runtime 一致",
                "本包已含可运行入口",
        ):
            self.assertIn(marker, text, marker)

    def test_readme_pending_caps_documented_bilingual(self):
        for rel in ("README.md", "README.en.md", "CHANGELOG.md"):
            text = read(rel)
            self.assertIn("PENDING_QUEUE_MAX_PAYLOAD_DEPTH",
                          text, rel)
            self.assertIn("PENDING_QUEUE_MAX_PAYLOAD_EXPANDED_SIZE",
                          text, rel)
            self.assertIn("100_000", text, rel)
            self.assertIn("64", text, rel)
        readme = read("README.md")
        self.assertIn("单条 payload 有上限：深度 ≤ 64", readme)
        self.assertIn("展开大小 ≤ 100_000", readme)
        self.assertIn("整份隔离、空队列重启", readme)
        en = read("README.en.md")
        self.assertIn("depth ≤ 64", en)
        self.assertIn("expanded size ≤ 100_000", en)
        self.assertIn("isolated\n  whole and restarted empty", en)

    def test_sentinel_heartbeat_builtin_serving_documented(self):
        # Runtime sends the heartbeat itself (execute mode,
        # dutyId = actual serving incl. cover, shadow sends
        # none); docs must not tell deployers to write glue.
        readme = read("README.md")
        self.assertNotIn("发哨兵心跳的胶水代码由部署者写", readme)
        self.assertIn("哨兵心跳由 keeper 内置自动发送", readme)
        self.assertIn("`dutyId` 是实际 serving 机（含 cover",
                      readme)
        self.assertIn("影子模式不发心跳", readme)
        self.assertIn("sentinel.enabled=true", readme)
        en = read("README.en.md")
        self.assertIn("sent automatically by the keeper's", en)
        self.assertIn("actual serving machine (cover included", en)
        self.assertIn("shadow mode sends no heartbeat", en)
        deployment = read("docs/deployment.md")
        self.assertIn("keeper 侧心跳不用写胶水代码", deployment)
        self.assertIn("实际 serving 机（含 cover），影子模式不发",
                      deployment)

    def test_entry_included_not_push_only_documented(self):
        # The kit ships a runnable entry (entry_proxy + template
        # generation); the old "only pushes the duty target"
        # wording understated it, while hosting/DNS/allowlist
        # remain the deployer's job.
        readme = read("README.md")
        self.assertNotIn("本包只推送值班目标", readme)
        self.assertIn("入口本包已含可运行实现", readme)
        self.assertIn("不是只推送一个目标就完事", readme)
        self.assertIn("本包不替你托管入口", readme)
        en = read("README.en.md")
        self.assertIn("**Visitor entry included**", en)
        self.assertIn("does not host the entry for you", en)

    def test_deployment_links_sibling_docs(self):
        deployment = read("docs/deployment.md")
        links = {
            "[README](../README.md)": "README.md",
            "[使用指引](使用指引.md)": "docs/使用指引.md",
            "[访客访问层](访客访问层.md)": "docs/访客访问层.md",
            "[验收场景](验收场景.md)": "docs/验收场景.md",
            "[SECURITY.md](../SECURITY.md)": "SECURITY.md",
            "[CHANGELOG.md](../CHANGELOG.md)": "CHANGELOG.md",
        }
        for link, rel in links.items():
            self.assertIn(link, deployment, link)
            self.assertTrue((ROOT / rel).is_file(), rel)


class TestPendingClaimQualification(unittest.TestCase):
    """README pending wording must match PendingQueue's claim
    semantics: supersede covers only unclaimed / lease-expired
    items, execution is single-executor, and pending() is
    inspection only.  The scheduler module docstring must state
    the index * shift phase offset, not the stale shift/N."""

    def test_readme_pending_claim_qualified_bilingual(self):
        readme = read("README.md")
        for marker in (
                "未 claim、或 claim 租约已过期",
                "租约未过期的已 claim 待办绝不被 supersede",
                "单执行者",
                "不是多执行者许可、也不保证 exactly-once",
                "执行必须幂等",
                "租约须大于最坏执行时长",
                "`pending()` **仅供巡检**",
                "不得拿巡检快照直接执行",
                "执行必须走 `claim()`"):
            self.assertIn(marker, readme, marker)
        en = read("README.en.md")
        for marker in (
                "unclaimed or lease-expired",
                "live-claimed item is\n  never superseded",
                "single-executor",
                "not a multi-executor licence and not exactly-once",
                "execution must be idempotent",
                "lease must exceed the\n  worst-case execution time",
                "`pending()` is **inspection only**",
                "never execute from a `pending()` snapshot",
                "execution goes through `claim()`"):
            self.assertIn(marker, en, marker)
        # The old unqualified supersede claims must not return
        # (spelled in pieces so this guard adds no grep noise).
        self.assertNotIn(
            "".join(("只 supersede **同一 target** 的待办", "，")),
            readme)
        self.assertNotIn(
            "".join(("supersedes only the same target, ", "never")),
            en)

    def test_scheduler_module_docstring_phase_and_pending(self):
        import scheduler
        doc = scheduler.__doc__
        self.assertIn("index * shift_minutes", doc)
        self.assertNotIn("".join(("shift_minutes", " / ", "N")), doc)
        for marker in ("unclaimed (or lease-expired)",
                       "live-claimed item is\n  never superseded",
                       "single-executor",
                       "not exactly-once",
                       "``pending()`` is inspection only"):
            self.assertIn(marker, doc, marker)



class TestDeployTemplatesEnvParser(unittest.TestCase):
    """systemd/Docker/cron templates must all parse .env with
    the KEEPER parser (--env-file), never systemd
    EnvironmentFile= or Docker/compose env_file, whose
    quoting/comment rules differ."""

    def test_templates_use_keeper_env_file(self):
        service = read("examples/deploy/keeper.service")
        self.assertNotIn("\nEnvironmentFile=", service)
        exec_lines = [ln for ln in service.splitlines()
                      if "keeper_main.py" in ln
                      and "ExecStart" in ln]
        self.assertEqual(len(exec_lines), 2, exec_lines)
        for ln in exec_lines:
            self.assertIn(
                "--env-file /etc/tribox/keeper.env", ln)
        dockerfile = read("Dockerfile")
        self.assertNotIn("docker run --rm --env-file", dockerfile)
        self.assertIn('"--env-file", "/run/secrets/keeper.env"',
                      dockerfile)
        self.assertIn(
            '-v "$PWD/.env:/run/secrets/keeper.env:ro"', dockerfile)
        compose = read("docker-compose.yml")
        self.assertNotIn("\n    env_file:", compose)
        self.assertIn("./.env:/run/secrets/keeper.env:ro", compose)
        self.assertIn("- --env-file", compose)
        cron = read("examples/deploy/keeper.cron.example")
        self.assertIn("--env-file /etc/tribox/keeper.env", cron)
        # The口径声明 itself stays in each template.
        for text in (service, dockerfile, compose):
            self.assertIn("One parser", text)


class TestTickTimeoutLogAndDockerGuards(unittest.TestCase):
    """cron/systemd tick timeout covers the worst tick,
    SECURITY log口径 matches the code (real machine ids in
    logs, public Actions warning), deployment.md Docker
    secret口径 matches the templates (mounted file parsed
    by the keeper, never env_file injection), and every
    keeper state filename is ignored at any depth."""

    def test_templates_tick_timeout_300_with_formula(self):
        cron = read("examples/deploy/keeper.cron.example")
        self.assertNotIn("timeout 110", cron)
        self.assertEqual(cron.count("/usr/bin/timeout 300"), 2)
        service = read("examples/deploy/keeper.service")
        self.assertIn("TimeoutStartSec=300", service)
        self.assertNotIn("TimeoutStartSec=120", service)
        for text in (cron, service):
            self.assertIn("api_timeout_seconds", text)
            self.assertIn("WORST tick", text)
        deployment = read("docs/deployment.md")
        self.assertIn("timeout 300", deployment)
        self.assertIn("TimeoutStartSec=300", deployment)
        self.assertIn("max(api_timeout_seconds)", deployment)

    def test_security_log_wording_matches_code(self):
        security = read("SECURITY.md")
        # Old false claim must not return.
        self.assertNotIn("日志不打印完整 token、真实机器 ID",
                         security)
        self.assertIn("会打印真实机器 ID", security)
        self.assertIn("不打印", security)
        self.assertIn("公开仓库的 GitHub Actions 日志是公开的",
                      security)
        self.assertIn("不要在公开仓库跑 keeper", security)
        readme = read("README.md")
        self.assertIn("日志含真实机器 ID", readme)
        self.assertIn("不要在公开仓库跑 keeper", readme)

    def test_deployment_docker_secret_wording_aligned(self):
        deployment = read("docs/deployment.md")
        # Old vague/wrong口径 must not return.
        self.assertNotIn("secret/env 注入", deployment)
        self.assertIn("./.env:/run/secrets/keeper.env:ro",
                      deployment)
        self.assertIn("不用** compose", deployment)
        self.assertIn("env_file:", deployment)
        self.assertIn("EnvironmentFile=", deployment)
        self.assertIn("chown -R 10001:10001 data", deployment)
        # Templates themselves keep the same口径.
        compose = read("docker-compose.yml")
        self.assertIn("./.env:/run/secrets/keeper.env:ro", compose)
        self.assertNotIn("\n    env_file:", compose)

    def test_state_filenames_ignored_any_depth(self):
        from runtime import _STATE_FILENAMES
        git_lines = [ln.strip() for ln in
                     read(".gitignore").splitlines()]
        docker_lines = [ln.strip() for ln in
                        read(".dockerignore").splitlines()]
        for name in _STATE_FILENAMES:
            if name.endswith(".lock"):
                self.assertIn("*.lock", git_lines)
                continue
            # Bare name (no slash) = ignored at any depth,
            # so a non-default state dir inside the repo is
            # covered.
            self.assertIn(name, git_lines, name)
            self.assertIn("**/" + name, docker_lines, name)
        for pattern in ("entry.json", ".entry-floor.json",
                        "pending.json", "config.json",
                        "wrangler.toml"):
            self.assertIn(pattern, git_lines, pattern)
            self.assertIn("**/" + pattern, docker_lines, pattern)
        # Non-default/custom-name warning stays documented.
        self.assertIn("CUSTOM name", read(".gitignore"))
        self.assertIn("自定义", read("SECURITY.md"))

    def test_env_precedence_and_generated_modes_documented(self):
        for rel in ("SECURITY.md", "docs/deployment.md",
                    "README.md"):
            text = read(rel)
            self.assertIn("宿主", text, rel)
            self.assertIn(".env", text, rel)
        deployment = read("docs/deployment.md")
        self.assertIn("只点名不打", deployment)
        security = read("SECURITY.md")
        self.assertIn("0600", security)
        self.assertIn("0640", security)
        visitor = read("docs/访客访问层.md")
        self.assertIn("--max-inflight-body-bytes", visitor)
        self.assertIn("内存", visitor)
        self.assertIn("max_concurrent × max_body", visitor)


if __name__ == "__main__":
    unittest.main()
