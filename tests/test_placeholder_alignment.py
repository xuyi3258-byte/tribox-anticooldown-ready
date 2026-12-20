"""Placeholder口径 differential corpus: every layer, one table.

Placeholder-host判定, strict https-URL format, ready_url
format/placeholder validation and placeholder-secret
(suffix-glued template)判定 must agree across
scheduler.load_config, provider_registry, runtime, both
adapters, keeper_main and the sentinel Worker -- a spelling
one layer waves through and another refuses is exactly how a
placeholder credential/host reaches production.  The entry
layer is format-only by design (its allowlist comes from a
config load_config already placeholder-checked), so it joins
the format table but not the placeholder-host table; its
512-char cap also differs (no cap), so the length row is
excluded there.
"""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).parent.parent
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "examples"))

import entry_proxy  # noqa: E402
import generic_http_adapter  # noqa: E402
import instabox_adapter  # noqa: E402
import keeper_main  # noqa: E402
import provider_registry  # noqa: E402
import runtime  # noqa: E402
import scheduler  # noqa: E402

PLACEHOLDER_HOSTS = (
    "example.com", "a.example.com", "example.org", "x.example.net",
    "a.example", "a.invalid", "a.internal.test", "a.localhost",
    "placeholder.provider.internal",
    "my-placeholder-host.provider.internal",
    "x.placeholder.internal",
    "replace-me.provider.internal",
    "x.replace-me.internal",
    "your-machine.provider.internal",
    "your_machine.provider.internal",
)
GOOD_HOSTS = (
    "a.provider.internal", "api.provider.internal",
    "localhost", "127.0.0.1", "xn--fa-hia.provider.internal",
    "0x7f.provider.internal", "yourmachine.provider.internal",
    "placeholdr.provider.internal",
    "examplex.provider.internal",
    "my-your-machine.provider.internal",
)

# Format-bad https URLs (host/port/path spellings every
# strict layer must refuse) and format-good ones it must
# accept.  Placeholder hosts are in PLACEHOLDER_HOSTS above.
BAD_URLS = (
    "https://999.1.1.1", "https://0177.0.0.1", "https://0x7f.1",
    "https://127.1", "https://2130706433", "https://a.b.c.123",
    "https://example.0x7f", "https://1.2.x.4",
    "https://api.provider.internal:",
    "https://api.provider.internal:/",
    "https://api.provider.internal:0",
    "https://api.provider.internal:99999",
    "https://api.provider.internal:abc",
    "https://[fe80::1%25eth0]", "https://[fe80::1%eth0]",
    "https://[12345::1]", "https://[2001:db8::1]x",
    "https://" + "a" * 64 + ".provider.internal",
    "https://" + ".".join(["a" * 63] * 5),
    "https://api_host.provider.internal",
    "https://-api.provider.internal",
    "https://api-.provider.internal",
    "https://api..provider.internal",
    "https://%65xample.com",
    "https://faß.provider.internal",
    "https://@api.provider.internal",
    "https://u:p@api.provider.internal",
    "https://api.provider.internal?x=1",
    "https://api.provider.internal?",
    "https://api.provider.internal#frag",
    "https://api.provider.internal\\path",
    "https://api.provider.internal/a/../b",
    "https://api.provider.internal/a//b",
    "https://api.provider.internal/%zz",
    "https://api.provider.internal/<x>",
    "http://api.provider.internal",
    " https://api.provider.internal",
    "https://api.provider.internal ",
    "https://api.provider.internal/" + "a" * 500,
)
GOOD_URLS = (
    "https://api.provider.internal",
    "https://api.provider.internal:8443/prefix",
    "https://api.provider.internal:0443",
    "https://API.Provider.Internal./a;b",
    "https://[2001:db8::1]:8443",
    "https://127.0.0.1:8443",
    "https://localhost:8443",
    "https://a.provider.internal/%2f",
    "https://a.provider.internal/readyz",
    "HTTPS://api.provider.internal",
    "https://api.provider.internal/example",
)

BAD_SECRETS = (
    "placeholder-1234567890", "placeholder1234567890",
    "xx-placeholder-123456", "replace-me-1234567890",
    "replace_me_1234567890", "changeme-1234567890",
    "changeme1234567890", "change-me-1234567890",
    "your-token-1234567890", "your_token_1234567890",
    "xx-your-key-12345678", "example-key-1234567890",
    "todo-12345678901", "todo123456789012", "xxx-123456789012",
    "xxx1234567890123", "tbd-123456789012", "none-12345678901",
    "null-12345678901", "<your-key-123456789>", "${KEY_1234567890}",
    "{{key-1234567890}}", "PLACEHOLDER-1234567890",
    # Template wrapping / half-wrapping (brace group): every
    # layer must refuse these, not only the adapters.
    "{key-12345678901}", "{key-12345678901",
    "key-12345678901}", "key-12345678901>",
)
GOOD_SECRETS = (
    "key-a-not-real-123456",
    "key-a{b}c-123456789",  # inner brace: not template wrapping
    "sk-xxxreplace0123456789",
    "nonexistent-key-123456",
    "a1b2c3d4e5f6a7b8c9d0",
)


def _adapter_bad(module, url):
    try:
        module._validate_base_url(url, allow_http_loopback=False)
        return False
    except module.PlatformUnknownError:
        return True


def _scheduler_bad(url):
    try:
        scheduler._validate_https_url(
            url, "url", allow_placeholder=False)
        return False
    except ValueError:
        return True


class PlaceholderAlignmentTests(unittest.TestCase):
    def test_placeholder_hosts_every_layer(self):
        for host in PLACEHOLDER_HOSTS:
            url = f"https://{host}"
            with self.subTest(host=host):
                self.assertTrue(scheduler._is_placeholder_host(host))
                self.assertTrue(_scheduler_bad(url))
                self.assertTrue(
                    provider_registry.is_placeholder_url(url))
                self.assertFalse(
                    provider_registry._valid_https_url(url))
                self.assertFalse(runtime._valid_https_url(url))
                for module in (instabox_adapter,
                               generic_http_adapter):
                    self.assertTrue(module._is_placeholder(url))
                    self.assertTrue(_adapter_bad(module, url))
                self.assertTrue(keeper_main._is_placeholder(url))
        for host in GOOD_HOSTS:
            url = f"https://{host}"
            with self.subTest(host=host):
                self.assertFalse(scheduler._is_placeholder_host(host))
                self.assertFalse(_scheduler_bad(url))
                self.assertFalse(
                    provider_registry.is_placeholder_url(url))
                self.assertTrue(
                    provider_registry._valid_https_url(url))
                self.assertTrue(runtime._valid_https_url(url))
                for module in (instabox_adapter,
                               generic_http_adapter):
                    self.assertFalse(module._is_placeholder(url))
                    self.assertFalse(_adapter_bad(module, url))
                self.assertFalse(keeper_main._is_placeholder(url))

    def test_url_format_every_layer(self):
        for url in BAD_URLS:
            with self.subTest(url=url):
                self.assertTrue(_scheduler_bad(url))
                self.assertFalse(runtime._valid_https_url(url))
                self.assertFalse(
                    provider_registry._valid_https_url(url))
                for module in (instabox_adapter,
                               generic_http_adapter):
                    self.assertTrue(_adapter_bad(module, url))
                # Entry core: same format口径, minus the
                # 512-char cap (see module docstring).
                if len(url) <= 512:
                    self.assertIsNone(
                        entry_proxy._valid_base_url(url))
        for url in GOOD_URLS:
            with self.subTest(url=url):
                self.assertFalse(_scheduler_bad(url))
                self.assertTrue(runtime._valid_https_url(url))
                self.assertTrue(
                    provider_registry._valid_https_url(url))
                for module in (instabox_adapter,
                               generic_http_adapter):
                    self.assertFalse(_adapter_bad(module, url))
                self.assertIsNotNone(
                    entry_proxy._valid_base_url(url))

    def test_placeholder_secrets_every_layer(self):
        for secret in BAD_SECRETS:
            with self.subTest(secret=secret):
                self.assertTrue(
                    provider_registry.is_placeholder_secret(secret))
                self.assertTrue(
                    runtime._is_placeholder_secret(secret))
                self.assertFalse(runtime._secret_ok(secret))
                for module in (instabox_adapter,
                               generic_http_adapter):
                    self.assertTrue(module._is_placeholder(secret))
                    with self.assertRaises(
                            module.PlatformUnknownError):
                        module._check_secret(secret, "key")
                self.assertTrue(keeper_main._is_placeholder(secret))
        for secret in GOOD_SECRETS:
            with self.subTest(secret=secret):
                self.assertFalse(
                    provider_registry.is_placeholder_secret(secret))
                self.assertFalse(
                    runtime._is_placeholder_secret(secret))
                self.assertTrue(runtime._secret_ok(secret))
                for module in (instabox_adapter,
                               generic_http_adapter):
                    self.assertFalse(module._is_placeholder(secret))
                    self.assertEqual(
                        module._check_secret(secret, "key"), secret)
                self.assertFalse(keeper_main._is_placeholder(secret))

    def _cfg_with_ready(self, ready_url=None, ready_path=None):
        provider = {"type": "instabox"}
        if ready_url is not None:
            provider["ready_url"] = ready_url
        if ready_path is not None:
            provider["ready_path"] = ready_path
        return {"machines": [
            {"id": "machine-a", "role": "service",
             "base_url": "https://a.provider.internal",
             "provider": provider},
            {"id": "machine-b", "role": "service",
             "base_url": "https://b.provider.internal",
             "provider": {"type": "instabox"}}]}

    def test_ready_url_format_and_placeholder(self):
        bad = [f"https://{h}/readyz" for h in PLACEHOLDER_HOSTS]
        bad += [u + "/readyz" if u.endswith("internal") else u
                for u in BAD_URLS]
        bad += [123, True, ["https://a.provider.internal/readyz"]]
        for url in bad:
            with self.subTest(ready_url=url):
                with self.assertRaises(ValueError):
                    provider_registry.specs_from_config(
                        self._cfg_with_ready(ready_url=url))
        for url in GOOD_URLS:
            with self.subTest(ready_url=url):
                specs = provider_registry.specs_from_config(
                    self._cfg_with_ready(ready_url=url))
                self.assertEqual(
                    specs["machine-a"].app_ready_url, url)
        # load_config judges it too (format always,
        # placeholder unless allow_placeholders).
        for url, allow in (
                ("https://placeholder.provider.internal/readyz",
                 False),
                ("https://a.provider.internal:0/readyz", False),
                ("https://a.provider.internal/readyz?x=1", False),
                ("https://placeholder.provider.internal/readyz",
                 True)):
            cfg = self._cfg_with_ready(ready_url=url)
            with tempfile.TemporaryDirectory() as td:
                path = Path(td, "config.json")
                path.write_text(json.dumps(cfg))
                if allow:
                    scheduler.load_config(
                        path, allow_placeholders=True)
                else:
                    with self.assertRaises(ValueError):
                        scheduler.load_config(path)
        # ready_path: same path口径, no endpoint splicing.
        for path in ("/../readyz", "//other/readyz",
                     "/a//readyz", "/readyz?x=1", "/readyz#x",
                     "/readyz\\x", "/%2e%2e/readyz", "readyz", "",
                     # Pure-slash / trailing empty segments:
                     # rstrip("/") must not hide the "//".
                     "//", "///", "/readyz//"):
            with self.subTest(ready_path=path):
                with self.assertRaises(ValueError):
                    provider_registry.specs_from_config(
                        self._cfg_with_ready(ready_path=path))
        # A single root slash / trailing slash stays legal.
        for path in ("/", "/readyz/"):
            specs = provider_registry.specs_from_config(
                self._cfg_with_ready(ready_path=path))
            self.assertEqual(
                specs["machine-a"].ready_path, path)
        # Hand-built spec: the probe itself refuses a
        # placeholder/malformed ready URL before any network.
        for url in ("https://placeholder.provider.internal/readyz",
                    "https://a.localhost/readyz",
                    "https://999.1.1.1/readyz",
                    "https://a.provider.internal:/readyz"):
            spec = provider_registry.ProviderSpec(
                machine_id="machine-a", provider_type="instabox",
                ready_url=url)
            with self.assertRaises(
                    provider_registry.ProviderUnknownError):
                provider_registry.http_ready_probe(spec)

    def test_sentinel_worker_same_tables(self):
        node = shutil.which("node")
        if node is None:
            self.skipTest("node unavailable for JS differential")
        urls = ([f"https://{h}" for h in PLACEHOLDER_HOSTS]
                + list(BAD_URLS) + list(GOOD_URLS)
                + [f"https://{h}" for h in GOOD_HOSTS])
        expected_bad = ([True] * (len(PLACEHOLDER_HOSTS)
                                  + len(BAD_URLS))
                        + [False] * (len(GOOD_URLS)
                                     + len(GOOD_HOSTS)))
        script = """
globalThis.caches = { default: {
  async match() { return null; }, async put() {} } };
const worker = (await import(process.env.WORKER_URL)).default;
let input = "";
for await (const chunk of process.stdin) input += chunk;
const { urls, secrets } = JSON.parse(input);
const kv = { async get() { return null; }, async put() {} };
const machines = (a) => JSON.stringify([
  { id: "machine-a", account: "A", role: "service", baseUrl: a },
  { id: "machine-b", account: "B", role: "service",
    baseUrl: "https://b.provider.internal" }]);
let n = 0;
const health = async (env) => {
  const res = await worker.fetch(
    new Request("https://sentinel.example.test/health", {
      headers: { "cf-connecting-ip": "192.0.2." + (++n % 250) } }),
    env);
  return (await res.json()).configError;
};
const urlErrors = [];
for (const url of urls) {
  urlErrors.push(await health({
    SENTINEL_MODE: "probe_only",
    SENTINEL_TOKEN: "sentinel-token-not-real-1",
    SENTINEL_MACHINES_JSON: machines(url), SENTINEL_KV: kv }));
}
const tokenErrors = [];
const credErrors = [];
for (const secret of secrets) {
  tokenErrors.push(await health({
    SENTINEL_MODE: "probe_only", SENTINEL_TOKEN: secret,
    SENTINEL_MACHINES_JSON:
      machines("https://a.provider.internal"),
    SENTINEL_KV: kv }));
  credErrors.push(await health({
    SENTINEL_MODE: "wake",
    SENTINEL_TOKEN: "sentinel-token-not-real-1",
    SENTINEL_MACHINES_JSON:
      machines("https://a.provider.internal"),
    PROVIDER_API_BASE: "https://api.provider.internal",
    PROVIDER_CREDENTIAL_A: secret,
    PROVIDER_CREDENTIAL_B: "key-b-not-real-123456",
    SENTINEL_KV: kv }));
}
console.log(JSON.stringify({ urlErrors, tokenErrors, credErrors }));
"""
        proc = subprocess.run(
            [node, "--input-type=module", "-e", script],
            input=json.dumps(
                {"urls": urls,
                 "secrets": list(BAD_SECRETS) + list(GOOD_SECRETS)}),
            capture_output=True, text=True, timeout=60,
            env={**os.environ,
                 "WORKER_URL": (ROOT / "sentinel"
                                / "worker.js").as_uri()})
        self.assertEqual(proc.returncode, 0, proc.stderr)
        out = json.loads(proc.stdout.strip())
        self.assertEqual(
            [e == "machines_table_invalid_base_url"
             for e in out["urlErrors"]],
            expected_bad, urls)
        self.assertEqual(
            out["tokenErrors"],
            ["sentinel_token_placeholder"] * len(BAD_SECRETS)
            + [None] * len(GOOD_SECRETS))
        self.assertEqual(
            out["credErrors"],
            ["provider_credential_placeholder_for_account_A"]
            * len(BAD_SECRETS)
            + [None] * len(GOOD_SECRETS))


if __name__ == "__main__":
    unittest.main()
