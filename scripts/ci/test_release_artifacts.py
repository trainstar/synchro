from __future__ import annotations

import gzip
import base64
import hashlib
import importlib.util
import json
import os
import shlex
import subprocess
import sys
import tarfile
import tempfile
import textwrap
import unittest
import zipfile
from pathlib import Path
from unittest import mock

from verification.test_support_environments import invalid_collections, valid_records


REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPT = Path(__file__).parents[1] / "release-artifacts.py"
SPEC = importlib.util.spec_from_file_location("release_artifacts", SCRIPT)
assert SPEC and SPEC.loader
release_artifacts = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(release_artifacts)

VERSION = "1.2.3"
COMMIT = "a" * 40
ROOT_TREE = "b" * 40
GO_TREE = "c" * 40


def elf_x64() -> bytes:
    value = bytearray(64)
    value[:6] = b"\x7fELF\x02\x01"
    value[16:18] = (2).to_bytes(2, "little")
    value[18:20] = (62).to_bytes(2, "little")
    return bytes(value)


def macho_arm64() -> bytes:
    value = bytearray(32)
    value[:4] = b"\xcf\xfa\xed\xfe"
    value[4:8] = (0x0100000C).to_bytes(4, "little")
    value[12:16] = (2).to_bytes(4, "little")
    return bytes(value)


class ReleaseArtifactsTests(unittest.TestCase):
    def test_apple_packages_run_two_at_a_time_longest_first(self) -> None:
        workflow = (REPO_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
        apple = workflow.split("  package-apple:\n", 1)[1].split("    steps:\n", 1)[0]
        strategy = apple.split("    strategy:\n", 1)[1].split("\n    env:", 1)[0]
        self.assertIn("      max-parallel: 2", strategy.splitlines())

        plan = workflow.split("      - name: Plan missing package cells\n", 1)[1].split("\n      - name:", 1)[0]
        command = textwrap.dedent(plan.split("        run: |\n", 1)[1])
        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary) / "outputs"
            subprocess.run(
                ["bash", "-ec", command], cwd=REPO_ROOT, check=True, timeout=10,
                env={**os.environ, "MODE": "normal", "GITHUB_OUTPUT": str(output)},
            )
            values = dict(line.split("=", 1) for line in output.read_text(encoding="utf-8").splitlines())
        cells = json.loads(values["apple_matrix"])["include"]
        self.assertEqual([cell["cell"] for cell in cells], [
            "SUP-RN-IOS-CURRENT-001", "SUP-RN-IOS-MIN-001", "SUP-IOS-MIN-001", "SUP-IOS-CURRENT-001",
        ])

    def test_apple_startup_retains_only_sanitized_failure_diagnostic(self) -> None:
        workflow = (REPO_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
        step = workflow.split("      - name: Start local Apple fixture\n        run: |\n", 1)[1]
        run = textwrap.dedent(step.split("\n      - name:", 1)[0])
        passwords = {role: f"{role.lower()}-password:/ @?#%+" for role in (
            "ADMIN", "ADAPTER", "OBSERVER", "WORKER", "OPERATOR",
        )}
        encoded = {role: f"{role.lower()}-password%3A%2F%20%40%3F%23%25%2B" for role in passwords}
        adapter_url = "postgres://fixture:" + encoded["ADAPTER"] + "@127.0.0.1:5432/fixture"
        encoded_url = (
            "postgres%3A%2F%2Ffixture%3Aadapter-password%253A%252F%2520%2540%253F%2523%2525%252B"
            "%40127.0.0.1%3A5432%2Ffixture"
        )
        jwt_secret = "jwt-head-" + "j" * 17000 + "-jwt-private-tail:/ @?#%+"
        encoded_jwt = "jwt-head-" + "j" * 17000 + "-jwt-private-tail%3A%2F%20%40%3F%23%25%2B"
        sentinels = [adapter_url, encoded_url, jwt_secret, encoded_jwt, *passwords.values(), *encoded.values()]
        log = "discarded diagnostic prefix\n" + "f" * 17000 + "\n" + "\n".join(sentinels) + "\nADAPTER_ERROR_MARKER\n"
        for mode, status in (("failure", 47), ("success", 0), ("missing-log", 47), ("missing-secret", 47)):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                attach = root / ".ignore/r2/tmp/local-postgres"
                attach.mkdir(parents=True)
                assignments = []
                for role, secret in passwords.items():
                    path = attach / f"{role.lower()}.password"
                    path.write_text(secret + "\n", encoding="utf-8")
                    assignments.append(f"SYNCHRO_CONFORMANCE_{role}_PASSWORD_FILE={shlex.quote(str(path))}")
                jwt_path = attach / "jwt.secret"
                jwt_path.write_text(jwt_secret + "\n", encoding="utf-8")
                assignments.append(f"SYNCHRO_CONFORMANCE_JWT_SECRET_FILE={shlex.quote(str(jwt_path))}")
                (attach / "attach.env").write_text("\n".join(assignments) + "\n", encoding="utf-8")
                (attach / "postgres.url").write_text(adapter_url + "\n", encoding="utf-8")
                runner_temp = root / "runner-temp"
                runner_temp.mkdir()
                bin_dir = root / "bin"
                bin_dir.mkdir()
                make = bin_dir / "make"
                make.write_text(
                    "#!/usr/bin/env python3\n"
                    "import os, sys\nfrom pathlib import Path\n"
                    "if sys.argv[1:] == ['local-postgres-start']:\n    raise SystemExit(0)\n"
                    "if sys.argv[1] != 'synchrod-pg-test-start':\n    raise SystemExit(99)\n"
                    "arguments = dict(value.split('=', 1) for value in sys.argv[2:])\n"
                    "if arguments.get('CLIENT_DATASET') != '1':\n    raise SystemExit(99)\n"
                    "log = Path(arguments.get('SYNCHROD_PG_LOG_FILE', '.synchrod-pg-test.log'))\n"
                    f"if {mode!r} != 'missing-log':\n    log.write_text({log!r}, encoding='utf-8')\n"
                    f"if {mode!r} == 'missing-secret':\n    Path(os.environ['SYNCHRO_CONFORMANCE_OBSERVER_PASSWORD_FILE']).unlink()\n"
                    f"raise SystemExit({status})\n",
                    encoding="utf-8",
                )
                make.chmod(0o700)
                environment = {
                    **os.environ, "PATH": str(bin_dir) + os.pathsep + os.environ["PATH"],
                    "GITHUB_WORKSPACE": str(root), "GITHUB_ENV": str(root / "github.env"),
                    "RUNNER_TEMP": str(runner_temp),
                    "SYNCHRO_DISPATCH_ADAPTER_PYTHONPATH": str(runner_temp / "synchro-dispatch-adapter"),
                }
                result = subprocess.run(
                    ["bash", "-c", run], cwd=root, env=environment,
                    capture_output=True, text=True, check=False, timeout=10,
                )
                self.assertEqual(result.returncode, status, result.stderr)
                masks = ["::add-mask::" + adapter_url, "::add-mask::" + jwt_secret]
                mask_commands = [line for line in result.stdout.splitlines() if line.startswith("::add-mask::")]
                self.assertEqual(mask_commands, masks)
                other_stdout = "\n".join(line for line in result.stdout.splitlines() if line not in masks)
                for secret in sentinels:
                    self.assertNotIn(secret, result.stderr)
                    self.assertNotIn(secret, other_stdout)
                self.assertFalse((root / "dist/package-evidence").exists())
                if mode == "failure":
                    self.assertIn("ADAPTER_ERROR_MARKER", result.stderr)
                    self.assertIn("[REDACTED]", result.stderr)
                    self.assertNotIn("jwt-private-tail", result.stderr)
                    self.assertNotIn("discarded diagnostic prefix", result.stderr)
                    self.assertLessEqual(len(result.stderr), 16384)
                    self.assertTrue((runner_temp / "synchrod-pg-apple-startup.log").is_file())
                elif mode == "success":
                    self.assertEqual(result.stderr, "")
                else:
                    self.assertEqual(result.stderr, "Apple fixture diagnostic unavailable.\n")

    def test_apple_fixture_uses_dispatch_adapter_controller_with_safe_path(self) -> None:
        workflow = (REPO_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
        loader = textwrap.dedent(workflow.split(
            "      - name: Load immutable dispatch adapter controller\n        run: |\n", 1,
        )[1].split("\n      - name:", 1)[0])
        startup = textwrap.dedent(workflow.split(
            "      - name: Start local Apple fixture\n        run: |\n", 1,
        )[1].split("\n      - name:", 1)[0])
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / "scripts/ci/adapter_process.py"
            source.parent.mkdir(parents=True)
            source.write_text((REPO_ROOT / "scripts/ci/adapter_process.py").read_text(encoding="utf-8"), encoding="utf-8")
            subprocess.run(["git", "init", "--quiet"], cwd=root, check=True, timeout=10)
            subprocess.run(["git", "add", "scripts/ci/adapter_process.py"], cwd=root, check=True, timeout=10)
            subprocess.run(
                ["git", "-c", "user.name=release-test", "-c", "user.email=release-test@example.invalid", "commit", "--quiet", "-m", "reviewed controller"],
                cwd=root, check=True, timeout=10,
            )
            dispatch_commit = subprocess.run(
                ["git", "rev-parse", "HEAD"], cwd=root, check=True, capture_output=True, text=True, timeout=10,
            ).stdout.strip()
            attach = root / ".ignore/r2/tmp/local-postgres"
            attach.mkdir(parents=True)
            (attach / "attach.env").write_text(
                "SYNCHRO_CONFORMANCE_JWT_SECRET_FILE=" + shlex.quote(str(attach / "jwt.secret")) + "\n",
                encoding="utf-8",
            )
            (attach / "jwt.secret").write_text("private-jwt\n", encoding="utf-8")
            (attach / "postgres.url").write_text("postgres://private-url\n", encoding="utf-8")
            runner_temp = root / "runner-temp"
            runner_temp.mkdir()
            bin_dir = root / "bin"
            bin_dir.mkdir()
            make = bin_dir / "make"
            make.write_text(
                "#!/usr/bin/env python3\n"
                "import os, subprocess, sys\n"
                "from pathlib import Path\n"
                "if sys.argv[1:] == ['local-postgres-start']:\n    raise SystemExit(0)\n"
                "if sys.argv[1] != 'synchrod-pg-test-start':\n    raise SystemExit(99)\n"
                "os.environ['SYNCHROD_ADAPTER_PID_FILE'] = str(Path(os.environ['RUNNER_TEMP']) / 'absent-owner.json')\n"
                "raise SystemExit(subprocess.run(['python3', '-m', 'scripts.ci.adapter_process', 'stop'], env=os.environ, timeout=10).returncode)\n",
                encoding="utf-8",
            )
            make.chmod(0o700)
            github_env = root / "github.env"
            environment = {
                **os.environ, "PATH": str(bin_dir) + os.pathsep + os.environ["PATH"],
                "GITHUB_WORKSPACE": str(root), "GITHUB_ENV": str(github_env),
                "RUNNER_TEMP": str(runner_temp), "GITHUB_SHA": dispatch_commit, "PYTHONPATH": str(root),
            }
            rejects_snapshot = subprocess.run(
                ["bash", "-c", loader.replace('PYTHONPATH="$runtime:$GITHUB_WORKSPACE"', 'PYTHONPATH="$GITHUB_WORKSPACE"')],
                cwd=root, env=environment, capture_output=True, text=True, check=False, timeout=10,
            )
            self.assertNotEqual(rejects_snapshot.returncode, 0)
            self.assertIn("dispatch adapter controller mismatch", rejects_snapshot.stderr)
            source.write_text("raise SystemExit('candidate controller selected')\n", encoding="utf-8")
            loaded = subprocess.run(
                ["bash", "-c", loader], cwd=root, env=environment, capture_output=True, text=True, check=False, timeout=10,
            )
            self.assertEqual(loaded.returncode, 0, loaded.stderr)
            runtime = runner_temp / "synchro-dispatch-adapter"
            self.assertIn(f"SYNCHRO_DISPATCH_ADAPTER_PYTHONPATH={runtime}", github_env.read_text(encoding="utf-8"))
            environment["SYNCHRO_DISPATCH_ADAPTER_PYTHONPATH"] = str(runtime)
            selected = subprocess.run(
                ["bash", "-c", startup], cwd=root, env=environment, capture_output=True, text=True, check=False, timeout=10,
            )
            self.assertEqual(selected.returncode, 0, selected.stderr)
            without_safe_path = startup.replace("PYTHONSAFEPATH=1 ", "", 1)
            omitted_safe_path = subprocess.run(
                ["bash", "-c", without_safe_path], cwd=root, env=environment,
                capture_output=True, text=True, check=False, timeout=10,
            )
            self.assertNotEqual(omitted_safe_path.returncode, 0)
            self.assertIn("candidate controller selected", omitted_safe_path.stderr)
            without_runtime_path = startup.replace(
                'PYTHONPATH="$SYNCHRO_DISPATCH_ADAPTER_PYTHONPATH:$GITHUB_WORKSPACE"', 'PYTHONPATH="$GITHUB_WORKSPACE"',
            )
            omitted_runtime_path = subprocess.run(
                ["bash", "-c", without_runtime_path], cwd=root, env=environment,
                capture_output=True, text=True, check=False, timeout=10,
            )
            self.assertNotEqual(omitted_runtime_path.returncode, 0)
            self.assertIn("candidate controller selected", omitted_runtime_path.stderr)

    def test_make_build_targets_preserve_absolute_output_paths(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for target, variable, value, output in (
                ("build", "BINARY", str(root / "synchrod-pg"), root / "synchrod-pg"),
                ("build-seed", "SEED_BINARY", str(root / "synchro-seed"), root / "synchro-seed"),
                (
                    "build-local-postgres",
                    "LOCAL_POSTGRES_BINARY",
                    "dist/release-provisioner/synchro-local-postgres",
                    REPO_ROOT / "dist/release-provisioner/synchro-local-postgres",
                ),
            ):
                result = subprocess.run(
                    ["make", "--dry-run", target, f"{variable}={value}"],
                    cwd=REPO_ROOT,
                    check=True,
                    capture_output=True,
                    text=True,
                )
                self.assertIn(f'-o "{output}"', result.stdout)
                self.assertNotIn(f"../../{output}", result.stdout)

    def test_local_postgres_start_requires_verified_prebuilt_binary(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            witness = root / "provisioner-witness"
            go_witness = root / "go-witness"
            bin_dir = root / "bin"
            bin_dir.mkdir()
            go = bin_dir / "go"
            go.write_text(
                "#!/bin/sh\n"
                "printf '%s\\n' \"$*\" >> \"$GO_WITNESS\"\n"
                "if [ \"$1\" = mod ]; then exit 0; fi\n"
                "exit 47\n",
                encoding="utf-8",
            )
            go.chmod(0o700)
            provisioner = root / "synchro-local-postgres"
            provisioner.write_text(
                "#!/usr/bin/env python3\n"
                "import sys\n"
                "from pathlib import Path\n"
                "arguments = dict(zip(sys.argv[2::2], sys.argv[3::2]))\n"
                "if sys.argv[1:] and sys.argv[1] == 'start':\n"
                "    Path(arguments['--url-file']).write_text('postgres://fixture\\n', encoding='utf-8')\n"
                "    Path(arguments['--attach-environment-file']).write_text('', encoding='utf-8')\n"
                f"    Path({str(witness)!r}).write_text('start\\n', encoding='utf-8')\n"
                "    raise SystemExit(0)\n"
                "if sys.argv[1:] and sys.argv[1] == 'prepare':\n"
                f"    Path({str(witness)!r}).write_text('prepare\\n', encoding='utf-8')\n"
                "    raise SystemExit(47)\n"
                "raise SystemExit(99)\n",
                encoding="utf-8",
            )
            provisioner.chmod(0o700)
            original_provisioner = provisioner.read_bytes()
            adapter = root / "adapter/synchrod-pg"
            adapter.parent.mkdir()
            adapter.write_text("adapter\n", encoding="utf-8")
            adapter.chmod(0o700)
            extension = root / "extension"
            extension.mkdir()
            pg_bin = root / "pg-bin"
            pg_bin.mkdir()
            initdb = pg_bin / "initdb"
            initdb.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            initdb.chmod(0o700)
            state = root / "state"
            common = [
                "make", "--no-print-directory", "local-postgres-start",
                f"LOCAL_POSTGRES_BINARY={provisioner}",
                f"CONFORMANCE_ADAPTER_ARTIFACT_DIR={adapter.parent}",
                f"CONFORMANCE_EXTENSION_ARTIFACT={extension}",
                f"PGRX_PG_BIN_DIR={pg_bin}",
                f"LOCAL_POSTGRES_STATE_DIR={state}",
                f"LOCAL_POSTGRES_PID_FILE={state / 'postgres.pid'}",
                f"LOCAL_POSTGRES_LOG_FILE={state / 'postgres.log'}",
                f"LOCAL_POSTGRES_URL_FILE={state / 'postgres.url'}",
                f"LOCAL_POSTGRES_ATTACH_ENV_FILE={state / 'attach.env'}",
            ]
            environment = {
                **os.environ,
                "PATH": str(bin_dir) + os.pathsep + os.environ["PATH"],
                "GO_WITNESS": str(go_witness),
            }
            expected = hashlib.sha256(provisioner.read_bytes()).hexdigest()
            default = subprocess.run(
                common, cwd=REPO_ROOT, env=environment,
                capture_output=True, text=True, check=False, timeout=10,
            )
            self.assertNotEqual(default.returncode, 0)
            self.assertIn("build", go_witness.read_text(encoding="utf-8"))
            self.assertFalse(witness.exists())

            go_witness.unlink()
            valid = subprocess.run(
                [*common, f"LOCAL_POSTGRES_BINARY_SHA256={expected}"], cwd=REPO_ROOT, env=environment,
                capture_output=True, text=True, check=False, timeout=10,
            )
            self.assertEqual(valid.returncode, 0, valid.stderr)
            self.assertEqual(witness.read_text(encoding="utf-8"), "start\n")
            self.assertFalse(go_witness.exists())

            witness.unlink()
            provisioner.write_bytes(provisioner.read_bytes() + b"# changed\n")
            changed = subprocess.run(
                [*common, f"LOCAL_POSTGRES_BINARY_SHA256={expected}"], cwd=REPO_ROOT, env=environment,
                capture_output=True, text=True, check=False, timeout=10,
            )
            self.assertNotEqual(changed.returncode, 0)
            self.assertIn("checksum mismatch", changed.stderr)
            self.assertFalse(witness.exists())
            self.assertFalse(go_witness.exists())

            provisioner.write_bytes(original_provisioner)
            provisioner.chmod(0o700)

            missing = subprocess.run(
                [*common, f"LOCAL_POSTGRES_BINARY={root / 'missing'}", f"LOCAL_POSTGRES_BINARY_SHA256={expected}"],
                cwd=REPO_ROOT, env=environment, capture_output=True, text=True, check=False, timeout=10,
            )
            self.assertNotEqual(missing.returncode, 0)
            self.assertIn("is unavailable", missing.stderr)
            self.assertFalse(witness.exists())
            self.assertFalse(go_witness.exists())

            overlay = root / "Makefile"
            build_witness = root / "build-witness"
            overlay.write_text(
                ".PHONY: build build-seed verify-rn-seed\n"
                "build build-seed verify-rn-seed:\n\t@printf '%s\\n' build > \"$(BUILD_WITNESS)\"\n",
                encoding="utf-8",
            )
            client = [
                "make", "--no-print-directory", "-f", "Makefile", "-f", str(overlay), "synchrod-pg-test-start",
                f"LOCAL_POSTGRES_BINARY={provisioner}", f"LOCAL_POSTGRES_BINARY_SHA256={expected}",
                f"SYNCHROD_PG_PID_FILE={root / 'adapter.pid'}", f"SYNCHROD_PG_LOG_FILE={root / 'adapter.log'}",
                f"BUILD_WITNESS={build_witness}",
                "ADAPTER_TEST_URL=postgres://fixture",
            ]
            prepared = subprocess.run(
                client, cwd=REPO_ROOT, env=environment,
                capture_output=True, text=True, check=False, timeout=10,
            )
            self.assertNotEqual(prepared.returncode, 0)
            self.assertTrue(build_witness.exists())
            self.assertEqual(witness.read_text(encoding="utf-8"), "prepare\n")
            self.assertFalse(go_witness.exists())

            witness.unlink()
            build_witness.unlink()
            invalid = subprocess.run(
                [*client, "LOCAL_POSTGRES_BINARY_SHA256=not-a-digest"], cwd=REPO_ROOT, env=environment,
                capture_output=True, text=True, check=False, timeout=10,
            )
            self.assertNotEqual(invalid.returncode, 0)
            self.assertIn("must be a lowercase SHA-256 digest", invalid.stderr)
            self.assertFalse(witness.exists())
            self.assertFalse(build_witness.exists())
            self.assertFalse(go_witness.exists())

    def test_apple_provisioner_verifies_artifact_identity_before_start(self) -> None:
        workflow = (REPO_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
        build = workflow.split("      - name: Build exact server payloads and provisioners\n        run: |\n", 1)[1].split(
            "\n      - uses:", 1,
        )[0]
        self.assertIn("GOOS=darwin GOARCH=arm64 CGO_ENABLED=0 make build-local-postgres", build)
        self.assertIn("git rev-parse HEAD > dist/release-provisioner-darwin-arm64/source.commit", build)
        self.assertIn("synchro-local-postgres.sha256", build)
        apple = workflow.split("  package-apple:\n", 1)[1]
        self.assertIn("name: release-provisioner-darwin-arm64", apple)
        self.assertIn("run-id: ${{ needs.seal.outputs.artifact_run_id }}", apple)
        verification = textwrap.dedent(apple.split(
            "      - name: Verify Darwin provisioner\n        env:\n", 1,
        )[1].split("\n      - name:", 1)[0].split("        run: |\n", 1)[1])
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "tracked").write_text("candidate\n", encoding="utf-8")
            subprocess.run(["git", "init", "--quiet"], cwd=root, check=True, timeout=10)
            subprocess.run(["git", "add", "tracked"], cwd=root, check=True, timeout=10)
            subprocess.run(
                ["git", "-c", "user.name=release-test", "-c", "user.email=release-test@example.invalid", "commit", "--quiet", "-m", "candidate"],
                cwd=root, check=True, timeout=10,
            )
            source = subprocess.run(
                ["git", "rev-parse", "HEAD"], cwd=root, check=True, capture_output=True, text=True, timeout=10,
            ).stdout.strip()
            artifact = root / "dist/release-provisioner-darwin-arm64"
            artifact.mkdir(parents=True)
            provisioner = artifact / "synchro-local-postgres"
            provisioner.write_bytes(macho_arm64())
            provisioner.chmod(0o700)
            (artifact / "source.commit").write_text(source + "\n", encoding="ascii")
            checksum = artifact / "synchro-local-postgres.sha256"
            checksum.write_text(hashlib.sha256(provisioner.read_bytes()).hexdigest() + "\n", encoding="ascii")
            environment = {
                **os.environ,
                "GITHUB_WORKSPACE": str(root),
                "GITHUB_ENV": str(root / "github.env"),
                "EXPECTED_SOURCE_COMMIT": source,
            }
            valid = subprocess.run(
                ["bash", "-c", verification], cwd=root, env=environment,
                capture_output=True, text=True, check=False, timeout=10,
            )
            self.assertEqual(valid.returncode, 0, valid.stderr)
            selected = (root / "github.env").read_text(encoding="utf-8")
            self.assertIn(f"LOCAL_POSTGRES_BINARY={provisioner}", selected)
            self.assertIn("LOCAL_POSTGRES_BINARY_SHA256=", selected)

            provisioner.write_bytes(macho_arm64() + b"changed")
            changed = subprocess.run(
                ["bash", "-c", verification], cwd=root, env=environment,
                capture_output=True, text=True, check=False, timeout=10,
            )
            self.assertNotEqual(changed.returncode, 0)
            self.assertIn("checksum mismatch", changed.stderr)

            provisioner.write_bytes(macho_arm64())
            checksum.write_text(hashlib.sha256(provisioner.read_bytes()).hexdigest() + "\n", encoding="ascii")
            (artifact / "source.commit").write_text("f" * 40 + "\n", encoding="ascii")
            wrong_source = subprocess.run(
                ["bash", "-c", verification], cwd=root, env=environment,
                capture_output=True, text=True, check=False, timeout=10,
            )
            self.assertNotEqual(wrong_source.returncode, 0)
            self.assertIn("does not match the candidate", wrong_source.stderr)

            (artifact / "source.commit").write_text(source + "\n", encoding="ascii")
            wrong_platform = bytearray(macho_arm64())
            wrong_platform[4:8] = (0x01000007).to_bytes(4, "little")
            provisioner.write_bytes(wrong_platform)
            checksum.write_text(hashlib.sha256(provisioner.read_bytes()).hexdigest() + "\n", encoding="ascii")
            invalid_platform = subprocess.run(
                ["bash", "-c", verification], cwd=root, env=environment,
                capture_output=True, text=True, check=False, timeout=10,
            )
            self.assertNotEqual(invalid_platform.returncode, 0)
            self.assertIn("not a Mach-O arm64 executable", invalid_platform.stderr)

    def write_inventory(self, root: Path) -> Path:
        artifacts = [
            self.file_artifact("PG", "pg-extension", "server", "extension/extension-{version}.tar.gz", "artifacts/extension-{version}.tar.gz"),
            self.file_artifact("ADAPTER", "adapter", "server", "adapter/adapter-{version}", "artifacts/adapter-{version}"),
            self.file_artifact("SEED", "seed-tool", "server", "seed/seed-{version}", "artifacts/seed-{version}"),
            {
                "id": "ARTDEF-GO-001", "role": "go-module", "name": "Go", "visibility": "public", "kind": "source",
                "source_path": "api/go", "source_tag_template": "api/go/v{version}", "destination_template": "go:{version}",
            },
            {
                "id": "ARTDEF-SWIFT-001", "role": "swift-spm", "name": "Swift", "visibility": "public", "kind": "source",
                "source_path": "repo-root", "source_tag_template": "v{version}", "destination_template": "swift:{version}",
            },
            {
                "id": "ARTDEF-POD-001", "role": "cocoapods", "name": "Pod", "visibility": "public", "kind": "source",
                "source_path": "repo-root", "source_tag_template": "v{version}", "destination_template": "pod:{version}",
            },
            self.file_artifact("MAVEN", "kotlin-maven", "packages", "maven/maven-{version}.zip", "artifacts/maven-{version}.zip"),
            self.file_artifact("NPM", "react-native-npm", "packages", "npm/npm-{version}.tgz", "artifacts/npm-{version}.tgz"),
            {"id": "ARTDEF-INTERNAL-001", "role": "portable-seed", "name": "Internal", "visibility": "internal", "kind": "verification"},
        ]
        path = root / "inventory.json"
        path.write_text(json.dumps({"schema_version": 1, "release": VERSION, "artifacts": artifacts}), encoding="utf-8")
        return path

    def file_artifact(self, suffix: str, role: str, stage_root: str, staging: str, released: str) -> dict[str, str]:
        return {
            "id": f"ARTDEF-{suffix}-001", "role": role, "name": suffix, "visibility": "public", "kind": "file",
            "stage_root": stage_root, "staging_path_template": staging, "release_path_template": released,
            "destination_template": f"destination-{suffix.lower()}:{{version}}",
        }

    def make_extension(
        self, source: Path, output: Path, unsafe: bool = False, update_scripts: tuple[tuple[str, str], ...] = (),
    ) -> None:
        library = source / "lib/synchro_pg.so"
        control = source / "share/extension/synchro_pg.control"
        sql = source / f"share/extension/synchro_pg--{VERSION}.sql"
        for path, data in ((library, elf_x64()), (control, f"default_version = '{VERSION}'\n".encode()), (sql, b"-- install\n")):
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(data)
        records = [
            {"path": "lib/synchro_pg.so", "destination": "pkglibdir/synchro_pg.so", "sha256": release_artifacts.file_sha256(library)},
            {"path": "share/extension/synchro_pg.control", "destination": "sharedir/extension/synchro_pg.control", "sha256": release_artifacts.file_sha256(control)},
            {"path": f"share/extension/synchro_pg--{VERSION}.sql", "destination": f"sharedir/extension/synchro_pg--{VERSION}.sql", "sha256": release_artifacts.file_sha256(sql)},
        ]
        for relative, destination in update_scripts:
            path = source / relative
            path.write_bytes(f"-- update {relative}\n".encode())
            records.append({"path": relative, "destination": destination, "sha256": release_artifacts.file_sha256(path)})
        manifest = source / "artifact-manifest.json"
        manifest.write_text(json.dumps({"format": "synchro-pg18-extension-bundle-v1", "postgresql_major": 18, "postgresql_version": "18.3", "files": records}), encoding="utf-8")
        (source / "artifact-manifest.json.sha256").write_text(release_artifacts.file_sha256(manifest) + "\n", encoding="ascii")
        release_artifacts.archive_extension(source, output)
        if unsafe:
            with output.open("wb") as output_stream:
                with gzip.GzipFile(filename="", mode="wb", fileobj=output_stream, mtime=0) as compressed:
                    with tarfile.open(fileobj=compressed, mode="w") as archive:
                        info = tarfile.TarInfo("../escape")
                        info.size = 1
                        import io
                        archive.addfile(info, io.BytesIO(b"x"))

    def write_maven_repository(
        self,
        source: Path,
        pom_version: str = VERSION,
        missing_signature: str = "",
        licenses: int = 1,
        developers: int = 1,
    ) -> None:
        base = source / f"fit/trainstar/synchro/{VERSION}/synchro-{VERSION}"
        for suffix in (".pom", ".aar", ".module", "-sources.jar", "-javadoc.jar"):
            payload = Path(str(base) + suffix)
            payload.parent.mkdir(parents=True, exist_ok=True)
            data = suffix + "\n"
            if suffix == ".pom":
                license_entry = "<license><name>MIT License</name><url>https://opensource.org/licenses/MIT</url></license>"
                developer_entry = "<developer><id>trainstar</id><name>Trainstar</name></developer>"
                data = (
                    "<project xmlns=\"http://maven.apache.org/POM/4.0.0\">"
                    f"<groupId>fit.trainstar</groupId><artifactId>synchro</artifactId><version>{pom_version}</version>"
                    f"<licenses>{license_entry * licenses}</licenses>"
                    f"<developers>{developer_entry * developers}</developers>"
                    "</project>\n"
                )
            elif suffix == ".module":
                data = json.dumps({"formatVersion": "1.1", "component": {"group": "fit.trainstar", "module": "synchro", "version": VERSION}}) + "\n"
            payload.write_bytes(data.encode())
            if suffix != missing_signature:
                packet = b"\xc2\x08fixture!"
                armored = "\n".join([
                    "-----BEGIN PGP SIGNATURE-----", "", base64.b64encode(packet).decode("ascii"),
                    "=" + base64.b64encode(release_artifacts.crc24(packet)).decode("ascii"),
                    "-----END PGP SIGNATURE-----", "",
                ])
                Path(str(payload) + ".asc").write_text(armored, encoding="ascii")
        metadata = source / "fit/trainstar/synchro/maven-metadata.xml"
        metadata.write_text(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"
            "<metadata><groupId>fit.trainstar</groupId><artifactId>synchro</artifactId>"
            f"<versioning><latest>{VERSION}</latest><release>{VERSION}</release>"
            f"<versions><version>{VERSION}</version></versions>"
            "<lastUpdated>20260917070720</lastUpdated></versioning></metadata>\n",
            encoding="utf-8",
        )
        for suffix, algorithm in (
            (".md5", "md5"),
            (".sha1", "sha1"),
            (".sha256", "sha256"),
            (".sha512", "sha512"),
        ):
            Path(str(metadata) + suffix).write_text(
                hashlib.new(algorithm, metadata.read_bytes()).hexdigest() + "\n",
                encoding="ascii",
            )

    def make_maven(self, source: Path, output: Path, pom_version: str = VERSION, missing_signature: str = "") -> None:
        self.write_maven_repository(source, pom_version, missing_signature)
        release_artifacts.prepare_maven_repository(source, VERSION)
        release_artifacts.archive_maven(source, output, VERSION)

    def make_npm(self, output: Path, version: str = VERSION) -> None:
        output.parent.mkdir(parents=True, exist_ok=True)
        with output.open("wb") as output_stream:
            with gzip.GzipFile(filename="", mode="wb", fileobj=output_stream, mtime=0) as compressed:
                with tarfile.open(fileobj=compressed, mode="w") as archive:
                    data = json.dumps({"name": "@trainstar/synchro-react-native", "version": version}).encode()
                    info = tarfile.TarInfo("package/package.json")
                    info.size = len(data)
                    import io
                    archive.addfile(info, io.BytesIO(data))

    def make_fixture(
        self, root: Path, *, unsafe_extension: bool = False, npm_version: str = VERSION,
        commit: str = COMMIT, root_tree: str = ROOT_TREE,
    ) -> dict[str, object]:
        inventory = self.write_inventory(root)
        matrix = root / "support-matrix.json"
        matrix.write_text(json.dumps({"cells": [
            *({"id": record["id"], "policy": "required"} for record in valid_records()),
            {"id": "SUP-OLD-001", "policy": "excluded"},
        ]}), encoding="utf-8")
        support = root / "support.json"
        support.write_text(json.dumps(valid_records()), encoding="utf-8")
        repo = root / "repo"
        for relative in release_artifacts.DEPENDENCY_INPUTS:
            path = repo / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(relative + "\n", encoding="utf-8")
        server = root / "server"
        extension = server / f"extension/extension-{VERSION}.tar.gz"
        extension.parent.mkdir(parents=True)
        self.make_extension(root / "extension-source", extension, unsafe_extension)
        executable_paths = []
        for relative in (f"adapter/adapter-{VERSION}", f"seed/seed-{VERSION}"):
            path = server / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(elf_x64())
            path.chmod(0o755)
            executable_paths.append(relative)
        metadata = {
            "schema_version": 1,
            "source_commit": commit,
            "binaries": [
                {"staging_path": relative, "format": "ELF64", "machine": "x86-64", "dependencies": {"tool": "ldd", "exit_code": 0, "output": ["fixture.so"]}}
                for relative in executable_paths
            ],
        }
        (server / release_artifacts.SERVER_METADATA_NAME).write_text(json.dumps(metadata), encoding="utf-8")
        packages = root / "packages"
        maven = packages / f"maven/maven-{VERSION}.zip"
        maven.parent.mkdir(parents=True)
        self.make_maven(root / "maven-source", maven)
        npm = packages / f"npm/npm-{VERSION}.tgz"
        self.make_npm(npm, npm_version)
        (packages / release_artifacts.PACKAGE_METADATA_NAME).write_text(json.dumps({"schema_version": 1, "source_commit": commit}), encoding="utf-8")
        payloads = [extension, server / executable_paths[0], server / executable_paths[1], maven, npm]
        sbom = root / "external.spdx.json"
        sbom.write_text(json.dumps({
            "spdxVersion": "SPDX-2.3", "dataLicense": "CC0-1.0", "SPDXID": "SPDXRef-DOCUMENT",
            "name": "fixture", "documentNamespace": "https://example.invalid/sbom/fixture",
            "creationInfo": {"created": "2026-09-14T00:00:00Z", "creators": ["Tool: fixture"]},
            "files": [{"fileName": path.name, "checksums": [{"algorithm": "SHA256", "checksumValue": release_artifacts.file_sha256(path)}]} for path in payloads],
        }), encoding="utf-8")
        release_dir = root / f"release-{VERSION}-{commit}"
        return {
            "release_dir": release_dir, "version": VERSION, "source_commit": commit, "inventory_path": inventory,
            "support_matrix": matrix, "support_resolution": support, "server_dir": server, "packages_dir": packages,
            "sbom": sbom, "repo_root": repo, "source_trees": {"repo-root": root_tree, "api/go": GO_TREE},
            "candidate_ci_run_id": "12345", "candidate_ci_run_attempt": 2,
            "build_run_id": "67890", "build_run_attempt": 3,
        }

    def seal(self, root: Path, **fixture_options: object) -> tuple[Path, dict[str, object]]:
        arguments = self.make_fixture(root, **fixture_options)
        release_artifacts.stage_release(**arguments)
        return arguments["release_dir"], arguments

    def rewrite_sums(self, release_dir: Path) -> None:
        files = sorted(path.relative_to(release_dir).as_posix() for path in release_dir.rglob("*") if path.is_file() and path.name != release_artifacts.CHECKSUMS_NAME)
        (release_dir / release_artifacts.CHECKSUMS_NAME).write_text("".join(f"{release_artifacts.file_sha256(release_dir / item)}  {item}\n" for item in files), encoding="utf-8")

    def test_stage_and_verify_exact_distribution(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            arguments = self.make_fixture(Path(directory))
            for root in (arguments["server_dir"], arguments["packages_dir"]):
                for path in root.rglob("*"):
                    if path.is_file():
                        path.chmod(0o644)
            release_artifacts.stage_release(**arguments)
            release_dir = arguments["release_dir"]
            for path in release_dir.rglob("*"):
                if path.is_file():
                    path.chmod(0o644)
            records = release_artifacts.verify_release(release_dir, VERSION, arguments["inventory_path"], arguments["support_matrix"], COMMIT)
            self.assertEqual(len(records), 5)
            for record in records:
                self.assertFalse(os.access(release_dir / record["path"], os.X_OK))
            files = sorted(path.relative_to(release_dir).as_posix() for path in release_dir.rglob("*") if path.is_file())
            self.assertEqual(files, [
                "SHA256SUMS", f"artifacts/adapter-{VERSION}", f"artifacts/extension-{VERSION}.tar.gz",
                f"artifacts/maven-{VERSION}.zip", f"artifacts/npm-{VERSION}.tgz", f"artifacts/seed-{VERSION}",
                "release-manifest.json", "sbom.spdx.json",
            ])
            manifest = json.loads((release_dir / release_artifacts.MANIFEST_NAME).read_text(encoding="utf-8"))
            self.assertNotIn("sha256", manifest)
            self.assertEqual(manifest["source"]["source_tags"], [f"api/go/v{VERSION}", f"v{VERSION}"])
            self.assertEqual(manifest["candidate_ci"]["workflow_path"], ".github/workflows/ci.yml")
            self.assertEqual(manifest["candidate_ci"]["run_id"], "12345")
            self.assertEqual(manifest["build"]["workflow_path"], ".github/workflows/release.yml")
            self.assertEqual(manifest["build"]["run_id"], "67890")
            self.assertEqual(manifest["provenance"]["workflow_path"], ".github/workflows/release.yml")
            self.assertEqual(manifest["resolved_support_cells"], sorted(valid_records(), key=lambda record: record["id"]))
            dependencies = {record["path"] for record in manifest["dependency_inputs"]}
            self.assertNotIn("Package.resolved", dependencies)
            self.assertIn("clients/kotlin/settings.gradle.kts", dependencies)
            self.assertIn("clients/kotlin/gradle/wrapper/gradle-wrapper.properties", dependencies)
            sums = (release_dir / release_artifacts.CHECKSUMS_NAME).read_text(encoding="utf-8")
            self.assertIn("  release-manifest.json\n", sums)
            self.assertNotIn("  SHA256SUMS\n", sums)

    def test_environment_mutations_fail_staging_and_sealed_verification(self) -> None:
        for label, records in invalid_collections():
            with self.subTest(case=label), tempfile.TemporaryDirectory() as directory:
                arguments = self.make_fixture(Path(directory))
                support = arguments["support_resolution"]
                support.write_text(json.dumps(records), encoding="utf-8")
                with self.assertRaises(release_artifacts.ReleaseError):
                    release_artifacts.stage_release(**arguments)
                self.assertFalse(arguments["release_dir"].exists())
                support.write_text(json.dumps(valid_records()), encoding="utf-8")
                release_artifacts.stage_release(**arguments)
                manifest_path = arguments["release_dir"] / release_artifacts.MANIFEST_NAME
                manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
                manifest["resolved_support_cells"] = records
                manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
                self.rewrite_sums(arguments["release_dir"])
                with self.assertRaises(release_artifacts.ReleaseError):
                    release_artifacts.verify_release(arguments["release_dir"], VERSION, arguments["inventory_path"], arguments["support_matrix"])

    def test_duplicate_json_members_fail_support_input_matrix_and_manifest(self) -> None:
        for source, original, duplicate in (
            ("support_resolution", '"postgresql": "18.3"', '"postgresql": "18.3", "postgresql": "18.3"'),
            ("support_matrix", '"cells":', '"cells": [], "cells":'),
            ("support_matrix", '"policy": "required"', '"policy": "required", "policy": "required"'),
            ("manifest", '"postgresql": "18.3"', '"postgresql": "18.3", "postgresql": "18.3"'),
            ("manifest", '"resolved_support_cells":', '"resolved_support_cells": [], "resolved_support_cells":'),
        ):
            with self.subTest(source=source, member=original), tempfile.TemporaryDirectory() as directory:
                arguments = self.make_fixture(Path(directory))
                if source == "manifest":
                    release_artifacts.stage_release(**arguments)
                    path = arguments["release_dir"] / release_artifacts.MANIFEST_NAME
                else:
                    path = arguments[source]
                text = path.read_text(encoding="utf-8")
                self.assertIn(original, text)
                path.write_text(text.replace(original, duplicate, 1), encoding="utf-8")
                if source == "manifest":
                    self.rewrite_sums(arguments["release_dir"])
                    with self.assertRaisesRegex(release_artifacts.ReleaseError, "duplicate JSON member"):
                        release_artifacts.verify_release(arguments["release_dir"], VERSION, arguments["inventory_path"], arguments["support_matrix"])
                else:
                    with self.assertRaisesRegex(release_artifacts.ReleaseError, "duplicate JSON member"):
                        release_artifacts.stage_release(**arguments)

    def test_duplicate_matrix_ids_fail_before_required_set_conversion(self) -> None:
        for index in (0, -1):
            with self.subTest(index=index), tempfile.TemporaryDirectory() as directory:
                release_dir, arguments = self.seal(Path(directory))
                matrix_path = arguments["support_matrix"]
                matrix = json.loads(matrix_path.read_text(encoding="utf-8"))
                matrix["cells"].append(dict(matrix["cells"][index]))
                matrix_path.write_text(json.dumps(matrix), encoding="utf-8")
                with self.assertRaisesRegex(release_artifacts.ReleaseError, "duplicate cell"):
                    release_artifacts.load_support_resolution(arguments["support_resolution"], matrix_path)
                with self.assertRaisesRegex(release_artifacts.ReleaseError, "duplicate cell"):
                    release_artifacts.verify_release(release_dir, VERSION, arguments["inventory_path"], matrix_path)

    def test_direct_script_uses_repository_validator_from_other_working_directory(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            # An installed or PYTHONPATH module with the same name must not supply validation.
            (root / "support_environments.py").write_text("raise AssertionError('wrong validator')\n", encoding="utf-8")
            result = subprocess.run(
                [sys.executable, str(SCRIPT.resolve()), "--help"], cwd=root,
                env={**os.environ, "PYTHONPATH": str(root), "PYTHONDONTWRITEBYTECODE": "1"},
                capture_output=True, text=True, check=False,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("Assemble, seal, and verify", result.stdout)

    def test_server_metadata_rejects_nonexecutable_build_output(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            arguments = self.make_fixture(Path(directory))
            adapter = arguments["server_dir"] / f"adapter/adapter-{VERSION}"
            seed = arguments["server_dir"] / f"seed/seed-{VERSION}"
            adapter.chmod(0o644)
            with mock.patch.object(release_artifacts, "dependency_output", return_value={
                "tool": "ldd", "exit_code": 0, "output": [],
            }):
                with self.assertRaises(release_artifacts.ReleaseError):
                    release_artifacts.write_server_metadata(
                        Path(directory) / "metadata.json", COMMIT,
                        [(f"adapter/adapter-{VERSION}", adapter), (f"seed/seed-{VERSION}", seed)],
                    )

    def test_downloaded_binary_still_requires_x64_elf(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "downloaded-adapter"
            arm = bytearray(elf_x64())
            arm[18:20] = (183).to_bytes(2, "little")
            for payload in (b"not an ELF file", bytes(arm)):
                with self.subTest(payload=payload[:20].hex()):
                    path.write_bytes(payload)
                    path.chmod(0o644)
                    with self.assertRaises(release_artifacts.ReleaseError):
                        release_artifacts.validate_payload(path, "adapter", VERSION)

    def test_verify_rejects_one_byte_mutation(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            release_dir, arguments = self.seal(Path(directory))
            path = release_dir / f"artifacts/adapter-{VERSION}"
            path.write_bytes(path.read_bytes() + b"x")
            with self.assertRaisesRegex(release_artifacts.ReleaseError, "payload identity|hash mismatch"):
                release_artifacts.verify_release(release_dir, VERSION, arguments["inventory_path"], arguments["support_matrix"])

    def test_verify_rejects_added_file(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            release_dir, arguments = self.seal(Path(directory))
            (release_dir / "extra").write_text("extra", encoding="utf-8")
            with self.assertRaisesRegex(release_artifacts.ReleaseError, "missing, renamed, or extra"):
                release_artifacts.verify_release(release_dir, VERSION, arguments["inventory_path"], arguments["support_matrix"])

    def test_verify_rejects_missing_payload(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            release_dir, arguments = self.seal(Path(directory))
            (release_dir / f"artifacts/seed-{VERSION}").unlink()
            with self.assertRaisesRegex(release_artifacts.ReleaseError, "payload identity"):
                release_artifacts.verify_release(release_dir, VERSION, arguments["inventory_path"], arguments["support_matrix"])

    def test_stage_rejects_wrong_package_version(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            arguments = self.make_fixture(Path(directory), npm_version="9.9.9")
            with self.assertRaisesRegex(release_artifacts.ReleaseError, "name or version"):
                release_artifacts.stage_release(**arguments)

    def test_stage_rejects_release_run_as_candidate_ci(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            arguments = self.make_fixture(Path(directory))
            arguments["candidate_ci_run_id"] = arguments["build_run_id"]
            with self.assertRaisesRegex(release_artifacts.ReleaseError, "different workflow runs"):
                release_artifacts.stage_release(**arguments)

    def test_maven_archive_rejects_wrong_coordinates_version(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with self.assertRaisesRegex(release_artifacts.ReleaseError, "coordinates or version"):
                self.make_maven(root / "repository", root / "bundle.zip", pom_version="9.9.9")

    def test_maven_preparation_rejects_missing_or_repeated_pom_metadata(self) -> None:
        for field, count, message in (
            ("licenses", 0, "lacks a license"),
            ("licenses", 2, "repeats a license"),
            ("developers", 0, "lacks a developer"),
            ("developers", 2, "repeats a developer"),
        ):
            with self.subTest(field=field, count=count), tempfile.TemporaryDirectory() as directory:
                repository = Path(directory) / "repository"
                self.write_maven_repository(repository, **{field: count})
                with self.assertRaisesRegex(release_artifacts.ReleaseError, message):
                    release_artifacts.prepare_maven_repository(repository, VERSION)

    def test_maven_preparation_rejects_missing_signature(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with self.assertRaisesRegex(release_artifacts.ReleaseError, "lacks payload or detached signature"):
                self.make_maven(root / "repository", root / "bundle.zip", missing_signature=".aar")

    def test_maven_preparation_generates_exact_lowercase_checksums(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            repository = root / "repository"
            self.make_maven(repository, root / "bundle.zip")
            base = repository / f"fit/trainstar/synchro/{VERSION}/synchro-{VERSION}.aar"
            md5 = Path(str(base) + ".md5")
            sha1 = Path(str(base) + ".sha1")
            self.assertEqual(md5.read_text(encoding="ascii").strip(), hashlib.md5(base.read_bytes()).hexdigest())
            self.assertEqual(sha1.read_text(encoding="ascii").strip(), hashlib.sha1(base.read_bytes()).hexdigest())
            signature = Path(str(base) + ".asc")
            self.assertEqual(Path(str(signature) + ".md5").read_text(encoding="ascii").strip(), hashlib.md5(signature.read_bytes()).hexdigest())
            md5.write_text("A" * 32 + "\n", encoding="ascii")
            with self.assertRaisesRegex(release_artifacts.ReleaseError, "checksum is invalid"):
                release_artifacts.archive_maven(repository, root / "mutated.zip", VERSION)

    def test_maven_preparation_removes_gradle_repository_metadata(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            repository = root / "repository"
            self.write_maven_repository(repository)
            with self.assertRaisesRegex(release_artifacts.ReleaseError, "unexpected coordinate entry"):
                release_artifacts.validate_signed_maven_payloads(repository, VERSION)

            release_artifacts.prepare_maven_repository(repository, VERSION)
            repository_metadata = {
                f"fit/trainstar/synchro/maven-metadata.xml{suffix}"
                for suffix in ("", ".md5", ".sha1", ".sha256", ".sha512")
            }
            for relative in repository_metadata:
                self.assertFalse((repository / relative).exists())
            bundle = root / "bundle.zip"
            release_artifacts.archive_maven(repository, bundle, VERSION)
            release_artifacts.validate_maven_archive(bundle, VERSION)
            with zipfile.ZipFile(bundle) as archive:
                names = set(archive.namelist())
            self.assertFalse(names.intersection(repository_metadata))
            self.assertTrue(
                all(name.startswith(f"fit/trainstar/synchro/{VERSION}/") for name in names)
            )
            self.assertIn(f"fit/trainstar/synchro/{VERSION}/synchro-{VERSION}.module", names)
            self.assertIn(f"fit/trainstar/synchro/{VERSION}/synchro-{VERSION}.module.asc", names)

    def test_maven_preparation_rejects_symlinked_parent_before_metadata_removal(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            external = root / "external"
            self.write_maven_repository(external)
            metadata = external / "fit/trainstar/synchro/maven-metadata.xml"
            original = metadata.read_bytes()
            repository = root / "repository"
            repository.mkdir()
            (repository / "fit").symlink_to(external / "fit", target_is_directory=True)

            with self.assertRaisesRegex(release_artifacts.ReleaseError, "symbolic link"):
                release_artifacts.prepare_maven_repository(repository, VERSION)
            self.assertEqual(metadata.read_bytes(), original)
            self.assertTrue(Path(str(metadata) + ".sha512").is_file())

    def test_maven_archive_rejects_changed_versioned_bytes_and_unexpected_entries(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            changed = root / "changed"
            self.write_maven_repository(changed)
            release_artifacts.prepare_maven_repository(changed, VERSION)
            changed_aar = changed / f"fit/trainstar/synchro/{VERSION}/synchro-{VERSION}.aar"
            changed_aar.write_bytes(b"changed versioned payload\n")
            with self.assertRaisesRegex(release_artifacts.ReleaseError, "checksum is invalid"):
                release_artifacts.archive_maven(changed, root / "changed.zip", VERSION)

            unexpected = root / "unexpected"
            self.write_maven_repository(unexpected)
            release_artifacts.prepare_maven_repository(unexpected, VERSION)
            extra = unexpected / f"fit/trainstar/synchro/{VERSION}/unexpected.txt"
            extra.write_text("unexpected\n", encoding="utf-8")
            with self.assertRaisesRegex(release_artifacts.ReleaseError, "unexpected coordinate entry"):
                release_artifacts.archive_maven(unexpected, root / "unexpected.zip", VERSION)

    def test_verify_rejects_wrong_source_tag(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            release_dir, arguments = self.seal(Path(directory))
            manifest_path = release_dir / release_artifacts.MANIFEST_NAME
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            manifest["distributions"][3]["source_tag"] = "api/go/v9.9.9"
            manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
            self.rewrite_sums(release_dir)
            with self.assertRaisesRegex(release_artifacts.ReleaseError, "source record"):
                release_artifacts.verify_release(release_dir, VERSION, arguments["inventory_path"], arguments["support_matrix"])

    def test_stage_rejects_unsafe_extension_archive(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            arguments = self.make_fixture(Path(directory), unsafe_extension=True)
            with self.assertRaisesRegex(release_artifacts.ReleaseError, "unsafe path"):
                release_artifacts.stage_release(**arguments)

    def test_extension_archive_accepts_update_script(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            archive = root / "extension.tar.gz"
            # The release after a release candidate updates through the candidate.
            self.make_extension(root / "source", archive, update_scripts=tuple(
                (f"share/extension/{name}", f"sharedir/extension/{name}")
                for name in (
                    "synchro_pg--1.2.2--1.2.3-rc.1.sql",
                    "synchro_pg--1.2.3-rc.1--1.2.3-rc.10.sql",
                    f"synchro_pg--1.2.3-rc.10--{VERSION}.sql",
                )
            ))
            release_artifacts.validate_extension_archive(archive, VERSION)

    def test_extension_archive_rejects_unexpected_update_destination(self) -> None:
        for destination in (
            f"sharedir/extension/synchro_pg--1.2.2--{VERSION}.sql.bak",
            f"sharedir/extension/synchro_pg--1.2--{VERSION}.sql",
            f"sharedir/extension/synchro_pg--1.2.x--{VERSION}.sql",
            f"sharedir/extension/synchro_pg--1.2.3-beta.1--{VERSION}.sql",
            "sharedir/extension/synchro_pg--1.2.2.sql",
            f"pkglibdir/synchro_pg--1.2.2--{VERSION}.sql",
        ):
            with self.subTest(destination=destination), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                archive = root / "extension.tar.gz"
                self.make_extension(root / "source", archive, update_scripts=(
                    (f"share/extension/synchro_pg--1.2.2--{VERSION}.sql", destination),
                ))
                with self.assertRaisesRegex(release_artifacts.ReleaseError, "content set does not match"):
                    release_artifacts.validate_extension_archive(archive, VERSION)

    def test_extension_archive_rejects_duplicate_destination(self) -> None:
        update = f"sharedir/extension/synchro_pg--1.2.2--{VERSION}.sql"
        for update_scripts in (
            (("share/extension/copy.sql", f"sharedir/extension/synchro_pg--{VERSION}.sql"),),
            (("share/extension/first.sql", update), ("share/extension/second.sql", update)),
        ):
            with self.subTest(update_scripts=update_scripts), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                archive = root / "extension.tar.gz"
                self.make_extension(root / "source", archive, update_scripts=update_scripts)
                with self.assertRaisesRegex(release_artifacts.ReleaseError, "duplicate destination"):
                    release_artifacts.validate_extension_archive(archive, VERSION)

    def test_extension_archive_rejects_update_script_without_record(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "source"
            self.make_extension(source, root / "valid.tar.gz")
            (source / f"share/extension/synchro_pg--1.2.2--{VERSION}.sql").write_bytes(b"-- update\n")
            archive = root / "extension.tar.gz"
            release_artifacts.archive_extension(source, archive)
            with self.assertRaisesRegex(release_artifacts.ReleaseError, "content set does not match"):
                release_artifacts.validate_extension_archive(archive, VERSION)

    def test_stage_rejects_incomplete_canonical_set(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            arguments = self.make_fixture(Path(directory))
            (arguments["packages_dir"] / f"maven/maven-{VERSION}.zip").unlink()
            with self.assertRaisesRegex(release_artifacts.ReleaseError, "incomplete or unexpected"):
                release_artifacts.stage_release(**arguments)

    def test_stage_rejects_symlinked_payload(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            arguments = self.make_fixture(Path(directory))
            path = arguments["server_dir"] / f"seed/seed-{VERSION}"
            path.unlink()
            path.symlink_to(arguments["server_dir"] / f"adapter/adapter-{VERSION}")
            with self.assertRaisesRegex(release_artifacts.ReleaseError, "unsupported entry"):
                release_artifacts.stage_release(**arguments)

    def test_stage_rejects_package_source_substitution(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            arguments = self.make_fixture(Path(directory))
            metadata = arguments["packages_dir"] / release_artifacts.PACKAGE_METADATA_NAME
            metadata.write_text(json.dumps({"schema_version": 1, "source_commit": "d" * 40}), encoding="utf-8")
            with self.assertRaisesRegex(release_artifacts.ReleaseError, "do not match the release source"):
                release_artifacts.stage_release(**arguments)

    def test_adapter_layout_uses_sealed_manifest_digest(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            release_dir, arguments = self.seal(Path(directory))
            for path in release_dir.rglob("*"):
                if path.is_file():
                    path.chmod(0o644)
            output = Path(directory) / "adapter-layout"
            release_artifacts.materialize_adapter_layout(
                release_dir, VERSION, arguments["inventory_path"], arguments["support_matrix"], output,
            )
            adapter = output / "synchrod-pg"
            self.assertTrue(os.access(adapter, os.X_OK))
            self.assertEqual(
                (output / "synchrod-pg.sha256").read_text(encoding="ascii").strip(),
                release_artifacts.file_sha256(adapter),
            )

    def git(self, repo: Path, *arguments: str) -> str:
        return subprocess.run(
            ["git", "-C", str(repo), "-c", "user.name=fixture", "-c", "user.email=fixture@example.invalid", *arguments],
            check=True, capture_output=True, text=True,
        ).stdout.strip()

    def sealed_source(self, root: Path) -> tuple[Path, dict[str, object]]:
        source = root / "source"
        for relative, text in (
            ("Package.swift", "sealed package\n"),
            ("Synchro.podspec", "sealed podspec\n"),
            ("LICENSE", "sealed license\n"),
            ("clients/swift/Sources/Synchro/Client.swift", "sealed client\n"),
            ("clients/kotlin/Unrelated.kt", "not an Apple input\n"),
        ):
            path = source / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text, encoding="utf-8")
        self.git(source, "init", "--quiet")
        self.git(source, "add", ".")
        self.git(source, "commit", "--quiet", "-m", "sealed")
        commit = self.git(source, "rev-parse", "HEAD")
        tree = self.git(source, "rev-parse", "HEAD^{tree}")
        arguments = self.make_fixture(root, commit=commit, root_tree=tree)
        release_artifacts.stage_release(**arguments)
        return source, arguments

    def materialize(self, source: Path, arguments: dict[str, object], output: Path) -> None:
        release_artifacts.materialize_consumer_inputs(
            arguments["release_dir"], VERSION, arguments["inventory_path"], arguments["support_matrix"], source, output,
        )

    def test_consumer_inputs_use_sealed_payloads_and_sealed_source_commit(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source, arguments = self.sealed_source(root)
            commit = str(arguments["source_commit"])
            client = source / "clients/swift/Sources/Synchro/Client.swift"
            client.write_text("later commit\n", encoding="utf-8")
            self.git(source, "commit", "--quiet", "-am", "later")
            client.write_text("uncommitted change\n", encoding="utf-8")
            output = root / "consumer"
            self.materialize(source, arguments, output)

            release_dir = Path(arguments["release_dir"])
            with zipfile.ZipFile(release_dir / f"artifacts/maven-{VERSION}.zip") as archive:
                expected_maven = {info.filename: archive.read(info) for info in archive.infolist()}
            actual_maven = {
                path.relative_to(output / "maven").as_posix(): path.read_bytes()
                for path in (output / "maven").rglob("*") if path.is_file()
            }
            self.assertEqual(actual_maven, expected_maven)
            self.assertEqual(
                (output / f"npm/npm-{VERSION}.tgz").read_bytes(),
                (release_dir / f"artifacts/npm-{VERSION}.tgz").read_bytes(),
            )
            apple = output / "apple/Synchro"
            self.assertEqual(
                sorted(path.relative_to(apple).as_posix() for path in apple.rglob("*") if path.is_file()),
                ["LICENSE", "Package.swift", "Synchro.podspec", "clients/swift/Sources/Synchro/Client.swift"],
            )
            self.assertEqual((apple / "clients/swift/Sources/Synchro/Client.swift").read_text(encoding="utf-8"), "sealed client\n")
            for tag in (f"v{VERSION}", f"api/go/v{VERSION}"):
                tagged = subprocess.run(
                    ["git", "--git-dir", str(output / "source.git"), "rev-parse", f"{tag}^{{commit}}"],
                    check=True, capture_output=True, text=True,
                ).stdout.strip()
                self.assertEqual(tagged, commit)

    def test_consumer_inputs_refuse_existing_output_without_trusting_or_deleting_it(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source, arguments = self.sealed_source(root)
            output = root / "consumer"
            self.materialize(source, arguments, output)
            aar = output / f"maven/fit/trainstar/synchro/{VERSION}/synchro-{VERSION}.aar"
            aar.write_bytes(b"changed compiler input")
            manifest_hash = release_artifacts.file_sha256(Path(arguments["release_dir"]) / release_artifacts.MANIFEST_NAME)
            (output / ".release-manifest.sha256").write_text(manifest_hash + "\n", encoding="ascii")
            before = {path: path.read_bytes() for path in output.rglob("*") if path.is_file()}
            with self.assertRaisesRegex(release_artifacts.ReleaseError, "already exists"):
                self.materialize(source, arguments, output)
            self.assertEqual({path: path.read_bytes() for path in output.rglob("*") if path.is_file()}, before)

    def test_consumer_inputs_reject_changed_payload_or_source_identity(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source, arguments = self.sealed_source(root)
            release_dir = Path(arguments["release_dir"])
            maven = release_dir / f"artifacts/maven-{VERSION}.zip"
            original = maven.read_bytes()
            maven.write_bytes(original + b"x")
            with self.assertRaisesRegex(release_artifacts.ReleaseError, "payload identity"):
                self.materialize(source, arguments, root / "changed-payload")
            self.assertFalse((root / "changed-payload").exists())
            maven.write_bytes(original)
            self.git(source, "commit", "--quiet", "--amend", "-m", "rewritten")
            self.git(source, "reflog", "expire", "--expire=now", "--all")
            self.git(source, "gc", "--quiet", "--prune=now")
            with self.assertRaisesRegex(release_artifacts.ReleaseError, "rev-parse failed"):
                self.materialize(source, arguments, root / "missing-commit")
            self.assertFalse((root / "missing-commit").exists())

    def test_verify_rejects_checksum_self_reference(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            release_dir, arguments = self.seal(Path(directory))
            checksums = release_dir / release_artifacts.CHECKSUMS_NAME
            checksums.write_text(checksums.read_text(encoding="utf-8") + f"{'0' * 64}  SHA256SUMS\n", encoding="utf-8")
            with self.assertRaisesRegex(release_artifacts.ReleaseError, "hash mismatch|circularity"):
                release_artifacts.verify_release(release_dir, VERSION, arguments["inventory_path"], arguments["support_matrix"])

    def test_candidate_identity_binds_version_and_full_commit(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with self.assertRaisesRegex(release_artifacts.ReleaseError, "directory name"):
                release_artifacts.validate_candidate(root / f"release-{VERSION}-{'a' * 7}", VERSION, COMMIT)
            for version in ("1.2", "1.2.3-beta.1", "1.2.3-rc.0", "1.2.3-rc1"):
                with self.subTest(version=version), self.assertRaisesRegex(release_artifacts.ReleaseError, "release version"):
                    release_artifacts.validate_candidate(root / f"release-{version}-{COMMIT}", version, COMMIT)
            self.assertEqual(
                release_artifacts.validate_candidate(root / f"release-1.2.3-rc.1-{COMMIT}", "1.2.3-rc.1", COMMIT),
                f"release-1.2.3-rc.1-{COMMIT}",
            )

    def test_update_origins_order_release_candidates_before_their_release(self) -> None:
        digest = "0" * 64
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            baseline = root / "update-baseline.json"
            baseline.write_text(json.dumps({"version": "1.2.2"}), encoding="utf-8")
            origins = root / "update-origins.json"
            for versions, accepted in (
                (["1.2.3-rc.1", "1.2.3-rc.10", "1.2.3", "1.2.4-rc.1"], True),
                (["1.2.3", "1.2.3-rc.1"], False),
                (["1.2.3-rc.10", "1.2.3-rc.9"], False),
                (["1.2.3-beta.1"], False),
            ):
                with self.subTest(versions=versions):
                    origins.write_text(json.dumps({"origins": [{"version": version, "artifact_sha256": digest} for version in versions]}), encoding="utf-8")
                    result = subprocess.run(
                        [sys.executable, str(REPO_ROOT / "scripts/update-origins.py"), str(origins), str(baseline)],
                        capture_output=True, text=True, check=False,
                    )
                    if not accepted:
                        self.assertNotEqual(result.returncode, 0)
                        self.assertIn("must be X.Y.Z or X.Y.Z-rc.N and ascend", result.stderr)
                        continue
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertEqual(result.stdout.splitlines(), [
                        f"{version} https://github.com/trainstar/synchro/releases/download/v{version}/synchro-pg-pg18-ubuntu24.04-linux-x64-{version}.tar.gz {digest}"
                        for version in versions
                    ])


    def test_sign_maven_and_cryptographic_verification(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            gnupg_a = root / "gnupg-a"
            gnupg_b = root / "gnupg-b"
            gnupg_a.mkdir(mode=0o700)
            gnupg_b.mkdir(mode=0o700)
            for home, identity in ((gnupg_a, "Synchro Test A <a@example.invalid>"), (gnupg_b, "Synchro Test B <b@example.invalid>")):
                subprocess.run(
                    ["gpg", "--homedir", str(home), "--batch", "--passphrase", "test-pass",
                     "--quick-generate-key", identity, "default", "default", "never"],
                    check=True,
                    capture_output=True,
                    text=True,
                )
            priv_a = subprocess.run(
                ["gpg", "--homedir", str(gnupg_a), "--batch", "--pinentry-mode", "loopback",
                 "--passphrase", "test-pass", "--armor", "--export-secret-keys"],
                check=True,
                capture_output=True,
                text=True,
            ).stdout
            pub_a_path = root / "pub-a.asc"
            pub_b_path = root / "pub-b.asc"
            for home, dest in ((gnupg_a, pub_a_path), (gnupg_b, pub_b_path)):
                dest.write_text(
                    subprocess.run(
                        ["gpg", "--homedir", str(home), "--batch", "--armor", "--export"],
                        check=True,
                        capture_output=True,
                        text=True,
                    ).stdout,
                    encoding="utf-8",
                )
            fpr_a = release_artifacts.gpg_key_fingerprints(gnupg_a, "--list-keys")[0]
            fpr_b = release_artifacts.gpg_key_fingerprints(gnupg_b, "--list-keys")[0]

            repo = root / "maven-unsigned"
            base_dir = repo / f"fit/trainstar/synchro/{VERSION}"
            base_dir.mkdir(parents=True)
            pom = (
                "<project xmlns=\"http://maven.apache.org/POM/4.0.0\">"
                f"<groupId>fit.trainstar</groupId><artifactId>synchro</artifactId><version>{VERSION}</version>"
                "<licenses><license><name>MIT</name><url>https://opensource.org/licenses/MIT</url></license></licenses>"
                "<developers><developer><id>trainstar</id><name>Trainstar</name></developer></developers>"
                "</project>"
            )
            (base_dir / f"synchro-{VERSION}.pom").write_text(pom, encoding="utf-8")
            (base_dir / f"synchro-{VERSION}.aar").write_bytes(b"PK\x03\x04aar-payload")
            (base_dir / f"synchro-{VERSION}-sources.jar").write_bytes(b"PK\x03\x04sources")
            (base_dir / f"synchro-{VERSION}-javadoc.jar").write_bytes(b"PK\x03\x04javadoc")

            signed_fpr = release_artifacts.sign_maven_repository(
                repo, VERSION, priv_a, "test-pass", expected_fingerprint=fpr_a
            )
            self.assertEqual(signed_fpr, fpr_a)
            archive = root / f"synchro-maven-{VERSION}.zip"
            release_artifacts.archive_maven(repo, archive, VERSION)
            verified_fpr = release_artifacts.verify_maven_archive_signatures(
                archive, VERSION, pub_a_path, expected_fingerprint=fpr_a
            )
            self.assertEqual(verified_fpr, fpr_a)

            with self.assertRaisesRegex(release_artifacts.ReleaseError, "fingerprint mismatch"):
                release_artifacts.verify_maven_archive_signatures(
                    archive, VERSION, pub_a_path, expected_fingerprint=fpr_b
                )
            with self.assertRaisesRegex(release_artifacts.ReleaseError, "cryptographic verification failed"):
                release_artifacts.verify_maven_archive_signatures(archive, VERSION, pub_b_path)

            tampered = root / f"synchro-maven-{VERSION}-tampered.zip"
            with zipfile.ZipFile(archive) as source_zip, zipfile.ZipFile(tampered, "w") as out_zip:
                for info in source_zip.infolist():
                    data = source_zip.read(info.filename)
                    if info.filename.endswith(".aar"):
                        data = b"PK\x03\x04tampered-aar"
                    elif info.filename.endswith(".aar.md5"):
                        data = (hashlib.md5(b"PK\x03\x04tampered-aar").hexdigest() + "\n").encode("ascii")
                    elif info.filename.endswith(".aar.sha1"):
                        data = (hashlib.sha1(b"PK\x03\x04tampered-aar").hexdigest() + "\n").encode("ascii")
                    out_zip.writestr(info, data)
            with self.assertRaisesRegex(release_artifacts.ReleaseError, "cryptographic verification failed"):
                release_artifacts.verify_maven_archive_signatures(tampered, VERSION, pub_a_path)

    def test_release_workflow_isolates_gpg_signing_from_js_and_gradle(self) -> None:
        workflow = (REPO_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
        self.assertIn("  sign-maven:\n", workflow)
        self.assertIn("  build-maven-unsigned:\n", workflow)
        self.assertIn("  build-npm:\n", workflow)
        sign_job = workflow.split("  sign-maven:\n", 1)[1].split("\n  seal:\n", 1)[0]
        self.assertIn("environment: release-signing", sign_job)
        self.assertIn("GPG_PRIVATE_KEY", sign_job)
        for forbidden in ("yarn", "npm", "gradlew", "setup-node", "setup-java", "make ", "go "):
            self.assertNotIn(forbidden, sign_job)
        before_sign = workflow.split("  sign-maven:\n", 1)[0]
        after_sign = workflow.split("\n  seal:\n", 1)[1]
        self.assertNotIn("GPG_PRIVATE_KEY", before_sign)
        self.assertNotIn("GPG_PRIVATE_KEY", after_sign)
        self.assertNotIn("environment: release-signing", before_sign)
        self.assertNotIn("environment: release-signing", after_sign)
        seal_job = after_sign.split("\n  package-", 1)[0]
        self.assertIn("path: dist/release-components/maven-signed", seal_job)
        self.assertIn("path: dist/release-components/npm-staged", seal_job)
        self.assertIn("verify-maven-signatures", seal_job)


if __name__ == "__main__":
    unittest.main()
