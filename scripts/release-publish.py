#!/usr/bin/env python3
"""Inspect immutable release identities and classify resumable publication state."""

from __future__ import annotations

import argparse
import base64
import datetime
import hashlib
import importlib.util
import io
import json
import os
import re
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile
import zlib
from pathlib import Path
from typing import Any


SHA256 = re.compile(r"^[0-9a-f]{64}$")
COMMIT = re.compile(r"^[0-9a-f]{40}$")
# A release candidate X.Y.Z-rc.N publishes without becoming the default install.
VERSION = re.compile(r"^[0-9]+\.[0-9]+\.[0-9]+(?:-rc\.[1-9][0-9]*)?$")
LINK_REFERENCE = re.compile(r"^\[[^\]]+\]: \S+$")
SLSA_PROVENANCE = re.compile(r"^https://slsa[.]dev/provenance/v[0-9]+(?:[.][0-9]+)?$")
MAVEN_STATES = {"PENDING", "VALIDATING", "VALIDATED", "PUBLISHING", "PUBLISHED", "FAILED"}
NPM_PACKAGE = "@trainstar/synchro-react-native"
MAVEN_BASE = "https://repo1.maven.org/maven2"
NPM_REGISTRY = "https://registry.npmjs.org"
NPM_OIDC_AUDIENCE = "npm:registry.npmjs.org"
CENTRAL_API = "https://central.sonatype.com/api/v1/publisher"
RATE_LIMIT_WAIT_SECONDS = 900
CI_RUN_LOOKUP_ATTEMPTS = 20
CI_RUN_LOOKUP_DELAY_SECONDS = 30


class PublicationError(ValueError):
    """Describe one fail-closed publication identity error."""


def load_json(path: Path, label: str) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise PublicationError(f"{label} is missing or malformed: {error}") from error


def write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
            json.dump(value, stream, indent=2, sort_keys=True)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    try:
        with path.open("rb") as stream:
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(chunk)
    except OSError as error:
        raise PublicationError(f"cannot hash {path}: {error}") from error
    return digest.hexdigest()


def normalize_sha256(value: Any, label: str) -> str:
    if not isinstance(value, str):
        raise PublicationError(f"{label} is invalid")
    digest = value.removeprefix("sha256:")
    if not SHA256.fullmatch(digest):
        raise PublicationError(f"{label} is invalid")
    return digest


def positive_identifier(value: Any, label: str) -> str:
    if isinstance(value, bool):
        raise PublicationError(f"{label} is invalid")
    text = str(value)
    if not re.fullmatch(r"[1-9][0-9]*", text):
        raise PublicationError(f"{label} is invalid")
    return text


def validate_candidate_identity(source_commit: str, version: str) -> None:
    if not COMMIT.fullmatch(source_commit):
        raise PublicationError("candidate source commit is invalid")
    if not VERSION.fullmatch(version):
        raise PublicationError("candidate version is invalid")


def verify_sealed_receipt(
    receipt: Any,
    artifact: Any,
    manifest: Any,
    expected_run_id: str,
    *,
    now: datetime.datetime | None = None,
) -> dict[str, str]:
    expected_receipt = {"artifact_id", "artifact_digest", "run_id", "run_attempt", "expires_at"}
    if not isinstance(receipt, dict) or set(receipt) != expected_receipt:
        raise PublicationError("sealed artifact receipt has invalid members")
    run_id = positive_identifier(receipt["run_id"], "sealed artifact receipt run ID")
    if run_id != positive_identifier(expected_run_id, "expected recovery run ID"):
        raise PublicationError("sealed artifact receipt belongs to another workflow run")
    run_attempt = positive_identifier(receipt["run_attempt"], "sealed artifact receipt run attempt")
    artifact_id = positive_identifier(receipt["artifact_id"], "sealed artifact receipt artifact ID")
    receipt_digest = normalize_sha256(receipt["artifact_digest"], "sealed artifact receipt digest")
    expires_at = receipt["expires_at"]
    if not isinstance(expires_at, str) or not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z", expires_at):
        raise PublicationError("sealed artifact receipt expiration is invalid")
    try:
        expiration = datetime.datetime.strptime(expires_at, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=datetime.timezone.utc)
    except ValueError as error:
        raise PublicationError("sealed artifact receipt expiration is invalid") from error
    current = now or datetime.datetime.now(datetime.timezone.utc)
    if current.tzinfo is None:
        raise PublicationError("receipt verification time must include a time zone")
    if expiration <= current:
        raise PublicationError("sealed artifact receipt has expired")

    if not isinstance(artifact, dict):
        raise PublicationError("sealed artifact API response is invalid")
    if positive_identifier(artifact.get("id"), "sealed artifact API ID") != artifact_id:
        raise PublicationError("sealed artifact API identity differs from the receipt")
    if artifact.get("name") != "sealed-release" or artifact.get("expired") is not False:
        raise PublicationError("sealed artifact is missing or expired")
    workflow_run = artifact.get("workflow_run")
    if not isinstance(workflow_run, dict) or positive_identifier(workflow_run.get("id"), "sealed artifact workflow run ID") != run_id:
        raise PublicationError("sealed artifact belongs to another workflow run")
    api_digest = normalize_sha256(artifact.get("digest"), "sealed artifact API digest")
    if api_digest != receipt_digest:
        raise PublicationError("sealed artifact digest differs from the receipt")

    if not isinstance(manifest, dict):
        raise PublicationError("sealed release manifest is invalid")
    build = manifest.get("build")
    if not isinstance(build, dict):
        raise PublicationError("sealed release manifest build identity is invalid")
    if positive_identifier(build.get("run_id"), "sealed release build run ID") != run_id:
        raise PublicationError("sealed release was produced by another workflow run")
    if positive_identifier(build.get("run_attempt"), "sealed release build run attempt") != run_attempt:
        raise PublicationError("sealed release was produced by another workflow attempt")
    if build.get("workflow_path") != ".github/workflows/release.yml":
        raise PublicationError("sealed release was produced by another workflow")
    return {
        "artifact_id": artifact_id,
        "artifact_digest": receipt_digest,
        "run_id": run_id,
        "run_attempt": run_attempt,
        "expires_at": expires_at,
    }


def release_identity(release_dir: Path) -> dict[str, Any]:
    manifest = load_json(release_dir / "release-manifest.json", "release manifest")
    if not isinstance(manifest, dict) or manifest.get("schema_version") != 1:
        raise PublicationError("release manifest has an unsupported shape")
    version = manifest.get("release_version")
    source = manifest.get("source")
    distributions = manifest.get("distributions")
    if not isinstance(version, str):
        raise PublicationError("release manifest version is invalid")
    if not isinstance(source, dict):
        raise PublicationError("release manifest source commit is invalid")
    validate_candidate_identity(str(source.get("commit", "")), version)
    if source.get("source_tags") != [f"api/go/v{version}", f"v{version}"]:
        raise PublicationError("release manifest source tags are invalid")
    if not isinstance(distributions, list):
        raise PublicationError("release manifest distributions are invalid")

    roles: dict[str, dict[str, Any]] = {}
    payloads: dict[str, str] = {}
    for record in distributions:
        if not isinstance(record, dict) or not isinstance(record.get("role"), str):
            raise PublicationError("release manifest contains a malformed distribution")
        role = record["role"]
        if role in roles:
            raise PublicationError(f"release manifest repeats role {role}")
        roles[role] = record
        if record.get("kind") == "file":
            relative = record.get("path")
            expected_hash = record.get("sha256")
            if not isinstance(relative, str) or not SHA256.fullmatch(str(expected_hash)):
                raise PublicationError(f"release manifest file identity is invalid for {role}")
            path = release_dir / relative
            if not path.is_file() or path.is_symlink() or sha256_file(path) != expected_hash:
                raise PublicationError(f"sealed payload identity is invalid: {relative}")
            payloads[relative] = expected_hash
    required_roles = {"pg-extension", "adapter", "seed-tool", "kotlin-maven", "react-native-npm"}
    if not required_roles.issubset(roles):
        raise PublicationError("release manifest lacks the five public file payloads")
    required_paths = {str(roles[role].get("path", "")) for role in required_roles}
    if set(payloads) != required_paths:
        raise PublicationError("release manifest lacks the five public file payloads")

    controls: dict[str, str] = {}
    for name in ("release-manifest.json", "SHA256SUMS", "sbom.spdx.json"):
        path = release_dir / name
        if not path.is_file() or path.is_symlink():
            raise PublicationError(f"sealed release control file is missing: {name}")
        controls[name] = sha256_file(path)
    github_assets = {Path(name).name: digest for name, digest in {**payloads, **controls}.items()}
    if len(github_assets) != len(payloads) + len(controls):
        raise PublicationError("GitHub release asset names are not unique")
    maven_record = roles["kotlin-maven"]
    npm_record = roles["react-native-npm"]
    return {
        "version": version,
        "source_commit": source["commit"],
        "root_tag": f"v{version}",
        "go_tag": f"api/go/v{version}",
        "candidate_id": manifest.get("candidate_id"),
        "github_assets": github_assets,
        "maven_bundle": {
            "path": maven_record["path"],
            "sha256": maven_record["sha256"],
            "deployment_name": f"synchro-{version}-{source['commit']}",
        },
        "npm": {"path": npm_record["path"], "sha256": npm_record["sha256"], "package": NPM_PACKAGE},
    }


def maven_entries(path: Path) -> dict[str, str]:
    try:
        with zipfile.ZipFile(path) as archive:
            result: dict[str, str] = {}
            for info in archive.infolist():
                if info.is_dir() or info.filename in result:
                    raise PublicationError("Maven archive contains a directory or duplicate entry")
                result[info.filename] = sha256_bytes(archive.read(info))
    except (OSError, zipfile.BadZipFile) as error:
        raise PublicationError(f"Maven archive is invalid: {error}") from error
    if not result:
        raise PublicationError("Maven archive is empty")
    return result


def require_hash_map(actual: Any, expected: dict[str, str], label: str, *, partial: bool) -> bool:
    if not isinstance(actual, dict):
        raise PublicationError(f"{label} identity map is invalid")
    unexpected = set(actual).difference(expected)
    if unexpected:
        raise PublicationError(f"{label} contains unexpected identities: {sorted(unexpected)}")
    for name, digest in actual.items():
        if digest != expected[name]:
            raise PublicationError(f"{label} byte identity differs: {name}")
    if not partial and actual and set(actual) != set(expected):
        raise PublicationError(f"{label} is incomplete")
    return set(actual) == set(expected)


def has_npm_provenance(distribution: Any) -> bool:
    if not isinstance(distribution, dict):
        return False
    attestations = distribution.get("attestations")
    provenance = attestations.get("provenance") if isinstance(attestations, dict) else None
    attestation_url = attestations.get("url") if isinstance(attestations, dict) else None
    parsed_url = urllib.parse.urlsplit(attestation_url) if isinstance(attestation_url, str) else None
    return (
        isinstance(provenance, dict)
        and isinstance(provenance.get("predicateType"), str)
        and SLSA_PROVENANCE.fullmatch(provenance["predicateType"]) is not None
        and parsed_url is not None
        and parsed_url.scheme == "https"
        and parsed_url.netloc == "registry.npmjs.org"
        and parsed_url.path.startswith("/-/npm/v1/attestations/")
        and not parsed_url.query
        and not parsed_url.fragment
    )


def classify_publication(identity: dict[str, Any], state: Any) -> dict[str, Any]:
    prerelease = is_prerelease(identity["version"])
    if not isinstance(state, dict) or set(state) != {"tags", "github", "maven", "npm"}:
        raise PublicationError("publication state has invalid members")
    tags = state["tags"]
    if not isinstance(tags, dict) or set(tags) != {identity["root_tag"], identity["go_tag"]}:
        raise PublicationError("source tag state is invalid")
    present_tags = []
    for tag, commit in tags.items():
        if commit is not None:
            if commit != identity["source_commit"]:
                raise PublicationError(f"source tag points to a different commit: {tag}")
            present_tags.append(tag)
    tag_status = "absent" if not present_tags else "complete" if len(present_tags) == 2 else "partial"

    github = state["github"]
    if github is None:
        github_status = "absent"
    else:
        if not isinstance(github, dict) or set(github) != {"draft", "prerelease", "latest", "assets"}:
            raise PublicationError("GitHub release state is invalid")
        complete = require_hash_map(github["assets"], identity["github_assets"], "GitHub release", partial=True)
        if any(github[flag] not in {True, False} for flag in ("draft", "prerelease", "latest")):
            raise PublicationError("GitHub release flags are invalid")
        if not github["draft"] and not complete:
            raise PublicationError("published GitHub release has incomplete assets")
        if github["latest"] and github["draft"]:
            raise PublicationError("draft GitHub release cannot be latest")
        if github["prerelease"] != prerelease:
            raise PublicationError("GitHub release prerelease flag does not match the release version")
        if github["latest"] and prerelease:
            raise PublicationError("GitHub release candidate cannot be latest")
        github_status = ("draft-complete" if complete else "draft-partial") if github["draft"] else ("public-latest" if github["latest"] else "public")

    maven_status = classify_maven(identity, state["maven"])
    npm_status = classify_npm(identity, state["npm"])

    # A release candidate is complete without the latest markers, so it never reaches a promotion.
    final_github, final_npm = ("public", "published-prerelease") if prerelease else ("public-latest", "published-latest")
    complete = tag_status == "complete" and github_status == final_github and maven_status == "published" and npm_status == final_npm
    if complete:
        next_operation = "complete"
    elif tag_status != "complete":
        next_operation = "create-tags"
    elif github_status in {"absent", "draft-partial", "draft-complete"}:
        next_operation = "publish-github"
    elif maven_status != "published":
        next_operation = "publish-maven"
    elif npm_status == "absent":
        next_operation = "publish-npm"
    elif npm_status == "published-candidate":
        next_operation = "promote-npm"
    else:
        next_operation = "promote-github"
    return {
        "source_tags": tag_status,
        "github": github_status,
        "maven": maven_status,
        "npm": npm_status,
        "next_operation": next_operation,
        "complete": complete,
    }


def classify_maven(identity: dict[str, Any], maven: Any) -> str:
    if not isinstance(maven, dict) or set(maven) != {"public_files"}:
        raise PublicationError("Maven state is invalid")
    maven_public = require_hash_map(maven["public_files"], identity["maven_entries"], "public Maven repository", partial=False)
    return "published" if maven_public else "absent"


def classify_npm(identity: dict[str, Any], npm: Any) -> str:
    if not isinstance(npm, dict) or set(npm) != {"sha256", "dist_tags", "provenance"} or not isinstance(npm["dist_tags"], dict):
        raise PublicationError("npm state is invalid")
    version = identity["version"]
    npm_hash = npm["sha256"]
    if npm_hash is not None and npm_hash != identity["npm"]["sha256"]:
        raise PublicationError("npm package bytes differ")
    if not isinstance(npm["provenance"], bool):
        raise PublicationError("npm provenance state is invalid")
    for name, tagged in npm["dist_tags"].items():
        if not isinstance(name, str) or not isinstance(tagged, str):
            raise PublicationError("npm dist-tag state is invalid")
        if tagged == version and npm_hash is None:
            raise PublicationError("npm dist-tag points to a missing package")
    if npm_hash is None:
        if npm["provenance"]:
            raise PublicationError("npm provenance points to a missing package")
        return "absent"
    if not npm["provenance"]:
        raise PublicationError("npm package provenance is missing")
    latest = npm["dist_tags"].get("latest")
    if is_prerelease(version):
        if latest == version:
            raise PublicationError("npm latest points to a release candidate")
        return "published-prerelease"
    if latest == version:
        return "published-latest"
    # Promotion must never move the default tag backward or over a version this release did not observe.
    if latest is not None and (not VERSION.fullmatch(latest) or version_key(latest) > version_key(version)):
        raise PublicationError(f"npm latest points to competing version {latest} and needs explicit resolution")
    return "published-candidate"


def release_notes(changelog: str, version: str) -> str:
    if not VERSION.fullmatch(version):
        raise PublicationError("release notes version is invalid")
    heading = re.compile(rf"^## \[{re.escape(version)}\] - [0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}$")
    lines = changelog.splitlines()
    starts = [index for index, line in enumerate(lines) if heading.fullmatch(line)]
    if len(starts) != 1:
        raise PublicationError(f"CHANGELOG.md needs exactly one dated section for {version}")
    section = []
    for line in lines[starts[0] + 1:]:
        if line.startswith("## ") or LINK_REFERENCE.fullmatch(line):
            break
        section.append(line)
    body = "\n".join(section).strip()
    if not body:
        raise PublicationError(f"CHANGELOG.md section for {version} is empty")
    return body + "\n"


def is_prerelease(version: str) -> bool:
    return "-rc." in version


def version_key(value: str) -> tuple[int, ...]:
    # A release follows each of its release candidates.
    core, _, candidate = value.partition("-rc.")
    return (*(int(part) for part in core.split(".")), 0 if candidate else 1, int(candidate or 0))


def rate_limit_wait(headers: Any, now: float) -> float | None:
    retry_after = str(headers.get("retry-after") or "")
    if retry_after.isdigit():
        return max(1.0, float(retry_after))
    reset = str(headers.get("x-ratelimit-reset") or "")
    if headers.get("x-ratelimit-remaining") == "0" and reset.isdigit():
        return max(0.0, int(reset) - now) + 1
    return None


def request_bytes(url: str, token: str | None = None) -> bytes | None:
    artifact = re.fullmatch(r"https://api[.]github[.]com/repos/trainstar/synchro/actions/artifacts/([1-9][0-9]*)/zip", url)
    if artifact:
        environment = os.environ.copy()
        if token:
            environment["GH_TOKEN"] = token
        try:
            result = subprocess.run(
                ["gh", "api", "--hostname", "github.com", f"repos/trainstar/synchro/actions/artifacts/{artifact[1]}/zip"],
                env=environment, capture_output=True, timeout=120, check=False,
            )
        except (OSError, subprocess.TimeoutExpired) as error:
            raise PublicationError("GitHub artifact download did not complete") from error
        if result.returncode != 0:
            raise PublicationError("GitHub artifact download failed")
        return result.stdout
    headers = {"Accept": "application/vnd.github+json", "User-Agent": "synchro-release-verifier"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
        headers["X-GitHub-Api-Version"] = "2022-11-28"
    request = urllib.request.Request(url, headers=headers)
    waited = 0.0
    while True:
        try:
            with urllib.request.urlopen(request, timeout=60) as response:
                return response.read()
        except urllib.error.HTTPError as error:
            if error.code == 404:
                return None
            wait = rate_limit_wait(error.headers, time.time()) if error.code in {403, 429} else None
            if wait is not None and waited + wait <= RATE_LIMIT_WAIT_SECONDS:
                print(f"release-publish: HTTP {error.code} rate limit, retry after {wait:.0f} s: {url}", file=sys.stderr)
                time.sleep(wait)
                waited += wait
                continue
            limits = ", ".join(
                f"{name}={error.headers.get(name) if error.headers else None}"
                for name in ("x-ratelimit-remaining", "x-ratelimit-reset", "retry-after")
            )
            raise PublicationError(f"request failed with HTTP {error.code} ({limits}): {url}") from error
        except urllib.error.URLError as error:
            raise PublicationError(f"request failed: {url}: {error.reason}") from error


def request_json(url: str, token: str | None = None) -> Any | None:
    data = request_bytes(url, token)
    if data is None:
        return None
    try:
        return json.loads(data)
    except json.JSONDecodeError as error:
        raise PublicationError(f"response is not JSON: {url}") from error


def fetch_paginated_collection(url: str, collection: str, token: str | None) -> list[dict]:
    items = []
    ids = set()
    total = None
    page = 1
    while True:
        response = request_json(f"{url}?per_page=100&page={page}", token)
        if not isinstance(response, dict) or not isinstance(response.get(collection), list):
            raise PublicationError(f"recovery {collection} response is invalid")
        if "total_count" in response:
            count = response["total_count"]
            if type(count) is not int or count < 0 or (total is not None and total != count):
                raise PublicationError(f"recovery {collection} count is invalid or changed")
            total = count
        batch = response[collection]
        for item in batch:
            if not isinstance(item, dict):
                raise PublicationError(f"recovery {collection} item is invalid")
            identifier = positive_identifier(item.get("id"), f"recovery {collection} ID")
            if identifier in ids:
                raise PublicationError(f"duplicate recovery {collection} ID {identifier}")
            ids.add(identifier)
            items.append(item)
        if len(batch) > 100 or (total is not None and len(items) > total):
            raise PublicationError(f"recovery {collection} exceeded the expected size")
        if len(batch) < 100 or len(items) == total:
            if total is not None and len(items) != total:
                raise PublicationError(f"incomplete recovery {collection}")
            return items
        page += 1


def recovery_time(value: Any, label: str) -> datetime.datetime:
    timestamp = r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|\+00:00)"
    if isinstance(value, str) and re.fullmatch(timestamp, value):
        try:
            return datetime.datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            pass
    raise PublicationError(f"invalid UTC timestamp for {label}")


def validate_recovery_run(run: Any, repository: str, run_id: str, source: str) -> None:
    if (not isinstance(run, dict) or run.get("status") != "completed"
            or positive_identifier(run.get("id"), "recovery owner ID") != run_id
            or run.get("path") != ".github/workflows/release.yml"
            or run.get("event") != "workflow_dispatch" or run.get("head_sha") != source
            or not isinstance(run.get("head_repository"), dict)
            or run["head_repository"].get("full_name") != repository
            or type(run.get("run_attempt")) is not int):
        raise PublicationError("recovery requires the original completed candidate owner")


def recovery_executions(jobs: dict[int, list[dict]], starts: dict[int, datetime.datetime],
                        names: set[str], run_id: str, source: str) -> dict[str, list[dict]]:
    """Keep the original execution when a rerun reports a copy with a new job ID."""
    executions = {name: [] for name in names}
    missing = object()

    def identity(job: dict) -> tuple:
        return (job["started_at"], job["completed_at"], job["conclusion"],
                job.get("runner_id", missing), job.get("runner_name", missing))

    for attempt in sorted(starts):
        next_start = starts.get(attempt + 1)
        for row in jobs[attempt]:
            name = row.get("name")
            if not isinstance(name, str) or name not in names:
                continue
            positive_identifier(row.get("id"), "recovery job ID")
            if (str(row.get("run_id")) != run_id or type(row.get("run_attempt")) is not int
                    or row["run_attempt"] != attempt or row.get("status") != "completed"
                    or row.get("head_sha", source) != source or not isinstance(row.get("conclusion"), str)
                    or (row.get("runner_id") is not None and type(row["runner_id"]) is not int)
                    or (row.get("runner_name") is not None and not isinstance(row["runner_name"], str))
                    or not isinstance(row.get("steps", []), list)):
                raise PublicationError(f"invalid recovery job for {name} in attempt {attempt}")
            started = recovery_time(row.get("started_at"), name)
            completed = recovery_time(row.get("completed_at"), name)
            if started > completed:
                raise PublicationError(f"reversed execution window for {name}")
            job = dict(row, started_at=started, completed_at=completed)
            history = executions[name]
            if started < starts[attempt]:
                matches = [prior for prior in history
                           if prior["run_attempt"] < attempt and identity(prior) == identity(job)]
                if len(matches) != 1:
                    raise PublicationError(f"unexplained earlier execution for {name} in attempt {attempt}")
                continue
            if next_start is not None and (started >= next_start or completed > next_start):
                raise PublicationError(f"execution crosses attempt boundary for {name}")
            if history and history[-1]["run_attempt"] == attempt:
                raise PublicationError(f"duplicate execution for {name} in attempt {attempt}")
            history.append(job)
    return executions


def match_recovery_artifacts(artifacts: list[dict], name: str, jobs: list[dict],
                             run_id: str, source: str) -> dict[int, dict]:
    """Associate every live artifact with exactly one real producer attempt."""
    matched = {}
    for artifact in artifacts:
        if artifact.get("name") != name or artifact.get("expired") is not False:
            continue
        owner = artifact.get("workflow_run")
        if not isinstance(owner, dict) or str(owner.get("id")) != run_id or owner.get("head_sha") != source:
            raise PublicationError(f"recovery evidence owner differs for {name}")
        normalize_sha256(artifact.get("digest"), f"{name} digest")
        created = recovery_time(artifact.get("created_at"), name)
        producers = [
            job for job in jobs if job["started_at"] <= created <= job["completed_at"]
            and not (job["conclusion"] == "cancelled" and not job.get("steps"))
        ]
        if len(producers) != 1:
            raise PublicationError(f"recovery evidence execution differs for {name}")
        attempt = producers[0]["run_attempt"]
        if attempt in matched:
            raise PublicationError(f"recovery has ambiguous evidence for {name} in attempt {attempt}")
        matched[attempt] = artifact
    return matched


def select_package_evidence(cell: str, jobs: list[dict], artifacts: list[dict],
                            run_id: str, source: str) -> tuple[dict, dict] | None:
    name = "package-evidence-server" if cell == "SUP-PG-LINUX-X64-001" else f"package-evidence-{cell}"
    matched = match_recovery_artifacts(artifacts, name, jobs, run_id, source)
    successes = [job for job in jobs if job["conclusion"] == "success"]
    if len(successes) > 1:
        raise PublicationError(f"multiple successful executions for {cell}")
    if not successes or jobs[-1]["conclusion"] != "success":
        return None
    winner = successes[0]
    artifact = matched.get(winner["run_attempt"])
    return (winner, artifact) if artifact is not None else None


def recovery_verifier(path: str) -> Any:
    # The dispatch checkout supplies the verifiers even after switching to the sealed source.
    script = Path(__file__).resolve().parents[1] / "verification" / path
    spec = importlib.util.spec_from_file_location(f"recovery_{script.stem}", script)
    if not script.is_file() or not spec or not spec.loader:
        raise PublicationError(f"missing recovery verifier {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def stage_package_evidence(data: bytes, cell: str, repo_root: Path, release_manifest: Path,
                           verifier: Any, upgrades: Any, stage: Path) -> None:
    try:
        with zipfile.ZipFile(io.BytesIO(data)) as archive:
            names = archive.namelist()
            if len(names) != len(set(names)):
                raise ValueError("duplicate ZIP member")
            cell_names = {f"{cell}.json", f"cells/{cell}.json"}
            records = cell_names.intersection(names)
            if len(records) != 1:
                raise ValueError("expected exactly one cell record")
            record_path = records.pop()
            upgrade_path = f"upgrades/{cell}.json" if upgrades and cell in upgrades.CELLS else None
            sidecars = {"environment", f"{record_path}.environments"}
            for member in archive.infolist():
                name = member.filename
                if (name != member.orig_filename or name.startswith("/") or "\\" in name or ".." in name.split("/")
                        or re.match(r"^[a-zA-Z]:", name)):
                    raise ValueError("unsafe ZIP path")
                if (name.endswith(".json") and name not in (record_path, upgrade_path)
                        and name.rpartition("/")[0] not in sidecars):
                    raise ValueError(f"unexpected JSON record {name}")
            cell_data = archive.read(record_path)
            upgrade_data = archive.read(upgrade_path) if upgrade_path else None
        unique = verifier.support_environments.reject_duplicate_members
        record = json.loads(cell_data, object_pairs_hook=unique)
        verifier.validate_manifest_cell(repo_root, cell, record, release_manifest)
        if upgrade_data is not None:
            upgrade_record = json.loads(upgrade_data, object_pairs_hook=unique)
            upgrades.verify_record(upgrade_record, cell, release_manifest, repo_root=repo_root)
    except (ValueError, TypeError, KeyError, OSError, RuntimeError, subprocess.CalledProcessError,
            zipfile.BadZipFile, zlib.error) as error:
        raise PublicationError(f"recovery evidence did not validate for {cell}: {error}") from error
    for directory, content in (("cells", cell_data), ("upgrades", upgrade_data)):
        if content is not None:
            (stage / directory).mkdir(exist_ok=True)
            (stage / directory / f"{cell}.json").write_bytes(content)


def recover_package_cells(repo_root: Path, release_manifest: Path, repository: str, run_id: str,
                          output_dir: Path, token: str | None) -> dict[str, Any]:
    """Retain verified successful cells from the original sealed owner."""
    run_id = positive_identifier(run_id, "recovery run ID")
    manifest_sha256 = sha256_file(release_manifest)
    manifest = load_json(release_manifest, "release manifest")
    identity = manifest.get("source") if isinstance(manifest, dict) else None
    source = identity.get("commit") if isinstance(identity, dict) else None
    if not isinstance(source, str) or not COMMIT.fullmatch(source):
        raise PublicationError("invalid recovery source commit")
    build = manifest.get("build")
    if (not isinstance(build, dict) or str(build.get("run_id")) != run_id
            or type(build.get("run_attempt")) is not int or build["run_attempt"] < 1):
        raise PublicationError("recovery manifest belongs to another artifact owner")
    owner_attempt = build["run_attempt"]
    actions = f"https://api.github.com/repos/{repository}/actions"
    run_url = f"{actions}/runs/{run_id}"
    run = request_json(run_url, token)
    validate_recovery_run(run, repository, run_id, source)
    latest_attempt = run["run_attempt"]
    if latest_attempt < owner_attempt:
        raise PublicationError("recovery owner attempt has not completed")

    starts = {}
    jobs = {}
    for attempt in range(1, latest_attempt + 1):
        url = f"{run_url}/attempts/{attempt}"
        current = request_json(url, token)
        validate_recovery_run(current, repository, run_id, source)
        starts[attempt] = recovery_time(current.get("run_started_at"), f"attempt {attempt}")
        if current["run_attempt"] != attempt or (attempt > 1 and starts[attempt] < starts[attempt - 1]):
            raise PublicationError(f"invalid recovery attempt {attempt}")
        jobs[attempt] = fetch_paginated_collection(f"{url}/jobs", "jobs", token)
    artifacts = fetch_paginated_collection(f"{run_url}/artifacts", "artifacts", token)

    verifier = recovery_verifier("packaged_smoke.py")
    upgrades = None
    if "release-test-upgrade:" in (repo_root / "Makefile").read_text():
        upgrades = recovery_verifier("consumers/upgrade/sealed_result.py")
    required = set(verifier.required_cells(repo_root))
    package_names = {cell: "package server Ubuntu 24.04 x64" if cell == "SUP-PG-LINUX-X64-001"
                     else f"package {cell}" for cell in required}
    seal_name = "seal or restore candidate"
    executions = recovery_executions(jobs, starts, set(package_names.values()) | {seal_name}, run_id, source)
    seals = executions[seal_name]
    if len(seals) != 1 or seals[0]["run_attempt"] != owner_attempt or seals[0]["conclusion"] != "success":
        raise PublicationError("recovery requires one successful seal in the owner attempt")
    for name in ("sealed-release", "publication-sealed-candidate"):
        if not match_recovery_artifacts(artifacts, name, seals, run_id, source):
            raise PublicationError(f"missing live {name} artifact")

    accepted = []
    rejected_failed_cells = []
    lineage = []
    output_dir.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=output_dir.parent) as temporary:
        stage = Path(temporary) / "evidence"
        stage.mkdir()
        for cell in sorted(required):
            producers = executions[package_names[cell]]
            for job in producers:
                if job["started_at"] < seals[0]["completed_at"]:
                    raise PublicationError(f"package execution preceded the seal for {cell}")
                if job["conclusion"] in {"failure", "cancelled", "timed_out"}:
                    rejected_failed_cells.append({"cell_id": cell, "job_id": job["id"],
                                                  "conclusion": job["conclusion"], "run_attempt": job["run_attempt"]})
            selected = select_package_evidence(cell, producers, artifacts, run_id, source)
            if selected is None:
                continue
            producer, artifact = selected
            artifact_id = str(artifact["id"])
            archive_bytes = request_bytes(f"{actions}/artifacts/{artifact_id}/zip", token)
            if archive_bytes is None or sha256_bytes(archive_bytes) != normalize_sha256(artifact["digest"], cell):
                raise PublicationError(f"recovery evidence digest differs for {cell}")
            stage_package_evidence(archive_bytes, cell, repo_root, release_manifest, verifier, upgrades, stage)
            accepted.append(cell)
            lineage.append({"cell_id": cell, "artifact_id": artifact_id, "artifact_digest": artifact["digest"],
                            "job_id": producer["id"], "run_attempt": producer["run_attempt"]})

        final = request_json(run_url, token)
        validate_recovery_run(final, repository, run_id, source)
        if final["run_attempt"] != latest_attempt or sha256_file(release_manifest) != manifest_sha256:
            raise PublicationError("owner attempt or release manifest changed during recovery")
        stage.replace(output_dir)
    return {"source_commit": source, "owner_run_id": run_id, "manifest_sha256": manifest_sha256,
            "accepted_cells": accepted, "missing_cells": sorted(required.difference(accepted)),
            "rejected_failed_cells": rejected_failed_cells, "lineage": lineage}


def verify_recovery_tooling(repo_root: Path, source_commit: str, dispatch_commit: str) -> None:
    """Reject product changes in a recovery workflow revision."""
    validate_candidate_identity(source_commit, "0.0.0")
    validate_candidate_identity(dispatch_commit, "0.0.0")
    changed = subprocess.run(["git", "diff", "--name-only", source_commit, dispatch_commit],
                             cwd=repo_root, text=True, capture_output=True, check=True).stdout.splitlines()
    allowed = {"Makefile", "RELEASE.md", "scripts/release-publish.py", "verification/packaged_smoke.py",
               "verification/consumers/go/test-consumer.sh",
               "verification/packaged-smoke-cell.schema.json", "verification/test_packaged_smoke.py"}
    prefixes = (".github/", "scripts/ci/", "verification/consumers/upgrade/", "docs/")
    if any(path not in allowed and not path.startswith(prefixes) for path in changed):
        raise PublicationError("recovery dispatch contains product or unsupported validation changes")


def central_authorization() -> str:
    username = os.environ.get("MAVEN_CENTRAL_USERNAME", "")
    password = os.environ.get("MAVEN_CENTRAL_PASSWORD", "")
    if not username or not password:
        raise PublicationError("MAVEN_CENTRAL_USERNAME and MAVEN_CENTRAL_PASSWORD are required")
    token = base64.b64encode(f"{username}:{password}".encode("utf-8")).decode("ascii")
    return f"Bearer {token}"


def central_request(path: str, *, data: bytes = b"", content_type: str | None = None, method: str = "POST") -> bytes:
    headers = {"Authorization": central_authorization(), "User-Agent": "synchro-release-publisher"}
    if content_type:
        headers["Content-Type"] = content_type
    request = urllib.request.Request(CENTRAL_API + path, data=data if method == "POST" else None, headers=headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=120) as response:
            return response.read()
    except urllib.error.HTTPError as error:
        raise PublicationError(f"Central request failed with HTTP {error.code}: {path}") from error
    except urllib.error.URLError as error:
        raise PublicationError(f"Central request failed: {path}: {error.reason}") from error


def central_json(path: str, *, method: str = "POST") -> Any:
    data = central_request(path, method=method)
    try:
        return json.loads(data)
    except json.JSONDecodeError as error:
        raise PublicationError(f"Central response is not JSON: {path}") from error


def central_upload(bundle: Path, name: str) -> str:
    if not bundle.is_file() or bundle.is_symlink():
        raise PublicationError("sealed Maven bundle is missing or unsafe")
    boundary = "synchro-release-boundary"
    body = (
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="bundle"; filename="{bundle.name}"\r\n'
        "Content-Type: application/octet-stream\r\n\r\n"
    ).encode("ascii") + bundle.read_bytes() + f"\r\n--{boundary}--\r\n".encode("ascii")
    query = urllib.parse.urlencode({"name": name, "publishingType": "USER_MANAGED"})
    identifier = central_request(f"/upload?{query}", data=body, content_type=f"multipart/form-data; boundary={boundary}").decode("ascii", "strict").strip()
    if not identifier or any(character.isspace() for character in identifier):
        raise PublicationError("Central upload returned an invalid deployment identifier")
    return identifier


def bearer_json(url: str, token: str, label: str, *, method: str = "GET") -> Any:
    request = urllib.request.Request(
        url,
        data=b"" if method == "POST" else None,
        headers={"Authorization": f"Bearer {token}", "Accept": "application/json", "User-Agent": "synchro-release-publisher"},
        method=method,
    )
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            return json.loads(response.read())
    except urllib.error.HTTPError as error:
        raise PublicationError(f"{label} failed with HTTP {error.code}") from error
    except urllib.error.URLError as error:
        raise PublicationError(f"{label} failed: {error.reason}") from error
    except json.JSONDecodeError as error:
        raise PublicationError(f"{label} response is not JSON") from error


def verify_npm_trusted_publishing() -> None:
    # This is the token exchange that npm CLI 11.6.2 runs before an OIDC publish (lib/utils/oidc.js).
    request_url = os.environ.get("ACTIONS_ID_TOKEN_REQUEST_URL", "")
    request_token = os.environ.get("ACTIONS_ID_TOKEN_REQUEST_TOKEN", "")
    if not request_url or not request_token:
        raise PublicationError("GitHub OIDC token request is unavailable")
    separator = "&" if "?" in request_url else "?"
    audience = urllib.parse.urlencode({"audience": NPM_OIDC_AUDIENCE})
    identity = bearer_json(f"{request_url}{separator}{audience}", request_token, "GitHub OIDC token request")
    id_token = identity.get("value") if isinstance(identity, dict) else None
    if not isinstance(id_token, str) or not id_token:
        raise PublicationError("GitHub OIDC token response is invalid")
    exchange_url = f"{NPM_REGISTRY}/-/npm/v1/oidc/token/exchange/package/{NPM_PACKAGE.replace('/', '%2f')}"
    exchanged = bearer_json(exchange_url, id_token, "npm trusted publishing token exchange", method="POST")
    if not isinstance(exchanged, dict) or not isinstance(exchanged.get("token"), str) or not exchanged["token"]:
        raise PublicationError("npm trusted publishing token exchange returned no token")


def central_recovery_action(deployment_state: str) -> str:
    if deployment_state in {"PENDING", "VALIDATING"}:
        return "wait"
    if deployment_state in {"VALIDATED", "FAILED"}:
        return "replace"
    if deployment_state in {"PUBLISHING", "PUBLISHED"}:
        return "continue"
    raise PublicationError("Central deployment state is unsupported for recovery")


def list_central_deployments(name: str, *, page_size: int = 100) -> dict[str, Any]:
    deployments: list[dict[str, Any]] = []
    page = 0
    expected_page_count: int | None = None
    expected_total: int | None = None
    while True:
        query = urllib.parse.urlencode({
            "deploymentName": name,
            "page": page,
            "size": page_size,
            "sortField": "deploymentName",
            "sortDirection": "asc",
        })
        value = central_json(f"/deployments?{query}", method="GET")
        if not isinstance(value, dict):
            raise PublicationError("Central deployment list response is invalid")
        items = value.get("deployments")
        response_page = value.get("page")
        response_page_size = value.get("pageSize")
        page_count = value.get("pageCount")
        total = value.get("totalResultCount")
        if (
            not isinstance(items, list)
            or any(not isinstance(item, dict) for item in items)
            or isinstance(response_page, bool)
            or not isinstance(response_page, int)
            or response_page != page
            or isinstance(response_page_size, bool)
            or not isinstance(response_page_size, int)
            or response_page_size <= 0
            or isinstance(page_count, bool)
            or not isinstance(page_count, int)
            or page_count < 0
            or isinstance(total, bool)
            or not isinstance(total, int)
            or total < 0
        ):
            raise PublicationError("Central deployment list response is invalid")
        if expected_page_count is None:
            expected_page_count = page_count
            expected_total = total
        elif page_count != expected_page_count or total != expected_total:
            raise PublicationError("Central deployment list changed during pagination")
        deployments.extend(items)
        if page_count == 0 or page + 1 >= page_count:
            break
        page += 1
    if expected_total is None or len(deployments) != expected_total:
        raise PublicationError("Central deployment list is incomplete")
    return {
        "deployments": deployments,
        "page": 0,
        "pageSize": page_size,
        "pageCount": expected_page_count,
        "totalResultCount": expected_total,
    }


def successful_ci_run(
    repository: str,
    sha: str,
    token: str | None,
    *,
    tooling_only: bool = False,
    expected_run_id: str | None = None,
    expected_run_attempt: int | None = None,
) -> dict[str, Any]:
    if repository != "trainstar/synchro":
        raise PublicationError("publication repository is invalid")
    if not COMMIT.fullmatch(sha):
        raise PublicationError("CI run commit is invalid")
    if expected_run_id is not None:
        run_id = positive_identifier(expected_run_id, "expected CI run ID")
        if expected_run_attempt is None or expected_run_attempt < 1:
            raise PublicationError("expected CI run attempt must be a positive integer")
        url = f"https://api.github.com/repos/{repository}/actions/runs/{run_id}/attempts/{expected_run_attempt}"
        run = request_json(url, token)
        if (
            not isinstance(run, dict)
            or str(run.get("id")) != run_id
            or run.get("run_attempt") != expected_run_attempt
            or run.get("head_sha") != sha
            or run.get("event") != "push"
            or run.get("head_branch") != "master"
            or run.get("path") != ".github/workflows/ci.yml"
            or run.get("status") != "completed"
            or run.get("conclusion") != "success"
        ):
            raise PublicationError("sealed candidate CI run and attempt do not match a successful master CI push")
        return run
    # The filtered run list can omit a run for a few minutes after it completes.
    url = (
        f"https://api.github.com/repos/{repository}/actions/workflows/ci.yml/runs"
        f"?branch=master&event=push&head_sha={sha}&per_page=100"
    )
    for attempt in range(1, CI_RUN_LOOKUP_ATTEMPTS + 1):
        value = request_json(url, token)
        runs = value.get("workflow_runs") if isinstance(value, dict) else None
        if not isinstance(runs, list):
            raise PublicationError("CI run list is invalid")
        matches = [
            run for run in runs
            if isinstance(run, dict)
            and run.get("head_sha") == sha
            and run.get("event") == "push"
            and run.get("head_branch") == "master"
            and run.get("path") == ".github/workflows/ci.yml"
            and (tooling_only or (run.get("status") == "completed" and run.get("conclusion") == "success"))
            and isinstance(run.get("run_attempt"), int)
        ]
        for run in sorted(matches, key=lambda run: run["run_attempt"], reverse=True):
            if tooling_only:
                result = request_json(f"https://api.github.com/repos/{repository}/actions/runs/{run['id']}/jobs?per_page=100", token)
                jobs = result.get("jobs", []) if isinstance(result, dict) else []
                required = {"source quality", "CodeQL / result", "dependency scan / result"}
                passed = {j.get("name") for j in jobs if j.get("conclusion") == "success"}
                if not required.issubset(passed):
                    continue
            return run
        if attempt < CI_RUN_LOOKUP_ATTEMPTS:
            print(f"release-publish: no successful master CI push run for {sha} yet, attempt {attempt}", file=sys.stderr)
            time.sleep(CI_RUN_LOOKUP_DELAY_SECONDS)
    raise PublicationError("exact commit has no successful completed CI push run on master")


def github_release(repository: str, tag: str, token: str | None, include_drafts: bool = False) -> dict[str, Any] | None:
    if repository != "trainstar/synchro":
        raise PublicationError("publication repository is invalid")
    if not tag.startswith("v") or not VERSION.fullmatch(tag[1:]):
        raise PublicationError("GitHub release tag is invalid")
    api = f"https://api.github.com/repos/{repository}"
    if not include_drafts:
        # This endpoint returns only a published release, also for an authenticated request.
        value = request_json(f"{api}/releases/tags/{urllib.parse.quote(tag, safe='')}", token)
        if value is not None and (not isinstance(value, dict) or value.get("tag_name") != tag):
            raise PublicationError("GitHub release identity differs")
        return value
    if token is None:
        raise PublicationError("GitHub draft lookup requires a token")

    page = 1
    selected = None
    seen: set[str] = set()
    while True:
        releases = request_json(f"{api}/releases?per_page=100&page={page}", token)
        if not isinstance(releases, list):
            raise PublicationError("GitHub release list is invalid")
        for value in releases:
            if not isinstance(value, dict) or not isinstance(value.get("tag_name"), str):
                raise PublicationError("GitHub release list identity is invalid")
            identifier = positive_identifier(value.get("id"), "GitHub release ID")
            if identifier in seen:
                raise PublicationError("GitHub release list repeats an identity")
            seen.add(identifier)
            if value["tag_name"] == tag:
                if selected is not None:
                    raise PublicationError("GitHub release tag has multiple releases")
                selected = value
        if len(releases) < 100:
            return selected
        page += 1


def observe_public(identity: dict[str, Any], repository: str, token: str | None, include_drafts: bool = False) -> dict[str, Any]:
    tags, github = observe_github(identity, repository, token, include_drafts)
    return {"tags": tags, "github": github, "maven": observe_maven(identity), "npm": observe_npm(identity)}


def observe_github(
    identity: dict[str, Any], repository: str, token: str | None, include_drafts: bool,
) -> tuple[dict[str, str | None], dict[str, Any] | None]:
    if repository != "trainstar/synchro":
        raise PublicationError("publication repository is invalid")
    api = f"https://api.github.com/repos/{repository}"
    tags: dict[str, str | None] = {}
    for tag in (identity["root_tag"], identity["go_tag"]):
        encoded = urllib.parse.quote(tag, safe="")
        value = request_json(f"{api}/git/ref/tags/{encoded}", token)
        tags[tag] = None if value is None else str(value.get("object", {}).get("sha", ""))

    release_value = github_release(repository, identity["root_tag"], token, include_drafts)
    latest_value = request_json(f"{api}/releases/latest", token)
    github: dict[str, Any] | None = None
    if release_value is not None:
        if not isinstance(release_value, dict) or not isinstance(release_value.get("assets"), list):
            raise PublicationError("GitHub release response is invalid")
        assets: dict[str, str] = {}
        for asset in release_value["assets"]:
            if not isinstance(asset, dict) or not isinstance(asset.get("name"), str) or not isinstance(asset.get("browser_download_url"), str):
                raise PublicationError("GitHub release asset response is invalid")
            digest_value = asset.get("digest")
            if release_value.get("draft") and digest_value is not None:
                digest = normalize_sha256(digest_value, "GitHub release asset digest")
            else:
                # A public asset downloads without a token, which proves anonymous consumer access.
                data = request_bytes(asset["browser_download_url"])
                if data is None:
                    raise PublicationError("GitHub release asset is unavailable")
                digest = sha256_bytes(data)
            if not SHA256.fullmatch(digest) or asset["name"] in assets:
                raise PublicationError("GitHub release asset is unavailable or duplicated")
            assets[asset["name"]] = digest
        latest = isinstance(latest_value, dict) and latest_value.get("id") == release_value.get("id")
        github = {"draft": release_value.get("draft"), "prerelease": release_value.get("prerelease"), "latest": latest, "assets": assets}
    return tags, github


def observe_npm(identity: dict[str, Any]) -> dict[str, Any]:
    version = identity["version"]
    npm_root = request_json(f"{NPM_REGISTRY}/{urllib.parse.quote(NPM_PACKAGE, safe='@')}")
    npm_hash = None
    npm_provenance = False
    dist_tags: dict[str, str] = {}
    if npm_root is not None:
        if not isinstance(npm_root, dict):
            raise PublicationError("npm registry response is invalid")
        raw_tags = npm_root.get("dist-tags", {})
        if not isinstance(raw_tags, dict):
            raise PublicationError("npm registry dist-tags are invalid")
        dist_tags = {str(key): str(value) for key, value in raw_tags.items()}
        versions = npm_root.get("versions", {})
        if not isinstance(versions, dict):
            raise PublicationError("npm registry versions are invalid")
        package = versions.get(version)
        if package is not None:
            distribution = package.get("dist") if isinstance(package, dict) else None
            tarball_url = distribution.get("tarball") if isinstance(distribution, dict) else None
            if not isinstance(tarball_url, str):
                raise PublicationError("npm package tarball URL is missing")
            data = request_bytes(tarball_url)
            if data is None:
                raise PublicationError("npm package tarball is unavailable")
            npm_hash = sha256_bytes(data)
            npm_provenance = has_npm_provenance(distribution)
    return {"sha256": npm_hash, "dist_tags": dist_tags, "provenance": npm_provenance}


def observe_maven(identity: dict[str, Any]) -> dict[str, Any]:
    public_maven: dict[str, str] = {}
    for relative in identity["maven_entries"]:
        data = request_bytes(f"{MAVEN_BASE}/{urllib.parse.quote(relative, safe='/.-')}")
        if data is not None:
            public_maven[relative] = sha256_bytes(data)
    return {"public_files": public_maven}


def central_deployments(value: Any) -> list[dict[str, Any]]:
    if isinstance(value, list):
        return [item for item in value if isinstance(item, dict)]
    if isinstance(value, dict):
        for key in ("deployments", "items", "content"):
            if key in value:
                return central_deployments(value[key])
    raise PublicationError("Central deployment list response is invalid")


def select_central(value: Any, name: str) -> dict[str, Any] | None:
    matches = []
    for deployment in central_deployments(value):
        deployment_name = deployment.get("deploymentName", deployment.get("name"))
        if deployment_name == name:
            identifier = deployment.get("deploymentId", deployment.get("id"))
            state = deployment.get("deploymentState", deployment.get("state"))
            if not isinstance(identifier, str) or not identifier or state not in MAVEN_STATES:
                raise PublicationError("matching Central deployment is malformed")
            matches.append({"deployment_id": identifier, "deployment_name": name, "deployment_state": state})
    if len(matches) > 1:
        raise PublicationError("Central contains duplicate deterministic deployment names")
    return matches[0] if matches else None


def identity_for_directory(release_dir: Path) -> dict[str, Any]:
    identity = release_identity(release_dir)
    identity["maven_entries"] = maven_entries(release_dir / identity["maven_bundle"]["path"])
    return identity


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)
    identity_parser = subparsers.add_parser("identity")
    identity_parser.add_argument("--release-dir", type=Path, required=True)
    identity_parser.add_argument("--output", type=Path, required=True)
    observe_parser = subparsers.add_parser("observe-public")
    observe_parser.add_argument("--release-dir", type=Path, required=True)
    observe_parser.add_argument("--repository", default="trainstar/synchro")
    observe_parser.add_argument("--github-token-environment", default="GITHUB_TOKEN")
    observe_parser.add_argument("--include-drafts", action="store_true")
    observe_parser.add_argument("--output", type=Path, required=True)
    registry_parser = subparsers.add_parser("registry-status")
    registry_parser.add_argument("--release-dir", type=Path, required=True)
    registry_parser.add_argument("--registry", choices=("maven", "npm"), required=True)
    ci_run_parser = subparsers.add_parser("ci-run")
    ci_run_parser.add_argument("--sha", required=True)
    ci_run_parser.add_argument("--repository", default="trainstar/synchro")
    ci_run_parser.add_argument("--github-token-environment", default="GITHUB_TOKEN")
    ci_run_parser.add_argument("--output", type=Path, required=True)
    ci_run_parser.add_argument("--tooling-only", action="store_true")
    ci_run_parser.add_argument("--expected-run-id")
    ci_run_parser.add_argument("--expected-run-attempt", type=int)
    recovery_parser = subparsers.add_parser("recover-package-cells")
    recovery_parser.add_argument("--repo-root", type=Path, required=True)
    recovery_parser.add_argument("--release-manifest", type=Path, required=True)
    recovery_parser.add_argument("--run-id", required=True)
    recovery_parser.add_argument("--cells-dir", type=Path, required=True)
    recovery_parser.add_argument("--output", type=Path, required=True)
    tooling_parser = subparsers.add_parser("verify-recovery-tooling")
    tooling_parser.add_argument("--repo-root", type=Path, required=True)
    tooling_parser.add_argument("--source-commit", required=True)
    tooling_parser.add_argument("--dispatch-commit", required=True)
    github_parser = subparsers.add_parser("github-release")
    github_parser.add_argument("--tag", required=True)
    github_parser.add_argument("--repository", default="trainstar/synchro")
    github_parser.add_argument("--github-token-environment", default="GITHUB_TOKEN")
    github_parser.add_argument("--output", type=Path, required=True)
    select_parser = subparsers.add_parser("central-select")
    select_parser.add_argument("--input", type=Path, required=True)
    select_parser.add_argument("--name", required=True)
    select_parser.add_argument("--output", type=Path, required=True)
    subparsers.add_parser("npm-trusted-publishing")
    central_list_parser = subparsers.add_parser("central-list")
    central_list_parser.add_argument("--name", required=True)
    central_list_parser.add_argument("--output", type=Path, required=True)
    central_status_parser = subparsers.add_parser("central-status")
    central_status_parser.add_argument("--deployment-id", required=True)
    central_status_parser.add_argument("--output", type=Path, required=True)
    central_upload_parser = subparsers.add_parser("central-upload")
    central_upload_parser.add_argument("--bundle", type=Path, required=True)
    central_upload_parser.add_argument("--name", required=True)
    central_upload_parser.add_argument("--output", type=Path, required=True)
    central_recovery_parser = subparsers.add_parser("central-recovery-action")
    central_recovery_parser.add_argument("--state", required=True)
    central_publish_parser = subparsers.add_parser("central-publish")
    central_publish_parser.add_argument("--deployment-id", required=True)
    central_drop_parser = subparsers.add_parser("central-drop")
    central_drop_parser.add_argument("--deployment-id", required=True)
    receipt_parser = subparsers.add_parser("verify-receipt")
    receipt_parser.add_argument("--receipt", type=Path, required=True)
    receipt_parser.add_argument("--artifact", type=Path, required=True)
    receipt_parser.add_argument("--release-manifest", type=Path, required=True)
    receipt_parser.add_argument("--expected-run-id", required=True)
    receipt_parser.add_argument("--output", type=Path, required=True)
    notes_parser = subparsers.add_parser("release-notes")
    notes_parser.add_argument("--changelog", type=Path, required=True)
    notes_parser.add_argument("--version", required=True)
    notes_parser.add_argument("--output", type=Path, required=True)
    candidate_parser = subparsers.add_parser("validate-candidate")
    candidate_parser.add_argument("--source-commit", required=True)
    candidate_parser.add_argument("--version", required=True)
    args = parser.parse_args()
    try:
        if args.command == "identity":
            write_json(args.output, identity_for_directory(args.release_dir.resolve()))
        elif args.command == "observe-public":
            identity = identity_for_directory(args.release_dir.resolve())
            token = os.environ.get(args.github_token_environment, "").strip() or None
            state = observe_public(identity, args.repository, token, args.include_drafts)
            write_json(args.output, state)
            write_json(args.output.with_name(args.output.stem + "-classification.json"), classify_publication(identity, state))
        elif args.command == "registry-status":
            identity = identity_for_directory(args.release_dir.resolve())
            if args.registry == "maven":
                print(classify_maven(identity, observe_maven(identity)))
            else:
                print(classify_npm(identity, observe_npm(identity)))
        elif args.command == "ci-run":
            token = os.environ.get(args.github_token_environment, "").strip() or None
            write_json(
                args.output,
                successful_ci_run(
                    args.repository,
                    args.sha,
                    token,
                    tooling_only=args.tooling_only,
                    expected_run_id=args.expected_run_id,
                    expected_run_attempt=args.expected_run_attempt,
                ),
            )
        elif args.command == "recover-package-cells":
            write_json(args.output, recover_package_cells(args.repo_root.resolve(), args.release_manifest.resolve(),
                       "trainstar/synchro", args.run_id, args.cells_dir.resolve(), os.environ.get("GITHUB_TOKEN")))
        elif args.command == "verify-recovery-tooling":
            verify_recovery_tooling(args.repo_root.resolve(), args.source_commit, args.dispatch_commit)
        elif args.command == "github-release":
            token = os.environ.get(args.github_token_environment, "").strip() or None
            value = github_release(args.repository, args.tag, token, include_drafts=True)
            if value is None:
                raise PublicationError("GitHub release is not available")
            write_json(args.output, value)
        elif args.command == "central-select":
            write_json(args.output, select_central(load_json(args.input, "Central deployments"), args.name))
        elif args.command == "npm-trusted-publishing":
            verify_npm_trusted_publishing()
        elif args.command == "central-list":
            write_json(args.output, list_central_deployments(args.name))
        elif args.command == "central-status":
            query = urllib.parse.urlencode({"id": args.deployment_id})
            write_json(args.output, central_json(f"/status?{query}"))
        elif args.command == "central-upload":
            identifier = central_upload(args.bundle.resolve(), args.name)
            write_json(args.output, {"deployment_id": identifier})
        elif args.command == "central-recovery-action":
            print(central_recovery_action(args.state))
        elif args.command == "central-publish":
            central_request(f"/deployment/{urllib.parse.quote(args.deployment_id, safe='')}")
        elif args.command == "central-drop":
            central_request(
                f"/deployment/{urllib.parse.quote(args.deployment_id, safe='')}",
                method="DELETE",
            )
        elif args.command == "verify-receipt":
            write_json(
                args.output,
                verify_sealed_receipt(
                    load_json(args.receipt, "sealed artifact receipt"),
                    load_json(args.artifact, "sealed artifact API response"),
                    load_json(args.release_manifest, "sealed release manifest"),
                    args.expected_run_id,
                ),
            )
        elif args.command == "release-notes":
            changelog = args.changelog.read_text(encoding="utf-8")
            args.output.write_text(release_notes(changelog, args.version), encoding="utf-8")
        elif args.command == "validate-candidate":
            validate_candidate_identity(args.source_commit, args.version)
        else:
            raise PublicationError(f"unsupported command {args.command}")
    except PublicationError as error:
        print(f"release-publish: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
