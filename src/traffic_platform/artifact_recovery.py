"""Restore checksum-pinned artifacts from exact Hub revisions, without executing archives."""

import hashlib
import json
import os
import re
import stat
import tarfile
import tempfile
import zipfile
from contextlib import contextmanager
from pathlib import Path, PurePosixPath

from .sources import sha256_file


def require(condition, message):
    if not condition:
        raise ValueError(message)


def relative_path(value):
    require(isinstance(value, str) and value and not value.startswith("/")
            and "\\" not in value and all(p not in ("", ".", "..") for p in value.split("/")),
            "UNSAFE_ARTIFACT_PATH")
    return PurePosixPath(value)


def artifact_path(root, value):
    name = relative_path(value)
    require(name.parts[0] == "artifacts" and len(name.parts) > 1, "ARTIFACT_MUST_BE_UNDER_ARTIFACTS")
    path = Path(root) / str(name)
    require(path.resolve().is_relative_to(Path(root).resolve()) and not path.is_symlink(),
            "ARTIFACT_PATH_ESCAPES_REPOSITORY_OR_IS_SYMLINK")
    return path


def artifact_records(manifest):
    return ([item for section in ("dataset", "graph", "detector") for item in manifest[section]["files"]]
            + [model["checkpoint"] for model in manifest["models"]])


def validate_manifest(root, manifest):
    require(manifest.get("schema_version") == 1, "UNSUPPORTED_ARTIFACT_MANIFEST")
    sources = manifest.get("recovery_sources", {})
    records = artifact_records(manifest)
    require(bool(records) and bool(sources), "MISSING_ARTIFACT_RECOVERY_SOURCES")
    names = set()
    for source in sources.values():
        require(source.get("repo_type") in ("model", "dataset"), "INVALID_RECOVERY_REPO_TYPE")
        repo = relative_path(source["repo_id"])
        require(len(repo.parts) == 2, "RECOVERY_REPO_REQUIRES_OWNER_AND_NAME")
        require(re.fullmatch(r"[a-f0-9]{40}", source.get("revision", "")), "RECOVERY_REQUIRES_FULL_REVISION")
        require(re.fullmatch(r"[a-f0-9]{64}", source.get("sha256", "")), "INVALID_SOURCE_SHA256")
        require(source.get("format") in ("file", "zip", "tar.gz"), "UNSUPPORTED_RECOVERY_FORMAT")
        require(type(source.get("bytes")) is int and source["bytes"] > 0, "INVALID_SOURCE_SIZE")
        relative_path(source["path"])
    for record in records:
        artifact_path(root, record["path"])
        require(record["path"] not in names, "DUPLICATE_ARTIFACT_DESTINATION")
        names.add(record["path"])
        require(re.fullmatch(r"[a-f0-9]{64}", record.get("sha256", "")), "INVALID_ARTIFACT_SHA256")
        require(type(record.get("bytes")) is int and record["bytes"] > 0, "INVALID_ARTIFACT_SIZE")
        recovery = record.get("recovery", {})
        require(recovery.get("source_id") in sources, "MISSING_ARTIFACT_SOURCE")
        source = sources[recovery["source_id"]]
        if source["format"] == "file":
            require("member" not in recovery and record["sha256"] == source["sha256"]
                    and record["bytes"] == source["bytes"], "DIRECT_SOURCE_IDENTITY_MISMATCH")
        else:
            relative_path(recovery.get("member"))
    return records


def matches(path, record):
    return path.is_file() and path.stat().st_size == record["bytes"] and sha256_file(path) == record["sha256"]


def hub_download(source, cache_dir):
    from huggingface_hub import hf_hub_download

    # Authentication uses HF_TOKEN or the caller's existing login; no token is persisted in reports.
    return Path(hf_hub_download(repo_id=source["repo_id"], repo_type=source["repo_type"],
                               filename=source["path"], revision=source["revision"], cache_dir=str(cache_dir)))


@contextmanager
def member_stream(path, source, record):
    if source["format"] == "file":
        with open(path, "rb") as stream:
            yield stream
        return
    member = record["recovery"]["member"]
    if source["format"] == "zip":
        with zipfile.ZipFile(path) as archive:
            entries = [info for info in archive.infolist() if info.filename == member]
            require(len(entries) == 1, "ARCHIVE_MEMBER_MISSING_OR_DUPLICATED")
            info = entries[0]
            require(not info.is_dir() and not stat.S_ISLNK(info.external_attr >> 16), "ARCHIVE_MEMBER_NOT_FILE")
            require(info.file_size == record["bytes"], "ARCHIVE_MEMBER_SIZE_MISMATCH")
            with archive.open(info) as stream:
                yield stream
    else:
        with tarfile.open(path, "r:gz") as archive:
            entries = [info for info in archive.getmembers() if info.name == member]
            require(len(entries) == 1, "ARCHIVE_MEMBER_MISSING_OR_DUPLICATED")
            info = entries[0]
            require(info.isfile(), "ARCHIVE_MEMBER_NOT_FILE")
            require(info.size == record["bytes"], "ARCHIVE_MEMBER_SIZE_MISMATCH")
            with archive.extractfile(info) as stream:
                yield stream


def install_file(root, target, stream, record):
    target.parent.mkdir(parents=True, exist_ok=True)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(dir=target.parent, suffix=".partial", delete=False) as output:
            temporary = Path(output.name)
            checksum, size = hashlib.sha256(), 0
            while block := stream.read(min(1024 * 1024, record["bytes"] - size + 1)):
                size += len(block)
                require(size <= record["bytes"], "ARTIFACT_EXCEEDS_EXPECTED_SIZE")
                checksum.update(block)
                output.write(block)
            require(size == record["bytes"] and checksum.hexdigest() == record["sha256"],
                    "ARTIFACT_CHECKSUM_MISMATCH")
            output.flush()
            os.fsync(output.fileno())
        artifact_path(root, record["path"])
        try:
            os.link(temporary, target)
        except FileExistsError:
            require(matches(target, record), "EXISTING_ARTIFACT_CONFLICT")
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def restore(root, manifest, cache_dir, plan=False, downloader=None):
    root = Path(root).resolve()
    records = validate_manifest(root, manifest)
    pending, verified = [], []
    # Check every existing destination before writing or contacting the Hub.
    for record in records:
        path = artifact_path(root, record["path"])
        if path.exists():
            require(matches(path, record), "EXISTING_ARTIFACT_CONFLICT: " + record["path"])
            verified.append(record["path"])
        else:
            pending.append(record)
    needed = sorted({record["recovery"]["source_id"] for record in pending})
    sources = manifest["recovery_sources"]
    result = {"plan": plan, "files_total": len(records), "already_verified": verified,
              "files_to_restore": [record["path"] for record in pending], "restored": [],
              "sources": {name: sources[name] for name in needed}}
    if plan:
        return result
    downloader = downloader or hub_download
    for name in needed:
        source = sources[name]
        archive = Path(downloader(source, Path(cache_dir)))
        require(matches(archive, source), "RECOVERY_SOURCE_CHECKSUM_MISMATCH: " + name)
        for record in pending:
            if record["recovery"]["source_id"] != name:
                continue
            with member_stream(archive, source, record) as stream:
                install_file(root, artifact_path(root, record["path"]), stream, record)
            result["restored"].append(record["path"])
    result["passed"] = all(matches(artifact_path(root, r["path"]), r) for r in records)
    return result


def restore_command(args):
    root = Path.cwd()
    manifest = json.loads(Path(args.manifest).read_text())
    result = restore(root, manifest, args.cache_dir, plan=args.plan)
    if args.output:
        output = Path(args.output)
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result))
