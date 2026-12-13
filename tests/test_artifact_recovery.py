import copy
import hashlib
import io
import json
import tarfile
import zipfile
from pathlib import Path

import pytest

from traffic_platform.artifact_recovery import restore


def identity(path):
    return {"sha256": hashlib.sha256(path.read_bytes()).hexdigest(), "bytes": path.stat().st_size}


@pytest.fixture
def recovery(tmp_path):
    remote = tmp_path / "remote"
    remote.mkdir()
    sources, files = {}, []
    for name, kind in [("dataset", "zip"), ("checkpoint", "tar.gz"), ("weights", "file")]:
        payload = (name + "-trusted-bytes").encode()
        path = remote / name
        member = "saved/" + name
        if kind == "zip":
            with zipfile.ZipFile(path, "w") as archive:
                archive.writestr(member, payload)
                archive.writestr("../must-not-be-extracted", b"unselected")
        elif kind == "tar.gz":
            with tarfile.open(path, "w:gz") as archive:
                info = tarfile.TarInfo(member)
                info.size = len(payload)
                archive.addfile(info, io.BytesIO(payload))
        else:
            path.write_bytes(payload)
        sources[name] = {"repo_id": "owner/recovery", "repo_type": "model", "revision": "a" * 40,
                         "path": name, "format": kind, **identity(path)}
        record = {"path": "artifacts/" + name, "sha256": hashlib.sha256(payload).hexdigest(),
                  "bytes": len(payload), "recovery": {"source_id": name}}
        if kind != "file":
            record["recovery"]["member"] = member
        files.append(record)
    manifest = {"schema_version": 1, "dataset": {"files": files}, "graph": {"files": []},
                "detector": {"files": []}, "models": [], "recovery_sources": sources}
    calls = []

    def download(source, cache_dir):
        calls.append(source["path"])
        return remote / source["path"]

    return tmp_path / "checkout", manifest, download, calls, remote


def test_restore_archives_direct_file_and_retry_without_network(recovery):
    root, manifest, download, calls, _ = recovery
    result = restore(root, manifest, root / "cache", downloader=download)
    assert result["passed"] and len(result["restored"]) == 3
    assert (root / "artifacts/dataset").read_bytes() == b"dataset-trusted-bytes"
    assert (root / "artifacts/checkpoint").read_bytes() == b"checkpoint-trusted-bytes"
    assert not (root / "must-not-be-extracted").exists()
    calls.clear()
    second = restore(root, manifest, root / "cache", downloader=download)
    assert second["passed"] and len(second["already_verified"]) == 3 and not calls


def test_plan_and_conflicting_local_file_do_not_download_or_overwrite(recovery):
    root, manifest, download, calls, _ = recovery
    result = restore(root, manifest, root / "cache", plan=True, downloader=download)
    assert len(result["files_to_restore"]) == 3 and not root.exists() and not calls
    path = root / "artifacts/weights"
    path.parent.mkdir(parents=True)
    path.write_bytes(b"different")
    with pytest.raises(ValueError, match="EXISTING_ARTIFACT_CONFLICT"):
        restore(root, manifest, root / "cache", downloader=download)
    assert path.read_bytes() == b"different" and not calls


def test_corrupt_remote_archive_is_not_extracted(recovery):
    root, manifest, download, _, remote = recovery
    (remote / "checkpoint").write_bytes(b"corrupt")
    with pytest.raises(ValueError, match="RECOVERY_SOURCE_CHECKSUM_MISMATCH"):
        restore(root, manifest, root / "cache", downloader=download)
    assert not (root / "artifacts/checkpoint").exists()


def test_member_checksum_failure_cleans_partial_and_can_resume(recovery):
    root, manifest, download, calls, _ = recovery
    changed = copy.deepcopy(manifest)
    changed["dataset"]["files"][0]["sha256"] = "0" * 64
    with pytest.raises(ValueError, match="ARTIFACT_CHECKSUM_MISMATCH"):
        restore(root, changed, root / "cache", downloader=download)
    assert (root / "artifacts/checkpoint").exists()
    assert not (root / "artifacts/dataset").exists()
    assert not list(root.rglob("*.partial"))
    calls.clear()
    result = restore(root, manifest, root / "cache", downloader=download)
    assert result["passed"] and "checkpoint" not in calls


@pytest.mark.parametrize("alter", [
    lambda m: m["dataset"]["files"][0].update(path="artifacts/../escape"),
    lambda m: m["dataset"]["files"][0].update(path="/tmp/escape"),
    lambda m: m["dataset"]["files"][0]["recovery"].update(member="../escape"),
    lambda m: m["recovery_sources"]["dataset"].update(revision="main"),
    lambda m: m["recovery_sources"]["dataset"].update(path="../escape.zip"),
    lambda m: m["dataset"]["files"][0]["recovery"].update(source_id="missing"),
])
def test_invalid_pin_or_path_rejected_before_network(recovery, alter):
    root, manifest, download, calls, _ = recovery
    alter(manifest)
    with pytest.raises(ValueError):
        restore(root, manifest, root / "cache", downloader=download)
    assert not calls and not root.exists()


def test_symlink_destination_escape_is_rejected(recovery, tmp_path):
    root, manifest, download, calls, _ = recovery
    root.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    (root / "artifacts").symlink_to(outside, target_is_directory=True)
    with pytest.raises(ValueError, match="ESCAPES_REPOSITORY"):
        restore(root, manifest, root / "cache", downloader=download)
    assert not calls and not list(outside.iterdir())


@pytest.mark.parametrize("link", [False, True])
def test_tar_duplicate_or_link_member_rejected(recovery, link):
    root, manifest, download, _, remote = recovery
    with tarfile.open(remote / "checkpoint", "w:gz") as archive:
        info = tarfile.TarInfo("saved/checkpoint")
        if link:
            info.type, info.linkname = tarfile.SYMTYPE, "../escape"
            archive.addfile(info)
        else:
            info.size = len(b"checkpoint-trusted-bytes")
            archive.addfile(info, io.BytesIO(b"checkpoint-trusted-bytes"))
            archive.addfile(info, io.BytesIO(b"checkpoint-trusted-bytes"))
    manifest["recovery_sources"]["checkpoint"].update(identity(remote / "checkpoint"))
    with pytest.raises(ValueError, match="ARCHIVE_MEMBER"):
        restore(root, manifest, root / "cache", downloader=download)
    assert not (root / "artifacts/checkpoint").exists()


def test_console_success_without_database_or_settings(recovery, monkeypatch):
    import sys
    from traffic_platform import artifact_recovery, cli

    root, manifest, download, _, _ = recovery
    root.mkdir()
    (root / "manifest.json").write_text(json.dumps(manifest))
    monkeypatch.chdir(root)
    monkeypatch.setattr(artifact_recovery, "hub_download", download)
    monkeypatch.setattr(cli.Settings, "env", lambda: pytest.fail("recovery must not initialize live settings"))
    monkeypatch.setattr(sys, "argv", ["traffic-platform", "restore-artifacts", "--manifest", "manifest.json"])
    assert cli.main() is None
    assert (Path.cwd() / "artifacts/weights").is_file()
