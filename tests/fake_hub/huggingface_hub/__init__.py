"""A stand-in for Hugging Face that keeps both datasets in folders.

FAKE_HUB: where they are. A file named ``damage_upload`` or ``damage_download`` in it
spoils the next upload or download. Never talks to the network."""
import hashlib
import os
import shutil
import types
from pathlib import Path

HUB = Path(os.environ["FAKE_HUB"])
RAW, FEATURES = "Goooddy/crypto-lob-stream", "Goooddy/crypto-lob-stream-features"


def _root(repo):
    assert repo in (RAW, FEATURES)
    return HUB / repo.split("/")[1]


def _once(flag):
    if (HUB / flag).exists():
        (HUB / flag).unlink()
        return True
    return False


def _entry(root, p):
    b = p.read_bytes()
    return types.SimpleNamespace(path=p.relative_to(root).as_posix(), size=len(b),
                                 lfs=types.SimpleNamespace(sha256=hashlib.sha256(b).hexdigest()))


class HfApi:
    def __init__(self, token=None):
        self.token = token

    def upload_folder(self, folder_path, repo_id, repo_type, allow_patterns, commit_message):
        assert repo_id == FEATURES and self.token == "hf_fake", "jobs write to the features dataset only"
        damage = _once("damage_upload")
        for name in allow_patterns:
            dest = _root(repo_id) / name
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy(Path(folder_path) / name, dest)
            if damage:
                dest.write_bytes(b"x" * dest.stat().st_size)

    def delete_files(self, repo_id, delete_patterns, repo_type, commit_message):
        assert repo_id == FEATURES and self.token == "hf_fake", "jobs write to the features dataset only"
        for name in delete_patterns:
            (_root(repo_id) / name).unlink()

    def get_paths_info(self, repo, paths, repo_type):
        return [_entry(_root(repo), _root(repo) / p) for p in paths if (_root(repo) / p).exists()]

    def list_repo_tree(self, repo, path_in_repo="", recursive=False, expand=False, repo_type=None):
        root = _root(repo)
        found = (root / path_in_repo).rglob("*") if recursive else (root / path_in_repo).glob("*")
        return [_entry(root, p) for p in sorted(found) if p.is_file()]


def hf_hub_download(repo, path, repo_type, local_dir, token):
    assert token is False, "public files are read without a token"
    if not (_root(repo) / path).exists():                  # as the real hub says it
        raise type("EntryNotFoundError", (Exception,), {})(f"{path} not in {repo}")
    dest = Path(local_dir) / path
    dest.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy(_root(repo) / path, dest)
    if _once("damage_download"):
        b = bytearray(dest.read_bytes())
        b[len(b) // 2] ^= 1
        dest.write_bytes(b)
    return str(dest)


class HfFileSystem:
    """Opens a file on the hub to read part of it (a Parquet footer), as the real one does."""

    def __init__(self, token=None):
        assert token is False, "public files are read without a token"

    def open(self, path, mode="rb"):
        kind, owner, name, rest = path.split("/", 3)
        assert kind == "datasets" and mode == "rb"
        return open(_root(f"{owner}/{name}") / rest, "rb")
