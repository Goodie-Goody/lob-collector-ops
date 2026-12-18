#!/usr/bin/env python3
"""Publish both dataset cards and the data dictionary to Hugging Face.

  ~/collector/venv/bin/python ~/ops/tools/update_card.py
"""
import argparse
from pathlib import Path

OPS = Path(__file__).resolve().parent.parent
KEYS = Path.home() / "collector"

PUBLISH = [
    # (dataset, token file, {name on Hugging Face: file here})
    ("Goooddy/crypto-lob-stream", "hf_token",
     {"README.md": "dataset/CARD.md", "DATA_DICTIONARY.md": "DATA_DICTIONARY.md"}),
    ("Goooddy/crypto-lob-stream-features", "hf_token_features", {"README.md": "features/CARD.md"}),
]


def main():
    argparse.ArgumentParser(description=__doc__).parse_args()      # no options: anything else is an error
    keys = [(KEYS / key).read_text().strip() for _, key, _ in PUBLISH]      # both, before anything is published
    from huggingface_hub import CommitOperationAdd, HfApi
    for (repo, _, files), key in zip(PUBLISH, keys):
        HfApi(token=key).create_commit(
            repo, repo_type="dataset", commit_message="Update the dataset card",
            operations=[CommitOperationAdd(name, (OPS / path).read_bytes()) for name, path in files.items()])
        print(f"{repo}: {', '.join(files)} published")


if __name__ == "__main__":
    main()
