#!/usr/bin/env python3
"""Save the Hugging Face token for the features dataset, without ever showing it.

    ~/collector/venv/bin/python ~/ops/tools/set_features_token.py

Asks for the token with typing hidden, asks Hugging Face what it may do, and saves
it to ~/collector/hf_token_features (readable only by this user) if it is a
fine-grained token that can write to the features dataset and nothing else.
The token is never printed, logged, or put on a command line; output is safe to paste."""
import getpass
import os
import sys
from pathlib import Path

REPO = "Goooddy/crypto-lob-stream-features"
DEST = Path.home() / "collector" / "hf_token_features"


def problems(me: dict) -> list[str]:
    """What is wrong with the token's permissions, from Hugging Face's whoami answer."""
    at = (me.get("auth") or {}).get("accessToken") or {}
    if at.get("role") != "fineGrained":
        return [f"it is a '{at.get('role')}' token, not a fine-grained one, so it reaches all your repositories"]
    fine, out, can_write = at.get("fineGrained") or {}, [], False
    for s in fine.get("scoped") or []:
        entity, perms = s.get("entity") or {}, s.get("permissions") or []
        if entity.get("type") == "dataset" and entity.get("name") == REPO:
            can_write = any("write" in p for p in perms)
        elif perms:
            out.append(f"it also has access to {entity.get('type')} {entity.get('name')}: {', '.join(perms)}")
    if fine.get("global"):
        out.append(f"it has account-wide permissions: {', '.join(fine['global'])}")
    if not can_write:
        out.append(f"it cannot write to the dataset {REPO}")
    return out


def main():
    from huggingface_hub import HfApi
    tok = getpass.getpass("Paste the token (nothing will show) and press Enter: ").strip()
    if not tok.startswith("hf_"):
        sys.exit("Not saved: that is not a Hugging Face token (they start with hf_).")
    try:
        me = HfApi(token=tok).whoami()
    except Exception as e:  # noqa: BLE001 - only the kind of error, never its text
        sys.exit(f"Not saved: Hugging Face did not accept it ({type(e).__name__}).")
    bad = problems(me)
    if bad:
        sys.exit("Not saved:\n  - " + "\n  - ".join(bad) + "\nChange the token's permissions on Hugging Face and run this again.")
    tmp = DEST.with_suffix(".tmp")
    tmp.unlink(missing_ok=True)
    with os.fdopen(os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as f:
        f.write(tok)
    tmp.replace(DEST)
    print(f"Saved to {DEST} (only you can read it). It can write to {REPO} and nothing else.")


if __name__ == "__main__":
    main()
