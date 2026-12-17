"""Cheap checks on everything that is published or run by hand."""
import json
import re
import subprocess
import sys

import pytest
from conftest import OPS

TEXT = [p for p in subprocess.run(["git", "ls-files"], cwd=OPS, capture_output=True, text=True, check=True)
        .stdout.split() if not p.endswith((".parquet", ".png"))]


@pytest.mark.parametrize("script", [p for p in TEXT if p.endswith(".sh")])
def test_shell_scripts_parse(script):
    subprocess.run(["bash", "-n", str(OPS / script)], check=True)


@pytest.mark.parametrize("script", [p for p in TEXT if p.endswith(".py")])
def test_python_files_compile(script):
    compile((OPS / script).read_text(encoding="utf-8"), script, "exec")


def test_no_secret_is_committed():
    secret = re.compile(r"hf_[A-Za-z0-9]{30,}|gh[pousr]_[A-Za-z0-9]{30,}|AKIA[0-9A-Z]{16}|-----BEGIN [A-Z ]*PRIVATE KEY")
    assert [p for p in TEXT if secret.search((OPS / p).read_text(encoding="utf-8", errors="ignore"))] == []


def test_raw_card_builds():
    card = subprocess.run([sys.executable, "tools/update_card.py", "--dry-run"], cwd=OPS, capture_output=True,
                          text=True, check=True).stdout
    assert card.lstrip().startswith("---") and "license: cc-by-nc-sa-4.0" in card and "Takedown" in card


def test_features_card_names_every_column():
    schema = json.loads((OPS / "features/schema.json").read_text())
    card = (OPS / "features/CARD.md").read_text(encoding="utf-8")
    assert "license: cc-by-nc-sa-4.0" in card
    patterns = []
    for name in re.findall(r"`([A-Za-z_0-9{},]+)`", card):
        rx = re.escape(name).replace(r"\{w\}", "(60|300|900)").replace(r"\{k\}", "(1|2|5|10|25)").replace(r"\{n\}", "(10|100|500)")
        patterns.append(re.compile(re.sub(r"\\\{(.*?)\\\}", lambda m: "(" + m.group(1).replace(",", "|") + ")", rx)))
    columns = {c for kind in ("spot", "perpetuals") for c, _ in schema[kind]} - {"time", "asset", "venue", "symbol"}
    assert sorted(c for c in columns if not any(p.fullmatch(c) for p in patterns)) == []


def test_kraken_files_are_in_the_checksum_lists():
    src = (OPS / "tools/backfill_manifests.py").read_text(encoding="utf-8")
    rx = re.compile(re.search(r'DAYFILE = re.compile\(r"(.*)"\)', src).group(1))
    assert rx.match("v2/depth/kraken/BTC/USD/2026-10-01.parquet") and rx.match("v2/depth/okx/BTC-USDT/2026-10-01.parquet")
    assert not rx.match("v2/manifests/2026-10-01.csv")
