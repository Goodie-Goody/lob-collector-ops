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


def test_cards_can_be_published():
    sys.path.insert(0, str(OPS / "tools"))
    from update_card import PUBLISH
    for _, _, files in PUBLISH:
        card = (OPS / files["README.md"]).read_text(encoding="utf-8")
        assert card.startswith("---\n") and "license: cc-by-nc-sa-4.0" in card and "**Takedown:**" in card


def test_every_day_of_trades_and_liquidations_is_in_one_viewer_subset():
    from datetime import date, timedelta
    from fnmatch import fnmatch
    card = (OPS / "dataset/CARD.md").read_text(encoding="utf-8")
    for table, first in (("trades", date(2026, 12, 15)), ("liquidations", date(2026, 12, 12))):
        new, old = (re.search(rf"config_name: {name}\n    data_files:\n((?:      - .*\n)+)", card).group(1)
                    for name in (table, f"{table}_before_{first:%Y_%m_%d}"))
        for k in range(1000):
            day = date(2026, 8, 20) + timedelta(days=k)
            hit = [any(fnmatch(f"v2/{table}/x/{day}.parquet", p.replace("**", "*")) for p in re.findall(r'"(.*)"', s))
                   for s in (new, old)]
            assert hit == [day >= first, day < first], (table, day)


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


@pytest.mark.parametrize("args,why", [(["2026-02-31"], "not a real date"),
                                      (["2026-12-22", "2026-12-23"], "must be before"),
                                      (["22-12-2026"], "needs the first day")])
def test_rebuild_dates_are_checked_before_anything_is_installed(tmp_path, args, why):
    r = subprocess.run(["bash", str(OPS / "features" / "setup.sh"), "--rebuild-on", *args],
                       env={"HOME": str(tmp_path), "PATH": "/usr/bin:/bin"}, capture_output=True, text=True)
    assert r.returncode != 0 and why in r.stdout + r.stderr
    assert list(tmp_path.iterdir()) == []                              # nothing made


def test_the_features_viewer_opens_on_one_full_day():
    """The viewer shows the default subset's first rows: all of spot starts with the first day
    recorded, before any book, a page of empty cells. Open on one good day instead."""
    card = (OPS / "features" / "CARD.md").read_text()
    head = card.split("---")[1]
    default = re.search(r"- config_name: (\w+)\n    data_files: \"([^\"]+)\"\n    default: true", head)
    assert default and default.group(1) == "preview"
    assert re.fullmatch(r"spot/[a-z_]+/[A-Z]+/\d{4}-\d{2}-\d{2}\.parquet", default.group(2))
    for name in ("spot", "perpetuals", "quality"):
        assert f"config_name: {name}" in head
