"""The required check on pull request descriptions (.github/scripts/check_pr_description.py),
against this repository's own template."""
import importlib.util
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
spec = importlib.util.spec_from_file_location("check_pr", ROOT / ".github" / "scripts" / "check_pr_description.py")
check_pr = importlib.util.module_from_spec(spec)
spec.loader.exec_module(check_pr)

TEMPLATE = (ROOT / ".github" / "pull_request_template.md").read_text()
GOOD = TEMPLATE.replace("Closes #\n", "Closes #31\n", 1) \
               .replace("## What and why\n", "## What and why\n\nPins the actions and adds the checks.\n", 1) \
               .replace("- [ ] ", "- [x] ")


def test_a_filled_in_description_passes():
    assert check_pr.problems(GOOD) == []


def test_the_template_as_it_comes_fails():
    found = check_pr.problems(TEMPLATE)
    assert any("What and why" in p for p in found) and any("unticked" in p.lower() for p in found)


def test_no_linked_issue_fails():
    assert check_pr.problems(GOOD.replace("Closes #31", "", 1))


def test_a_box_left_unticked_without_a_reason_fails():
    assert check_pr.problems(GOOD.replace("- [x] No tokens", "- [ ] No tokens", 1))


def _unticked(reason):
    return GOOD.replace("- [x] No tokens, keys or the ntfy topic", f"- [ ] No tokens, keys or the ntfy topic: {reason}", 1)


@pytest.mark.parametrize("reason", ["n/a: docs", "n/a, CI", "n/a: `docs`", "n/a - (none here)", 'n/a: "x"', "N/A: 3"])
def test_any_reason_after_na_is_enough(reason):
    assert check_pr.problems(_unticked(reason)) == []


@pytest.mark.parametrize("reason", ["n/a", "n/a.", "n/a..", "n/a: ", "n/a - ;"])
def test_na_with_no_reason_still_fails(reason):
    assert check_pr.problems(_unticked(reason))
