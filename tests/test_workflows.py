"""The CI workflows give each token no more than it needs and pin every action to a commit
(what Scorecard's Token-Permissions and Pinned-Dependencies check)."""
import re
from pathlib import Path

import pytest
import yaml

FOLDER = Path(__file__).resolve().parent.parent / ".github" / "workflows"


def _workflows(folder):
    """Every file GitHub runs as a workflow: .yml and .yaml alike."""
    return sorted([*folder.glob("*.yml"), *folder.glob("*.yaml")])


WORKFLOWS = _workflows(FOLDER)


def _load(name):
    return yaml.safe_load((FOLDER / name).read_text())


def _triggers(doc):
    """The on: section. YAML reads on: as True, but "on": (in quotes) as the string."""
    return doc.get(True, doc.get("on")) or {}


def _uses_pr_target(folder):
    return [w.name for w in _workflows(folder) if "pull_request_target" in str(_triggers(yaml.safe_load(w.read_text())))]


def _write(perms):
    if perms in ("write-all",):
        return ["all"]
    return [k for k, v in (perms or {}).items() if v == "write"] if isinstance(perms, dict) else []


def _can_write_repo(perms):
    w = _write(perms)
    return "contents" in w or "all" in w


@pytest.mark.parametrize("wf", WORKFLOWS, ids=lambda p: p.name)
def test_no_workflow_gives_write_access_to_all_its_jobs(wf):
    assert _write(yaml.safe_load(wf.read_text()).get("permissions")) == []


@pytest.mark.parametrize("wf", WORKFLOWS, ids=lambda p: p.name)
def test_a_job_that_can_write_the_repo_runs_no_code_of_ours(wf):
    """contents: write only in a job that neither checks the repo out nor runs commands."""
    for name, job in yaml.safe_load(wf.read_text())["jobs"].items():
        if _can_write_repo(job.get("permissions")):
            steps = job.get("steps", [])
            assert not any("run" in s or "actions/checkout" in s.get("uses", "") for s in steps), (wf.name, name)


@pytest.mark.parametrize("wf", WORKFLOWS, ids=lambda p: p.name)
def test_every_action_is_pinned_to_a_commit(wf):
    """A tag like @v4 can be moved to other code; a commit can't."""
    uses = [s["uses"] for job in yaml.safe_load(wf.read_text())["jobs"].values() for s in job.get("steps", [])
            if "uses" in s]
    assert [u for u in uses if not re.search(r"@[0-9a-f]{40}$", u)] == []


def test_the_description_check_can_run_and_uses_mains_rules():
    """pull_request_target is blocked in public repositories since 2 December 2026 (the run ends in
    startup_failure, before any job), so the check uses pull_request. Its script and template still
    come from main's commit, never from the pull request; and this test, run on every pull request,
    is what a pull request would have to change to weaken the check."""
    wf = _load("pr-description.yml")
    assert set(_triggers(wf)) == {"pull_request"}
    assert "edited" in _triggers(wf)["pull_request"]["types"]          # a fixed description is checked again
    assert _uses_pr_target(FOLDER) == []
    runs = [st["run"] for job in wf["jobs"].values() for st in job["steps"] if "run" in st]
    assert runs == ["python3 .github/scripts/check_pr_description.py"]  # the check itself, and only it
    for job in wf["jobs"].values():
        assert job.get("permissions", wf.get("permissions")) == {"contents": "read"}
        for step in job["steps"]:
            if "actions/checkout" in step.get("uses", ""):
                assert step.get("with", {}).get("ref") == "${{ github.event.pull_request.base.sha }}", step


def test_pull_request_target_is_found_however_it_is_written(tmp_path):
    (tmp_path / "plain.yml").write_text("on:\n  pull_request:\njobs: {}\n")
    assert _uses_pr_target(tmp_path) == []
    (tmp_path / "quoted.yml").write_text('"on":\n  pull_request_target:\njobs: {}\n')
    (tmp_path / "long.yaml").write_text("on: [push, pull_request_target]\njobs: {}\n")
    assert _uses_pr_target(tmp_path) == ["long.yaml", "quoted.yml"]
