"""The CI workflows give each token no more than it needs and pin every action to a commit
(what Scorecard's Token-Permissions and Pinned-Dependencies check)."""
import re
from pathlib import Path

import pytest
import yaml

WORKFLOWS = sorted((Path(__file__).resolve().parent.parent / ".github" / "workflows").glob("*.yml"))


def _load(name):
    return yaml.safe_load((WORKFLOWS[0].parent / name).read_text())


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


def test_the_description_check_runs_as_main_has_it():
    """On pull_request, GitHub runs the workflow as the pull request has it, so a pull request could
    change it to pass. pull_request_target runs main's copy, and is safe here only because the job
    never checks out the pull request: it reads the description and runs main's script."""
    wf = _load("pr-description.yml")
    assert set(wf[True]) == {"pull_request_target"}                    # yaml reads "on:" as True
    for job in wf["jobs"].values():
        assert job.get("permissions", wf.get("permissions")) == {"contents": "read"}
        for step in job["steps"]:
            if "actions/checkout" in step.get("uses", ""):
                assert step.get("with", {}).get("ref") == "${{ github.event.pull_request.base.sha }}", step
