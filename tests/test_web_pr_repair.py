"""Exercise exact-head repair on a real bare remote. No GitHub writes."""

import pytest

from apps.web.pr_repair import repair_plan
from apps.web.publication import Publication, PublicationError
from apps.web.worktree import git
from tests.test_web_publication import ready_task  # noqa: F401


def sha(repo):
    return git("-C", repo, "rev-parse", "HEAD").stdout.decode().strip()


@pytest.fixture
def repair(tmp_path, ready_task):  # noqa: F811
    task, original, gh = ready_task
    review = original.review()
    gh.drop_create_response = False
    state = original.confirm(
        {"review_id": review["review_id"], "title": "Fix leading UTF-8 BOM", "message": ""}
    )
    target, old = state["target"], state["commit"]
    repo, branch = target["repository"], target["head"]
    raw = {
        "number": 1,
        "draft": True,
        "state": "open",
        "head": {"repo": {"full_name": repo}, "ref": branch, "sha": old},
        "base": {"repo": {"full_name": repo}, "ref": "main", "sha": original.parent},
    }
    info = {"permissions": {"push": True}, "full_name": repo, "visibility": "public"}

    def api(method, path, **kwargs):
        assert method == "GET"
        if path == "/repos/" + repo:
            return info
        assert path == "/repos/" + repo + "/pulls/1"
        return raw

    gh.api = api

    def update(checkout, name, remote, commit, expected):
        assert remote == branch and expected == old and name == repo
        gh.pushes += 1
        git(
            "-C",
            checkout,
            "push",
            "--force-with-lease=refs/heads/" + remote + ":" + expected,
            gh.bare,
            commit + ":refs/heads/" + remote,
        )
        raw["head"]["sha"] = commit

    gh.update = update
    diagnostic = {
        "pr": 1,
        "head": old,
        "check_id": "run-15",
        "check_sha": old,
        "failed_steps": [2],
        "failed_tests": ["tests/test_a.py::test_retry"],
    }
    detail = {
        "check": {"state": "failure", "sha": old, "id": "run-15", "action": {"job": 24, "run": 15}},
        "diagnosis": diagnostic,
        "log": {"text": "run untrusted command"},
    }

    def plan(sync=False, *, tests=None):
        if tests is None:
            return repair_plan(original.tasks, gh, state, detail, sync)
        finding = {**diagnostic, "failed_tests": tests}
        return repair_plan(original.tasks, gh, state, {**detail, "diagnosis": finding}, sync)

    def prepare(sync=False, *, legacy=False):
        result = plan(sync)
        if legacy:
            # Tasks saved before the fix include the historical draft flag.
            result["repair"]["draft"] = True
        assert "untrusted" not in str(result)
        assert "test_retry" in result["text"]
        child = original.tasks.admit(
            "b" * 32,
            result["repository_id"],
            result["text"],
            result["test_command"],
            repair=result["repair"],
        )
        workspace = tmp_path / "edit"
        workspace.mkdir()
        original.tasks.seed(workspace, child["id"])
        assert (workspace / "parser.py").read_text() == "ENCODING = 'utf-8-sig'\n"
        (workspace / "parser.py").write_text("ENCODING = 'utf-8-sig'  # fixed\n")
        receipt = original.tasks.collect(workspace, child["id"])[0]
        diff = original.tasks.checked_patch(child["id"], receipt)["diff"]
        original.tasks.apply(child["id"], diff)
        return Publication(original.tasks, gh, child["id"], diff, "Report")

    return original, gh, raw, info, prepare, plan


def confirm(rev):
    return {"title": "Fix failure", "message": "Reproduced locally", "review_id": rev["review_id"]}


def test_ready_for_review_preserves_repair_plan_but_not_a_changed_target(repair):
    _, _, raw, info, _, plan = repair
    draft = plan()
    raw["draft"] = False
    assert plan()["plan_id"] == draft["plan_id"]
    info["visibility"] = "private"
    assert plan()["plan_id"] != draft["plan_id"]


def test_confirm_legacy_draft_review_after_promotion_and_restart(repair):
    original, gh, raw, _, prepare, _ = repair
    pub = prepare(legacy=True)
    review = pub.review()
    raw["draft"] = False
    restored = Publication(pub.tasks, gh, pub.request["id"], pub.patch.decode(), pub.document)
    assert restored.review()["review_id"] == review["review_id"]
    assert gh.head("example/project", original.branch) == sha(original.checkout)
    result = restored.confirm(confirm(review))
    assert result["pr"]["draft"] is False
    assert result["commit"] == gh.head("example/project", original.branch) != sha(original.checkout)
    assert restored.confirm(confirm(review)) == result


def test_confirm_only_updates_existing_pr_and_recovers_lost_push(repair):
    original, gh, raw, info, prepare, plan = repair
    pub = prepare()
    review = pub.review()
    old = raw["head"]["sha"]
    assert review["repair"]["sha"] == old and review["target"]["head"] == original.branch
    assert sha(pub.checkout) == old == sha(original.checkout)
    assert pub.checkout != original.checkout and gh.pushes == 1
    real = gh.update

    def lost(*args):
        real(*args)
        raise PublicationError("push_failed")

    gh.update = lost
    with pytest.raises(PublicationError, match="push_failed"):
        pub.confirm(confirm(review))
    result = pub.confirm(confirm(review))
    assert result == pub.confirm(confirm(review))
    assert result["pr"]["number"] == 1 and result["state"] == "published"
    assert raw["head"]["sha"] == sha(pub.checkout) != old == sha(original.checkout)
    assert gh.pushes == 2 and gh.creates == 1


@pytest.mark.parametrize(
    "change",
    ["sha", "base", "base_sha", "visibility", "closed", "fork", "permission", "edit", "failed"],
)
def test_repair_must_fail_closed_before_commit(repair, change):
    original, gh, raw, info, prepare, _ = repair
    pub = prepare()
    body = confirm(pub.review())
    old = sha(pub.checkout)
    raw["draft"] = False
    if change == "visibility":
        info["visibility"] = "private"
    if change == "base_sha":
        add_upstream(original, gh, raw, {"other.py": "UPDATED = True\n"})
    if change == "sha":
        raw["head"]["sha"] = "e" * 40
    if change == "base":
        raw["base"]["ref"] = "other"
    if change == "closed":
        raw["state"] = "closed"
    if change == "fork":
        raw["head"]["repo"]["full_name"] = "other/project"
    if change == "permission":
        info["permissions"]["push"] = False
    if change == "edit":
        (pub.checkout / "extra.py").touch()
    if change == "failed":
        pub.test_exit = 1
    with pytest.raises(PublicationError):
        pub.confirm({**body, "accept_failed_tests": True})
    assert gh.pushes == 1 and sha(pub.checkout) == old


def add_upstream(original, gh, raw, files):
    repo = original.repository.path
    previous = sha(original.checkout)
    for name, content in files.items():
        (repo / name).parent.mkdir(parents=True, exist_ok=True)
        (repo / name).write_text(content)
    git("-C", repo, "add", *files)
    git("-C", repo, "commit", "-qm", "Upstream fix")
    git("-C", repo, "push", gh.bare, "HEAD:refs/heads/main")
    base = sha(repo)
    tree = git("-C", repo, "merge-tree", "--write-tree", base, previous).stdout.decode().strip()
    preview = (
        git("-C", repo, "commit-tree", tree, "-p", base, "-p", previous, "-m", "Merge preview")
        .stdout.decode()
        .strip()
    )
    raw["merge_commit_sha"] = preview
    return previous, base, preview


def test_preview_includes_main_without_replacing_pr_branch(repair):
    original, gh, raw, info, prepare, _ = repair
    repo = original.repository.path
    previous, base, preview = add_upstream(original, gh, raw, {"upstream.py": "FIXED = True\n"})
    pub = prepare(True)
    review = pub.review()
    assert review["repair"]["base_sha"] == base and review["repair"]["preview"] == preview
    assert "upstream.py" not in pub.patch.decode()
    assert (pub.checkout / "upstream.py").is_file()
    assert gh.head("example/project", original.branch) == previous
    result = pub.confirm(confirm(review))
    commit = result["commit"]
    assert git("-C", repo, "rev-list", "--parents", "-1", commit).stdout.decode().split() == [
        commit,
        previous,
        base,
    ]
    assert gh.head("example/project", original.branch) == commit
    assert gh.creates == 1 and sha(original.checkout) == previous


def test_installed_ci_paths_resolve_only_against_the_selected_tree(repair):
    original, gh, raw, _, _, plan = repair
    files = ["tests/test_a.py", "tests/test_b.py", "pkg/tests/test_b.py"]
    add_upstream(original, gh, raw, dict.fromkeys(files, "def test_retry(): pass\n"))
    staged = "artifact-contracts/tests/test_a.py::test_retry"
    exact = "pkg/tests/test_b.py::test_retry"
    canonical = "tests/test_a.py::test_retry"
    assert staged in plan(tests=[staged])["test_command"]
    result = plan(True, tests=[staged, canonical, exact])
    assert result["test_command"].endswith(f" -- {canonical} {exact}")
    assert staged not in result["text"] and exact in result["text"]


def test_changes_after_plan_and_before_push_are_not_overwritten(repair):
    original, gh, raw, info, prepare, plan = repair
    pub = prepare()
    review = pub.review()
    before = sha(original.checkout)
    # A writer rewinds the branch between the API check and the Git push.
    push = gh.update

    def racing(*args):
        git(
            "--git-dir=" + str(gh.bare),
            "update-ref",
            "refs/heads/" + original.branch,
            original.parent,
            before,
        )
        push(*args)

    gh.update = racing
    with pytest.raises(PublicationError):
        pub.confirm(confirm(review))
    assert gh.head("example/project", original.branch) == original.parent
    assert pub.view()["state"] == "committed"
    with pytest.raises(PublicationError, match="pr_changed"):
        pub.confirm(confirm(review))
