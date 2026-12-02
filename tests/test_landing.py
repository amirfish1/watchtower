"""A release can carry the fix even if Git cherry sees a branch-only patch."""

from watchtower import cli
from tests.test_release_wait import _git


def test_landing_check_pairs_rewrite_and_reports_unmatched_work(tmp_path, monkeypatch, capsys):
    monkeypatch.chdir(tmp_path)
    _git(tmp_path, "init", "-q", "-b", "next")
    _git(tmp_path, "config", "user.email", "test@example.com")
    _git(tmp_path, "config", "user.name", "Test")

    def commit(subject, **files):
        for name, content in files.items():
            (tmp_path / name).write_text(content)
        _git(tmp_path, "add", *files)
        _git(tmp_path, "commit", "-qm", subject)
        return _git(tmp_path, "rev-parse", "HEAD")

    commit("seed", service="\n".join(f"function {i}" for i in range(30)) + "\n")
    fixed = (tmp_path / "service").read_text().replace("function 15", "fixed 15")
    _git(tmp_path, "switch", "-qc", "feature")
    source = commit("Keep the instructor BYM-UX-71", service=fixed, review="review draft\n")
    commit("Pending work", remaining="still unique\n")
    _git(tmp_path, "switch", "-q", "next")
    target = commit("Keep the instructor (BYM-UX-71)", service=fixed)
    _git(tmp_path, "update-ref", "refs/remotes/origin/next", target)
    assert _git(tmp_path, "cherry", "origin/next", source) == f"+ {source}"

    assert cli.main(["landing-check", "origin/next", "feature", "--ticket", "BYM-UX-71"]) == 0
    evidence = capsys.readouterr().out
    assert "Possible rewritten landing" in evidence
    assert f"{source[:12]} / {target[:12]}" in evidence
    assert "1 unmatched commit(s)" in evidence

    assert cli.main(["landing-check", "origin/next", "nonexistent"]) == 1
    assert "cannot check branch landing" in capsys.readouterr().err
