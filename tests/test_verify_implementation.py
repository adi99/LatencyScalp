"""Offline verification resolves files against the checkout, not the caller's cwd."""

from scripts import verify_implementation


def test_file_and_documentation_checks_work_outside_checkout(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    assert verify_implementation.check_files()
    assert verify_implementation.check_documentation()


def test_documentation_check_reports_missing_files(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(verify_implementation, "PROJECT_ROOT", tmp_path)
    assert not verify_implementation.check_documentation()
    assert "docs/STRATEGY.md missing" in capsys.readouterr().out
