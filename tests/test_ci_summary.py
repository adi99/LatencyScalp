from pathlib import Path

import pytest

from scripts.ci_summary import coverage_percentage, junit_statistics, render_summary


@pytest.fixture
def verification_files(tmp_path: Path):
    junit = tmp_path / "junit.xml"
    coverage = tmp_path / "coverage.xml"
    junit.write_text(
        '<testsuites tests="10" failures="1" errors="1" skipped="2">'
        '<testsuite tests="10" failures="1" errors="1" skipped="2" />'
        '</testsuites>',
        encoding="utf-8",
    )
    coverage.write_text(
        '<coverage line-rate="0.5915" />', encoding="utf-8"
    )
    return junit, coverage


def test_verification_summary_reports_exact_pass_rate(verification_files):
    junit, coverage = verification_files
    stats = junit_statistics(junit)
    assert stats == {
        "tests": 10, "passed": 6, "failures": 1, "errors": 1,
        "skipped": 2, "executed": 8, "pass_rate": 75.0,
    }
    assert coverage_percentage(coverage) == pytest.approx(59.15)
    summary = render_summary(junit, coverage)
    assert "| Test pass rate | 75.00% |" in summary
    assert "| Line coverage | 59.2% |" in summary


def test_verification_summary_handles_missing_reports(tmp_path: Path):
    summary = render_summary(tmp_path / "missing-junit.xml", tmp_path / "missing-cov.xml")
    assert "| Test results | unavailable |" in summary
    assert "| Line coverage | unavailable |" in summary
