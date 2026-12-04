"""Coverage, verification and CI reporting tools."""

from pathlib import Path
import sys

import pytest

from scripts import verify_implementation
from scripts.ci_summary import coverage_percentage, junit_statistics, render_summary
from scripts.coverage_quality import (
    _badge_percent,
    badge_percent_from_svg,
    badge_svg,
    component_coverage,
    main,
    verify_badge,
)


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


# Coverage quality

def test_component_coverage_groups_normalized_paths(tmp_path: Path):
    report = tmp_path / "coverage.xml"
    report.write_text(
        """<coverage><packages><package><classes>
        <class filename="config.py"><lines><line number="1" hits="1"/></lines></class>
        <class filename="main.py"><lines><line number="1" hits="0"/></lines></class>
        <class filename="src\\thing.py"><lines>
          <line number="1" hits="1"/><line number="2" hits="0"/>
        </lines></class>
        </classes></package></packages></coverage>""",
        encoding="utf-8",
    )

    result = component_coverage(report)

    assert result["config.py"].percent == 100
    assert result["main.py"].percent == 0
    assert result["src"].percent == 50
    assert result["total"].percent == 50


def test_badge_svg_escapes_text_and_exposes_accessible_label():
    badge = badge_svg("coverage & tests", "90.1%", "#4c1")
    assert "coverage &amp; tests: 90.1%" in badge
    assert 'fill="#4c1"' in badge
    assert _badge_percent(68.59) == 68.5


def _report(tmp_path: Path, covered: int, valid: int) -> Path:
    lines = "".join(
        f'<line number="{n}" hits="{1 if n <= covered else 0}"/>' for n in range(1, valid + 1)
    )
    report = tmp_path / "coverage.xml"
    report.write_text(
        f"""<coverage><packages><package><classes>
        <class filename="config.py"><lines><line number="1" hits="1"/></lines></class>
        <class filename="main.py"><lines><line number="1" hits="1"/></lines></class>
        <class filename="src/thing.py"><lines>{lines}</lines></class>
        </classes></package></packages></coverage>""",
        encoding="utf-8",
    )
    return report


def _badge(tmp_path: Path, value: str) -> Path:
    badge = tmp_path / "coverage.svg"
    badge.write_text(badge_svg("coverage", value, "#dfb317"), encoding="utf-8")
    return badge


def test_badge_reader_round_trips_generated_badge(tmp_path: Path):
    assert badge_percent_from_svg(_badge(tmp_path, "69.3%")) == 69.3
    assert badge_percent_from_svg(tmp_path / "missing.svg") is None
    (tmp_path / "blank.svg").write_text("<svg/>", encoding="utf-8")
    assert badge_percent_from_svg(tmp_path / "blank.svg") is None


def test_badge_within_tolerance_passes_despite_platform_jitter(tmp_path: Path):
    # Linux measured 69.40% for the commit whose Windows-generated badge
    # showed 69.3%; an exact comparison failed CI with all tests passing.
    assert verify_badge(_badge(tmp_path, "69.3%"), 69.40, 0.3) is None
    assert verify_badge(_badge(tmp_path, "69.6%"), 69.40, 0.3) is None


def test_stale_or_missing_badge_fails(tmp_path: Path):
    assert "shows 68.5%" in verify_badge(_badge(tmp_path, "68.5%"), 69.40, 0.3)
    assert "shows 70.0%" in verify_badge(_badge(tmp_path, "70.0%"), 69.40, 0.3)
    assert "missing" in verify_badge(tmp_path / "missing.svg", 69.40, 0.3)


def test_main_reports_badge_and_component_failures_together(tmp_path, monkeypatch, capsys):
    report = _report(tmp_path, covered=1, valid=10)
    badge = _badge(tmp_path, "90.0%")
    monkeypatch.setattr(sys, "argv", [
        "coverage_quality.py", str(report), "--verify-badge", str(badge),
        "--src-min", "50",
    ])

    assert main() == 1
    output = capsys.readouterr().out
    assert "shows 90.0%" in output
    assert "src is 10.00%; required 50.00%" in output


def test_main_passes_current_badge(tmp_path, monkeypatch, capsys):
    report = _report(tmp_path, covered=9, valid=10)
    badge = _badge(tmp_path, "91.6%")  # 11/12 lines = 91.67%
    monkeypatch.setattr(sys, "argv", [
        "coverage_quality.py", str(report), "--verify-badge", str(badge),
        "--config-min", "100", "--main-min", "100",
    ])

    assert main() == 0
    assert "within 0.3 points" in capsys.readouterr().out


# Verify implementation

def test_file_and_documentation_checks_work_outside_checkout(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    assert verify_implementation.check_files()
    assert verify_implementation.check_documentation()


def test_documentation_check_reports_missing_files(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(verify_implementation, "PROJECT_ROOT", tmp_path)
    assert not verify_implementation.check_documentation()
    assert "docs/STRATEGY.md missing" in capsys.readouterr().out
