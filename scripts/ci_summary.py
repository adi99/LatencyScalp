"""Render JUnit and coverage XML as a GitHub Actions job summary."""

from __future__ import annotations

import sys
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Dict


def junit_statistics(path: Path) -> Dict[str, float | int]:
    root = ET.parse(path).getroot()
    suites = [root] if root.tag == "testsuite" else list(root.findall("testsuite"))

    def total(attribute: str) -> int:
        root_value = root.get(attribute)
        if root_value is not None:
            return int(float(root_value))
        return sum(int(float(suite.get(attribute, "0"))) for suite in suites)

    tests = total("tests")
    failures = total("failures")
    errors = total("errors")
    skipped = total("skipped")
    executed = max(0, tests - skipped)
    passed = max(0, executed - failures - errors)
    pass_rate = (passed / executed * 100.0) if executed else 0.0
    return {
        "tests": tests, "passed": passed, "failures": failures,
        "errors": errors, "skipped": skipped, "executed": executed,
        "pass_rate": pass_rate,
    }


def coverage_percentage(path: Path) -> float:
    root = ET.parse(path).getroot()
    return float(root.get("line-rate", "0")) * 100.0


def render_summary(junit_path: Path, coverage_path: Path) -> str:
    lines = ["## Verification", "", "| Metric | Result |", "| --- | ---: |"]
    if junit_path.exists():
        stats = junit_statistics(junit_path)
        lines.extend([
            f"| Test pass rate | {stats['pass_rate']:.2f}% |",
            f"| Passed | {stats['passed']} / {stats['executed']} executed |",
            f"| Failed | {stats['failures']} |",
            f"| Errors | {stats['errors']} |",
            f"| Skipped | {stats['skipped']} |",
        ])
    else:
        lines.append("| Test results | unavailable |")
    if coverage_path.exists():
        lines.append(f"| Line coverage | {coverage_percentage(coverage_path):.1f}% |")
    else:
        lines.append("| Line coverage | unavailable |")
    return "\n".join(lines) + "\n"


def main() -> None:
    junit_path = Path(sys.argv[1] if len(sys.argv) > 1 else "junit.xml")
    coverage_path = Path(sys.argv[2] if len(sys.argv) > 2 else "coverage.xml")
    print(render_summary(junit_path, coverage_path), end="")


if __name__ == "__main__":
    main()
