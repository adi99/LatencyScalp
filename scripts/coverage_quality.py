"""Validate component coverage and render a repository-local coverage badge."""

from __future__ import annotations

import argparse
import html
import math
import re
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Coverage:
    covered: int
    valid: int

    @property
    def percent(self) -> float:
        return 100.0 if self.valid == 0 else self.covered * 100.0 / self.valid


def _normalise(filename: str) -> str:
    return filename.replace("\\", "/").removeprefix("./")


def component_coverage(report: Path) -> dict[str, Coverage]:
    """Return coverage for config.py, main.py, src/, and the complete report."""
    root = ET.parse(report).getroot()
    totals = {name: [0, 0] for name in ("config.py", "main.py", "src", "total")}

    src_roots = {"kalshi", "matching", "pinnacle", "replay", "storage", "strategy", "utils"}
    for class_node in root.findall(".//class"):
        filename = _normalise(class_node.attrib["filename"])
        lines = class_node.findall("./lines/line")
        covered = sum(int(line.attrib.get("hits", "0")) > 0 for line in lines)
        valid = len(lines)
        components = ["total"]
        if filename == "config.py":
            components.append("config.py")
        elif filename == "main.py":
            components.append("main.py")
        elif filename.startswith("src/") or filename.split("/", 1)[0] in src_roots:
            components.append("src")
        for component in components:
            totals[component][0] += covered
            totals[component][1] += valid

    return {name: Coverage(*values) for name, values in totals.items()}


def badge_svg(label: str, value: str, color: str) -> str:
    """Create a small dependency-free badge suitable for a README."""
    label = html.escape(label)
    value = html.escape(value)
    left = max(72, 7 * len(label) + 14)
    right = max(50, 7 * len(value) + 14)
    width = left + right
    return f'''<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="20" role="img" aria-label="{label}: {value}">
  <title>{label}: {value}</title>
  <linearGradient id="s" x2="0" y2="100%"><stop offset="0" stop-color="#bbb" stop-opacity=".1"/><stop offset="1" stop-opacity=".1"/></linearGradient>
  <clipPath id="r"><rect width="{width}" height="20" rx="3"/></clipPath>
  <g clip-path="url(#r)"><rect width="{left}" height="20" fill="#555"/><rect x="{left}" width="{right}" height="20" fill="{color}"/><rect width="{width}" height="20" fill="url(#s)"/></g>
  <g fill="#fff" text-anchor="middle" font-family="Verdana,Geneva,DejaVu Sans,sans-serif" font-size="11">
    <text x="{left / 2:g}" y="15" fill="#010101" fill-opacity=".3">{label}</text><text x="{left / 2:g}" y="14">{label}</text>
    <text x="{left + right / 2:g}" y="15" fill="#010101" fill-opacity=".3">{value}</text><text x="{left + right / 2:g}" y="14">{value}</text>
  </g>
</svg>
'''


def _color(percent: float) -> str:
    if percent >= 90:
        return "#4c1"
    if percent >= 80:
        return "#97ca00"
    if percent >= 70:
        return "#dfb317"
    if percent >= 60:
        return "#fe7d37"
    return "#e05d44"


def _badge_percent(percent: float) -> float:
    """Truncate to a conservative tenth for cross-platform badge stability.

    Windows and Linux legitimately execute different secret-file permission
    branches. Truncation prevents a two-line platform delta from oscillating the
    checked-in badge while never overstating measured coverage.
    """
    return math.floor(percent * 10 + 1e-9) / 10


_BADGE_VALUE = re.compile(r'aria-label="[^"]*: ([0-9]+(?:\.[0-9]+)?)%"')


def badge_percent_from_svg(badge: Path) -> float | None:
    """Read the percentage shown by a badge written by badge_svg."""
    try:
        match = _BADGE_VALUE.search(badge.read_text(encoding="utf-8"))
    except OSError:
        return None
    return float(match.group(1)) if match else None


def verify_badge(badge: Path, measured: float, tolerance: float) -> str | None:
    """Return a failure message when the committed badge is not current.

    Measured totals differ slightly between runs and platforms: Windows and
    Linux execute different secret-file permission branches, and a few
    background-task paths are timing dependent. An exact match on the rounded
    value therefore flips on unrelated commits, so the badge only has to be
    within ``tolerance`` percentage points of the measurement.
    """
    shown = badge_percent_from_svg(badge)
    if shown is None:
        return f"{badge} is missing or has no coverage value"
    if abs(shown - measured) > tolerance + 1e-9:
        return (
            f"{badge} shows {shown:.1f}% but measured coverage is {measured:.2f}% "
            f"(tolerance {tolerance:.1f} points); regenerate it with --badge"
        )
    return None


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("report", type=Path, nargs="?", default=Path("coverage.xml"))
    parser.add_argument("--badge", type=Path)
    parser.add_argument("--verify-badge", type=Path)
    parser.add_argument("--badge-tolerance", type=float, default=0.3)
    parser.add_argument("--check", action="store_true")
    parser.add_argument("--config-min", type=float)
    parser.add_argument("--main-min", type=float)
    parser.add_argument("--src-min", type=float)
    args = parser.parse_args()

    coverage = component_coverage(args.report)
    for name in ("config.py", "main.py", "src", "total"):
        item = coverage[name]
        print(f"{name}: {item.percent:.2f}% ({item.covered}/{item.valid})")

    if args.badge:
        total = coverage["total"].percent
        args.badge.write_text(
            badge_svg("coverage", f"{_badge_percent(total):.1f}%", _color(total)),
            encoding="utf-8",
        )

    failures = []
    if args.verify_badge:
        badge_failure = verify_badge(
            args.verify_badge, coverage["total"].percent, args.badge_tolerance
        )
        if badge_failure:
            failures.append(badge_failure)
        else:
            print(
                f"{args.verify_badge} is within {args.badge_tolerance:.1f} points "
                "of measured coverage"
            )

    required = {}
    if args.check:
        required.update({"config.py": 100.0, "main.py": 100.0, "src": 90.0})
    if args.config_min is not None:
        required["config.py"] = args.config_min
    if args.main_min is not None:
        required["main.py"] = args.main_min
    if args.src_min is not None:
        required["src"] = args.src_min
    failures.extend(
        f"{name} is {coverage[name].percent:.2f}%; required {target:.2f}%"
        for name, target in required.items()
        if coverage[name].percent + 1e-9 < target
    )
    if failures:
        print("Coverage quality gate failed:")
        print("\n".join(f"- {failure}" for failure in failures))
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
