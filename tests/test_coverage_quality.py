from pathlib import Path

from scripts.coverage_quality import _badge_percent, badge_svg, component_coverage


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
