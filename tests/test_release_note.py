from pathlib import Path
from runpy import run_path

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "scripts/gererate_newest_release_note.py"


@pytest.mark.parametrize(
    ("changelog", "expected"),
    [
        (
            "## 0.0.1\n\n- First release of `megstore`\n",
            "- First release of `megstore`\n",
        ),
        (
            "## 0.0.2\n- feat\n    - Added buffering\n        - Optional\n"
            "## 0.0.1\n- First release\n",
            "## New features\n- Added buffering\n    - Optional\n",
        ),
        (
            "# Changelog\n\n## 1.0.0\n\n- **Breaking change**\n"
            "    - Raised minimum Python\n"
            "\n- fix\n    - Fixed index uploads\n\n## 0.0.2\n- Older change\n",
            "## Breaking Changes\n- Raised minimum Python\n\n## Bug fixes\n"
            "- Fixed index uploads\n",
        ),
    ],
    ids=["plain-list", "adjacent-versions", "multiple-categories"],
)
def test_newest_release_note(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    changelog: str,
    expected: str,
) -> None:
    """Generate Markdown for the first release only.

    :param tmp_path: Directory for the sample changelog.
    :param monkeypatch: Fixture for changing the working directory.
    :param capsys: Fixture for capturing script output.
    :param changelog: Input Markdown.
    :param expected: Expected release notes.
    """
    monkeypatch.chdir(tmp_path)
    (tmp_path / "CHANGELOG.md").write_text(changelog, encoding="utf-8")
    run_path(str(SCRIPT), run_name="__main__")
    assert capsys.readouterr().out == expected
