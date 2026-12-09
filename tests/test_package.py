import ai_orchestrator


def test_version_matches_pyproject():
    import tomllib
    from pathlib import Path

    meta = tomllib.loads((Path(__file__).parents[1] / "pyproject.toml").read_text())
    assert ai_orchestrator.__version__ == meta["project"]["version"]
