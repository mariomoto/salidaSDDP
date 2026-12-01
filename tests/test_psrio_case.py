from unittest.mock import MagicMock, patch

import pytest

from PSRTools.PSRIOCase import PSRIOCase, PSRIOCasesList


def test_writes_aggregated_integer_study_metadata(tmp_path):
    studies = []
    for initial_year, number_stages in [(2026, 12), (2025, 24)]:
        study = MagicMock()
        metadata = {
            "InitialYear": initial_year,
            "NumberStages": number_stages,
            "NumberSimulations": 10,
        }
        study.get.side_effect = lambda name, metadata=metadata: metadata.get(name, [])
        studies.append(study)

    commands = tmp_path / "psrio_commands.csv"
    commands.write_text(
        "command,psr_study_path,levels,spawn,file,agents\n"
        f"csv,{tmp_path / 'first'},X,,gerter,\n"
        f"csv,{tmp_path / 'second'},X,,gerter,\n",
        encoding="latin-1",
    )
    with (
        patch("psr.factory.load_study", side_effect=studies),
        patch("PSRTools.PSRIOCase.convert_to_short_path", side_effect=lambda path: path),
        patch("PSRTools.PSRIOCase.my_print"),
    ):
        PSRIOCasesList(str(tmp_path))

    assert (tmp_path / "study.csv").read_text(encoding="utf-8") == (
        "InitialYear, 2025\nNumberStages, 36\nNumberSimulations, 10\n"
    )


@pytest.mark.parametrize("field", ["InitialYear", "NumberStages"])
def test_rejects_non_integer_metadata(tmp_path, field):
    study = MagicMock()
    metadata: dict[str, int | str] = {"InitialYear": 2026, "NumberStages": 12}
    metadata[field] = "invalid"
    study.get.side_effect = lambda name: metadata.get(name, [])

    with patch("psr.factory.load_study", return_value=study):
        with pytest.raises(TypeError, match=f"Study {field} must be an integer"):
            PSRIOCase(str(tmp_path), str(tmp_path), str(tmp_path), [])


def test_spawn_code_m_adds_dmcmgb_command(tmp_path):
    study = MagicMock()
    metadata = {
        "InitialYear": 2026,
        "NumberStages": 12,
        "NumberSimulations": 10,
    }
    study.get.side_effect = lambda name: metadata.get(name, [])

    with patch("psr.factory.load_study", return_value=study):
        case = PSRIOCase(
            str(tmp_path),
            str(tmp_path),
            str(tmp_path),
            ["csv,X,M,gerter,"],
        )

    command = case.psrio_commands["dmcmgbX_s"][0]
    assert command.file == "dmcmgb"
    assert command.spawn == "_s"
