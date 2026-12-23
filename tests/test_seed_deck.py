from unittest.mock import MagicMock, patch

import pytest

from PSRTools.PSRCloudCase import PSRCloudCase, PSRCloudCommandsList
from PSRTools.SeedDeck import expand_psrio_rows, expand_single_case, get_initial_year, set_initial_year

SDDP_DAT = b"SDDP\r\nMES/SEMANA INICIAL           1\r\nANO INICIAL               2029\r\nANO COND. INIC. HIDRO     2010\r\n"


@pytest.fixture(autouse=True)
def identity_short_path():
    with (
        patch("PSRTools.SeedDeck.convert_to_short_path", side_effect=lambda p: p),
        patch("PSRTools.PSRCloudCase.convert_to_short_path", side_effect=lambda p: p),
        patch("PSRTools.SeedDeck.my_print"),
        patch("PSRTools.PSRCloudCase.my_print"),
    ):
        yield


def make_folder(tmp_path, rows, year_in_dat=2029):
    seed = tmp_path / "study" / "2029"
    seed.mkdir(parents=True)
    (seed / "sddp.dat").write_bytes(SDDP_DAT.replace(b"2029", str(year_in_dat).encode()))
    lines = ["command,version,price,memory,processes,pathname,parent_id,id,output_files,extensions"]
    lines += [row.format(seed=seed) for row in rows]
    (tmp_path / "psrcloud_commands.csv").write_bytes(("\r\n".join(lines) + "\r\n").encode())
    return seed


def test_set_initial_year_keeps_alignment_and_other_years():
    result = set_initial_year(SDDP_DAT, 2035)

    assert result == SDDP_DAT.replace(b"INICIAL               2029", b"INICIAL               2035")
    assert get_initial_year(result) == 2035


def test_expand_appends_six_yearly_clones(tmp_path):
    seed = make_folder(tmp_path, ["RunDownload,18.0.11,FALSE,,,{seed},230508,,cmgbus;coster,"])

    deck = expand_single_case(str(tmp_path))

    content = (tmp_path / "psrcloud_commands.csv").read_bytes().decode()
    rows = content.split("\r\n")
    assert rows[-1] == "" and len(rows) == 9
    for i, year in enumerate(range(2030, 2036), start=2):
        assert rows[i] == f"RunDownload,18.0.11,FALSE,,,{tmp_path / 'study' / str(year)},230508,,cmgbus;coster,"
    assert list(deck.clone_paths) == list(range(2030, 2036))
    assert not (tmp_path / "study" / "2030").exists()
    assert (seed / "sddp.dat").read_bytes() == SDDP_DAT


def test_expand_uses_requested_clone_count(tmp_path):
    make_folder(tmp_path, ["Run,18.0.11,FALSE,,,{seed},,,cmgbus,"])

    deck = expand_single_case(str(tmp_path), 2)

    rows = (tmp_path / "psrcloud_commands.csv").read_bytes().decode().split("\r\n")[1:-1]
    assert [row.split(",")[5][-4:] for row in rows] == ["2029", "2030", "2031"]
    assert list(deck.clone_paths) == [2030, 2031]


def test_expand_with_no_clones_leaves_files_untouched(tmp_path):
    seed = make_psrio_folder(tmp_path)
    (tmp_path / "psrcloud_commands.csv").write_text(
        f"command,version,price,memory,processes,pathname,parent_id,id,output_files,extensions\nRun,18,FALSE,,,{seed},,,cmgbus,\n"
    )
    before = {name: (tmp_path / name).read_bytes() for name in ("psrcloud_commands.csv", "psrio_commands.csv")}

    assert expand_single_case(str(tmp_path), 0) is None
    assert expand_psrio_rows(str(tmp_path), 0) is False
    assert {name: (tmp_path / name).read_bytes() for name in before} == before


@pytest.mark.parametrize(
    "rows",
    [
        ["Download,18.0.11,FALSE,,,{seed},,111,cmgbus,"],
        ["Run,18.0.11,FALSE,,,{seed},,,cmgbus,", "Run,18.0.11,FALSE,,,{seed},,,cmgbus,"],
    ],
)
def test_expand_ignores_other_commands_and_multiple_rows(tmp_path, rows):
    make_folder(tmp_path, rows)
    before = (tmp_path / "psrcloud_commands.csv").read_bytes()

    assert expand_single_case(str(tmp_path)) is None
    assert (tmp_path / "psrcloud_commands.csv").read_bytes() == before


def test_expand_aborts_when_initial_year_does_not_match_path(tmp_path):
    make_folder(tmp_path, ["Run,18.0.11,FALSE,,,{seed},,,cmgbus,"], year_in_dat=2028)
    before = (tmp_path / "psrcloud_commands.csv").read_bytes()

    with pytest.raises(ValueError, match="does not match"):
        expand_single_case(str(tmp_path))
    assert (tmp_path / "psrcloud_commands.csv").read_bytes() == before


def test_clones_upload_from_seed_and_populate_clone_folders(tmp_path):
    seed = make_folder(tmp_path, ["RunDownload,18.0.11,FALSE,,,{seed},230508,999,cmgbus,"])
    deck = expand_single_case(str(tmp_path))
    commands = PSRCloudCommandsList(str(tmp_path))
    deck.attach(commands)

    uploads = []
    client = MagicMock()

    def run_case(case):
        uploads.append((case.data_path, get_initial_year((seed / "sddp.dat").read_bytes())))
        return 1000 + len(uploads)

    client.run_case.side_effect = run_case
    client.get_status.return_value = ("ExecutionStatus.SUCCESS", "Done")
    client.list_download_files.return_value = [{"name": "cmgbus.hdr"}, {"name": "cmgbus.bin"}]

    with patch("PSRTools.PSRCloudCase.psr.cloud.status.FINISHED_STATUS", ["ExecutionStatus.SUCCESS"]):
        for command in commands:
            case = PSRCloudCase(client, command)
            case.run_study()
            assert deck.ready.is_set() == (command is commands[-1])
        for command in commands:
            PSRCloudCase(client, command).download_files()

    assert uploads == [(str(seed), year) for year in range(2029, 2036)]
    rows = (tmp_path / "psrcloud_commands.csv").read_bytes().decode().split("\r\n")[1:-1]
    assert [row.split(",")[7] for row in rows] == [str(1001 + i) for i in range(7)]
    assert (seed / "sddp.dat").read_bytes() == SDDP_DAT
    for year in range(2030, 2036):
        clone = tmp_path / "study" / str(year)
        assert [p.name for p in clone.iterdir()] == ["sddp.dat"]
        assert get_initial_year((clone / "sddp.dat").read_bytes()) == year
    assert [c.args[1] for c in client.download_results.call_args_list] == [
        str(tmp_path / "study" / str(year)) for year in range(2029, 2036)
    ]


PSRIO_ROWS = [
    "csv;parquet, {seed} ,MDB,C,gerter,CAR.SMARIA",
    "ncsv;nparquet,{seed},MDB,,coster,CAR.SMARIA",
]


def make_psrio_folder(tmp_path, rows=PSRIO_ROWS, skip=()):
    seed = make_folder(tmp_path, [])
    for year in range(2030, 2036):
        clone = tmp_path / "study" / str(year)
        clone.mkdir()
        for name in ("gerter", "cmgbus", "coster"):
            for ext in ("hdr", "bin"):
                if (year, f"{name}.{ext}") not in skip:
                    (clone / f"{name}.{ext}").write_bytes(b"")
    lines = ["command,pathname,levels,spawn,file,agents"] + [row.format(seed=seed) for row in rows]
    (tmp_path / "psrio_commands.csv").write_bytes(("\r\n".join(lines) + "\r\n\r\n#notes\r\n").encode())
    return seed


def test_psrio_expansion_appends_rows_grouped_by_year(tmp_path):
    seed = make_psrio_folder(tmp_path)

    assert expand_psrio_rows(str(tmp_path)) is True

    lines = (tmp_path / "psrio_commands.csv").read_bytes().decode().split("\r\n")
    clones = [
        row.replace(" {seed} ", "{seed}").format(seed=tmp_path / "study" / str(year))
        for year in range(2030, 2036)
        for row in PSRIO_ROWS
    ]
    assert lines == ["command,pathname,levels,spawn,file,agents"] + [
        row.format(seed=seed) for row in PSRIO_ROWS
    ] + clones + ["", "#notes", ""]


def test_psrio_expansion_ignores_files_with_several_pathnames(tmp_path):
    make_psrio_folder(tmp_path, rows=[PSRIO_ROWS[0], PSRIO_ROWS[1].replace("{seed}", "{seed}0")])
    before = (tmp_path / "psrio_commands.csv").read_bytes()

    assert expand_psrio_rows(str(tmp_path)) is False
    assert (tmp_path / "psrio_commands.csv").read_bytes() == before


def test_tbl_only_rows_do_not_expand_or_require_local_study(tmp_path):
    commands = tmp_path / "psrio_commands.csv"
    commands.write_text(
        "command,pathname,levels,spawn,file,agents,case_id\n"
        f"tbl,{tmp_path / 'missing'},X,,demxba,,123\n",
        encoding="utf-8",
    )
    before = commands.read_bytes()
    assert expand_psrio_rows(str(tmp_path)) is False
    assert commands.read_bytes() == before


def test_mixed_tbl_clones_keep_only_local_format_and_clear_case_id(tmp_path):
    seed = make_psrio_folder(tmp_path, rows=[
        "tbl;csv,{seed},X,,gerter,,123",
        "tbl,{seed},X,,demxba,,124",
    ])
    commands = tmp_path / "psrio_commands.csv"
    data = commands.read_bytes().replace(b"file,agents\r\n", b"file,agents,case_id\r\n")
    commands.write_bytes(data)

    assert expand_psrio_rows(str(tmp_path), 1) is True

    lines = commands.read_bytes().decode().split("\r\n")
    assert f"tbl;csv,{seed},X,,gerter,,123" in lines
    assert f"tbl,{seed},X,,demxba,,124" in lines
    assert f"csv,{tmp_path / 'study' / '2030'},X,,gerter,," in lines
    assert not any(
        line.startswith("tbl") and f"{tmp_path / 'study' / '2030'}" in line
        for line in lines
    )


def test_invalid_tbl_case_id_does_not_append_local_clones(tmp_path):
    make_psrio_folder(tmp_path, rows=["tbl;csv,{seed},X,,gerter,,"])
    commands = tmp_path / "psrio_commands.csv"
    commands.write_bytes(commands.read_bytes().replace(b"file,agents\r\n", b"file,agents,case_id\r\n"))
    before = commands.read_bytes()
    with pytest.raises(ValueError, match="case_id"):
        expand_psrio_rows(str(tmp_path), 1)
    assert commands.read_bytes() == before


def test_psrio_expansion_aborts_when_clone_results_are_missing(tmp_path):
    make_psrio_folder(tmp_path, skip={(2031, "cmgbus.bin"), (2035, "coster.hdr")})
    before = (tmp_path / "psrio_commands.csv").read_bytes()

    with pytest.raises(ValueError) as error:
        expand_psrio_rows(str(tmp_path))

    assert str(error.value).splitlines()[1:] == [
        f"{tmp_path / 'study' / '2031'}: missing cmgbus.bin",
        f"{tmp_path / 'study' / '2035'}: missing coster.hdr",
    ]
    assert (tmp_path / "psrio_commands.csv").read_bytes() == before