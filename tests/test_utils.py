import pytest
from unittest.mock import patch, MagicMock
from utils import (
    FolderJob,
    load_history,
    add_to_history,
    choose_directory_with_history,
    convert_to_short_path,
    get_output_folders,
    read_command_file,
)


def test_latin1_command_file_fallback_is_silent(tmp_path, capsys):
    filepath = tmp_path / "commands.csv"
    filepath.write_bytes("caf\u00e9".encode("latin-1"))

    assert read_command_file(str(filepath)).read() == "caf\u00e9"
    assert capsys.readouterr().out == ""


@pytest.mark.parametrize("encoding", ["utf-8", "utf-8-sig", "latin-1"])
@pytest.mark.parametrize("kind", ["cloud", "io"])
def test_command_readers_preserve_accented_paths(tmp_path, encoding, kind):
    from PSRTools.PSRCloudCase import PSRCloudCommandsList
    from PSRTools.PSRIOCase import PSRIOCasesList

    study_path = str(tmp_path / "Planificaci\u00f3n" / "2029")
    if kind == "cloud":
        filename = "psrcloud_commands.csv"
        row = f"Download,18.0.11,TRUE,,,{study_path},,231601,dmcmgb,\n"
    else:
        filename = "psrio_commands.csv"
        row = f"csv,{study_path},X,,gerter,\n"
    (tmp_path / filename).write_text("header\n" + row, encoding=encoding)

    with (
        patch("PSRTools.PSRCloudCase.convert_to_short_path", side_effect=lambda path: path),
        patch("PSRTools.PSRIOCase.convert_to_short_path", side_effect=lambda path: path),
        patch("PSRTools.PSRIOCase.PSRIOCase") as case,
        patch("PSRTools.PSRIOCase.PSRIOCasesList.load_study"),
    ):
        case.return_value.initial_year = 2029
        case.return_value.number_stages = 12
        case.return_value.number_simulations = 1
        if kind == "cloud":
            commands = PSRCloudCommandsList(str(tmp_path))
            assert commands[0].original_path == study_path
            assert commands[0].pathname == study_path
            assert commands[0].number_of_processes == 128
        else:
            PSRIOCasesList(str(tmp_path))
            assert case.call_args.args[1:3] == (study_path, study_path)


def test_invalid_process_count_defaults_to_128(tmp_path):
    from PSRTools.PSRCloudCase import PSRCloudCommandsList

    study_path = str(tmp_path / "2029")
    (tmp_path / "psrcloud_commands.csv").write_text(
        f"header\nDownload,18.0.11,TRUE,,100,{study_path},,1,dmcmgb,\n", encoding="utf-8"
    )

    with (
        patch("PSRTools.PSRCloudCase.convert_to_short_path", side_effect=lambda path: path),
        patch("PSRTools.PSRCloudCase.my_print") as log,
    ):
        commands = PSRCloudCommandsList(str(tmp_path))

    assert commands[0].number_of_processes == 128
    log.assert_any_call("Invalid process count; using 128")


def test_short_path_conversion_failure_is_not_a_relative_path(tmp_path):
    with patch("utils.ctypes.WinDLL") as dll:
        dll.return_value.GetShortPathNameW.return_value = 0
        with pytest.raises(OSError, match="Cannot convert parent directory"):
            convert_to_short_path(str(tmp_path / "2029"))


def test_short_path_conversion_grows_buffer_and_preserves_final_folder():
    parent = "C:\\" + "\\".join(["parent"] * 90)
    with patch("utils.ctypes.WinDLL") as dll:
        def convert(path, buffer, size):
            assert path == r"C:\original"
            if size <= len(parent):
                return len(parent) + 1
            buffer.value = parent
            return len(parent)

        dll.return_value.GetShortPathNameW.side_effect = convert
        assert convert_to_short_path(r"C:\original\Final Folder") == parent + r"\Final Folder"
        assert dll.return_value.GetShortPathNameW.call_count == 2


def test_short_path_conversion_rejects_relative_paths():
    with pytest.raises(ValueError, match="absolute path"):
        convert_to_short_path("2029")


class TestLoadHistory:
    def test_returns_empty_when_no_file(self, tmp_path):
        with patch("utils.HISTORY_FILE", str(tmp_path / "nonexistent.json")):
            assert load_history() == []

    def test_filters_nonexistent_dirs(self, tmp_path):
        import json

        history_file = tmp_path / "history.json"
        existing_dir = tmp_path / "exists"
        existing_dir.mkdir()
        history_file.write_text(
            json.dumps([str(existing_dir), str(tmp_path / "gone")])
        )
        with patch("utils.HISTORY_FILE", str(history_file)):
            result = load_history()
        assert result == [str(existing_dir)]


class TestAddToHistory:
    def test_adds_new_path_to_front(self):
        history = ["/a", "/b"]
        result = add_to_history(history, "/c")
        assert result[0] == "/c"

    def test_moves_existing_path_to_front(self):
        history = ["/a", "/b", "/c"]
        result = add_to_history(history, "/b")
        assert result[0] == "/b"
        assert result.count("/b") == 1

    def test_caps_at_max_history(self):
        history = [f"/{i}" for i in range(10)]
        result = add_to_history(history, "/new")
        assert len(result) == 10
        assert result[0] == "/new"


@pytest.mark.parametrize("history", [[], [r"C:\jobs"]])
@pytest.mark.parametrize("include_subfolders", [False, True])
def test_folder_picker_returns_toggle_for_new_and_recent_folders(history, include_subfolders):
    directory = r"C:\jobs"
    with (
        patch("utils.tk") as ui,
        patch("utils.load_history", return_value=history),
        patch("utils.save_history") as save_history,
        patch("utils.askdirectory", return_value=directory),
    ):
        ui.BooleanVar.return_value.get.return_value = include_subfolders
        ui.Listbox.return_value.curselection.return_value = (0,)

        def select_folder():
            prefix = "Use Selected" if history else "Browse"
            button = next(
                call.kwargs for call in ui.Button.call_args_list
                if call.kwargs["text"].startswith(prefix)
            )
            button["command"]()

        ui.Tk.return_value.mainloop.side_effect = select_folder
        result = choose_directory_with_history()

    assert result == (directory, include_subfolders)
    save_history.assert_called_once_with([directory])


@pytest.mark.parametrize("browse_then_cancel", [False, True])
def test_folder_picker_cancellation_does_not_select_a_folder(browse_then_cancel):
    with (
        patch("utils.tk") as ui,
        patch("utils.load_history", return_value=[]),
        patch("utils.save_history") as save_history,
        patch("utils.askdirectory", return_value=""),
    ):
        def cancel():
            if browse_then_cancel:
                button = next(
                    call.kwargs for call in ui.Button.call_args_list
                    if call.kwargs["text"].startswith("Browse")
                )
                button["command"]()
                ui.Tk.return_value.deiconify.assert_called_once()

        ui.Tk.return_value.mainloop.side_effect = cancel
        assert choose_directory_with_history() == (None, False)

    save_history.assert_not_called()


def test_single_folder_mode_does_not_select_children(tmp_path):
    (tmp_path / "child").mkdir()
    assert get_output_folders(str(tmp_path), False) == [FolderJob(str(tmp_path))]


def test_batch_selects_only_complete_listed_folders_in_list_order(tmp_path, capsys):
    for folder in [
        tmp_path, tmp_path / "zeta", tmp_path / "Alpha", tmp_path / "incomplete" / "nested"
    ]:
        folder.mkdir(parents=True, exist_ok=True)
        for filename in ("psrcloud_commands.csv", "psrio_commands.csv"):
            (folder / filename).touch()
    (tmp_path / "incomplete" / "psrcloud_commands.csv").touch()
    (tmp_path / "not_a_folder.txt").touch()
    (tmp_path / "folders.csv").write_text(
        "Folder,Cloud,IO\nzeta,1,1\nincomplete,1,1\nAlpha,1,1\n", encoding="utf-8"
    )

    folders = get_output_folders(str(tmp_path), True)

    assert folders == [FolderJob(str(tmp_path / "zeta")), FolderJob(str(tmp_path / "Alpha"))]
    output = capsys.readouterr().out
    assert str(tmp_path / "incomplete") in output
    assert "missing psrio_commands.csv" in output


def test_batch_reports_when_no_subfolders_have_both_command_files(tmp_path, capsys):
    (tmp_path / "empty").mkdir()
    (tmp_path / "folders.csv").write_text("Folder,Cloud,IO\nempty,1,1\n", encoding="utf-8")

    with pytest.raises(ValueError, match="No runnable folders listed"):
        get_output_folders(str(tmp_path), True)

    assert "missing psrcloud_commands.csv, psrio_commands.csv" in capsys.readouterr().out


def test_batch_requires_folders_file(tmp_path):
    with pytest.raises(FileNotFoundError, match="folders.csv"):
        get_output_folders(str(tmp_path), True)


def test_batch_skips_comments_warns_missing_and_accepts_absolute_paths(tmp_path, capsys):
    folder = tmp_path / "Planificaci\u00f3n"
    folder.mkdir()
    for filename in ("psrcloud_commands.csv", "psrio_commands.csv"):
        (folder / filename).touch()
    (tmp_path / "folders.csv").write_text(
        f"Folder,Cloud,IO\n\n #disabled-missing\n#another-missing,1,1\n"
        f"missing,1,1\n{folder},1,1\n{folder.name},1,1\n",
        encoding="utf-8-sig",
    )

    assert get_output_folders(str(tmp_path), True) == [FolderJob(str(folder))]

    output = capsys.readouterr().out
    assert f"Warning: folder does not exist: '{tmp_path / 'missing'}'" in output
    assert "disabled-missing" not in output
    assert "another-missing" not in output
    assert "Skipping duplicate folder" in output


def test_batch_all_commented_entries_produces_no_folder_warnings(tmp_path, capsys):
    (tmp_path / "folders.csv").write_text(
        "Folder,Cloud,IO\n#missing,1,1\n  #also-missing\n\n", encoding="utf-8"
    )

    with pytest.raises(ValueError, match="No runnable folders listed"):
        get_output_folders(str(tmp_path), True)

    assert capsys.readouterr().out == ""


def test_batch_requires_only_enabled_phase_files(tmp_path, capsys):
    for folder, filename in [
        ("cloud,only", "psrcloud_commands.csv"), ("io", "psrio_commands.csv")
    ]:
        (tmp_path / folder).mkdir()
        (tmp_path / folder / filename).touch()
    (tmp_path / "folders.csv").write_text(
        'Folder,Cloud,IO\n"cloud,only",1,0\nio,0,1\ndisabled,0,0\n',
        encoding="utf-8",
    )

    assert get_output_folders(str(tmp_path), True) == [
        FolderJob(str(tmp_path / "cloud,only"), True, False),
        FolderJob(str(tmp_path / "io"), False, True),
    ]
    assert "both disabled" in capsys.readouterr().out


@pytest.mark.parametrize("text", [
    "", "Wrong,Cloud,IO\n", "Folder,Cloud,IO\njob,2,1\n",
    "Folder,Cloud,IO\njob,1\n", "Folder,Cloud,IO\n,1,1\n",
    "Folder,Cloud,IO\njob,1,1,3\n", "Folder,Cloud,IO,n_years\njob,1,1\n",
    *(f"Folder,Cloud,IO,n_years\njob,1,1,{value}\n" for value in ("0", "21", "-1", "2.5", "abc")),
])
def test_batch_rejects_invalid_csv_header_or_flags(tmp_path, text):
    (tmp_path / "folders.csv").write_text(text, encoding="utf-8")
    with pytest.raises(ValueError, match="Expected header|Invalid row"):
        get_output_folders(str(tmp_path), True)


def test_batch_reads_n_years_with_blank_as_default(tmp_path):
    for name in ("one", "blank", "max"):
        (tmp_path / name).mkdir()
        (tmp_path / name / "psrio_commands.csv").touch()
    (tmp_path / "folders.csv").write_text(
        "Folder,Cloud,IO,n_years\none,0,1,1\nblank,0,1, \nmax,0,1,20\n", encoding="utf-8"
    )

    assert [job.n_years for job in get_output_folders(str(tmp_path), True)] == [1, 7, 20]
