import ctypes
import io
import json
import sys
import threading
import time
import urllib.error
import urllib.request
from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import MagicMock, patch
from urllib.parse import urlencode

import pytest

import server
import utils

TOKEN = "test-token"


@pytest.fixture
def api(tmp_path, monkeypatch):
    monkeypatch.setattr(utils, "HISTORY_FILE", str(tmp_path / "history.json"))
    monkeypatch.setattr(server, "convert_to_short_path", lambda path: path)
    routers = [server.OutputRouter(io.StringIO()), server.OutputRouter(io.StringIO())]
    batch = MagicMock()
    manager = server.RunManager(routers, execute=batch)
    httpd = server.ApiServer(("127.0.0.1", 0), TOKEN, manager, io.StringIO())
    thread = threading.Thread(
        target=httpd.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
    )
    thread.start()
    yield SimpleNamespace(
        url=f"http://127.0.0.1:{httpd.server_address[1]}",
        batch=batch,
        manager=manager,
        routers=routers,
    )
    httpd.shutdown()
    httpd.server_close()


@contextmanager
def routed_output(api):
    # Installed inside the test: pytest restores its capture streams before each test phase.
    with patch.object(sys, "stdout", api.routers[0]), patch.object(sys, "stderr", api.routers[1]):
        yield


def call(api, path, *, token=TOKEN, body=None):
    request = urllib.request.Request(api.url + path, method="GET" if body is None else "POST")
    if token is not None:
        request.add_header("Authorization", f"Bearer {token}")
    data = None if body is None else json.dumps(body).encode("utf-8")
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open(request, data, timeout=10) as response:
            return response.status, json.loads(response.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())


def wait_for_run(api, run_id):
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        _, body = call(api, f"/api/runs/{run_id}")
        if body["run"]["status"] != "running":
            return body["run"]
        time.sleep(0.02)
    raise AssertionError(f"Run {run_id} did not finish.")


@pytest.mark.parametrize("token", [None, "wrong-token"])
def test_requests_without_the_server_token_are_rejected(api, tmp_path, token):
    for path, body in [
        ("/api/history", None),
        ("/api/runs", {"folder": str(tmp_path)}),
        ("/api/runs/current/readme", None),
    ]:
        status, response = call(api, path, token=token, body=body)
        assert status == 401
        assert "token" in response["error"]
    api.batch.assert_not_called()


def test_run_streams_output_to_app_and_log_and_reuses_history_entry(api, tmp_path):
    folder = tmp_path / "jobs"
    folder.mkdir()
    # The desktop picker stores forward slashes.
    utils.save_history([folder.as_posix()])
    api.batch.side_effect = lambda path, include: print("first line\nsecond line")

    with routed_output(api):
        status, body = call(
            api, "/api/runs", body={"folder": str(folder), "include_subfolders": True}
        )
        assert status == 201
        run = wait_for_run(api, body["run"]["id"])
        print("after the run")

    api.batch.assert_called_once_with(str(folder), True)
    assert run["status"] == "succeeded"
    assert run["error"] is None
    assert run["lines"] == ["first line", "second line"]
    assert run["next"] == 2
    _, update = call(api, f"/api/runs/{run['id']}?since=1")
    assert update["run"]["lines"] == ["second line"]
    with open(run["log_path"], encoding="utf-8") as f:
        assert f.read() == "first line\nsecond line\n"
    assert utils.load_history() == [folder.as_posix()]


def test_readme_endpoint_returns_the_run_folder_readme(api, tmp_path):
    folder = tmp_path / "jobs"
    folder.mkdir()
    contents = "salidaSDDP results\n\nEnergyOutputs.csv\n"
    (folder / "README.txt").write_bytes(contents.encode("utf-8"))
    run = server.Run(str(folder), False)
    run.finish(None)
    api.manager.current = run

    status, body = call(api, f"/api/runs/{run.id}/readme")

    assert status == 200
    assert body == {
        "filename": "README.txt",
        "readmes": [{"folder": str(folder), "contents": contents}],
    }


def test_readme_endpoint_returns_reports_for_each_batch_folder(api, tmp_path):
    parent = tmp_path / "batch"
    parent.mkdir()
    folders = [parent / "first", parent / "second"]
    for folder in folders:
        folder.mkdir()
        (folder / "psrio_commands.csv").write_text("command\n", encoding="utf-8")
        (folder / "README.txt").write_text(folder.name, encoding="utf-8")
    (parent / "folders.csv").write_text(
        "Folder,Cloud,IO\nfirst,0,1\nsecond,0,1\n", encoding="utf-8"
    )
    run = server.Run(str(parent), True)
    run.finish(None)
    api.manager.current = run

    status, body = call(api, f"/api/runs/{run.id}/readme")

    assert status == 200
    assert body["readmes"] == [
        {"folder": str(folder), "contents": folder.name} for folder in folders
    ]


def test_readme_endpoint_limits_combined_batch_report_size(api, tmp_path, monkeypatch):
    parent = tmp_path / "batch"
    parent.mkdir()
    folders = [parent / "first", parent / "second"]
    for folder in folders:
        folder.mkdir()
        (folder / "psrio_commands.csv").write_text("command\n", encoding="utf-8")
        (folder / "README.txt").write_text("1234", encoding="utf-8")
    (parent / "folders.csv").write_text(
        "Folder,Cloud,IO\nfirst,0,1\nsecond,0,1\n", encoding="utf-8"
    )
    run = server.Run(str(parent), True)
    run.finish(None)
    api.manager.current = run
    monkeypatch.setattr(server, "MAX_READMES_TOTAL_BYTES", 5)

    status, body = call(api, f"/api/runs/{run.id}/readme")

    assert status == 413
    assert "Combined README.txt reports exceed" in body["error"]


@pytest.mark.parametrize(
    "filename,expected_status,expected_error",
    [
        ("missing", 404, "README.txt has not been generated"),
        ("large", 413, "exceeds the 2 MiB limit"),
    ],
)
def test_readme_endpoint_reports_missing_or_oversized_files(
    api, tmp_path, filename, expected_status, expected_error
):
    folder = tmp_path / filename
    folder.mkdir()
    if filename == "large":
        (folder / "README.txt").write_bytes(b"x" * (server.MAX_README_BYTES + 1))
    run = server.Run(str(folder), False)
    run.finish(None)
    api.manager.current = run

    status, body = call(api, f"/api/runs/{run.id}/readme")

    assert status == expected_status
    assert expected_error in body["error"]


def test_second_run_is_rejected_while_one_is_running(api, tmp_path):
    release = threading.Event()
    api.batch.side_effect = lambda path, include: release.wait(10)
    status, first = call(api, "/api/runs", body={"folder": str(tmp_path)})
    assert status == 201
    try:
        status, body = call(api, "/api/runs", body={"folder": str(tmp_path)})
        assert status == 409
        assert body["run"]["id"] == first["run"]["id"]
        assert call(api, "/api/info")[1]["running"] is True
        assert call(api, "/api/runs/current")[1]["run"]["id"] == first["run"]["id"]
    finally:
        release.set()

    assert wait_for_run(api, first["run"]["id"])["status"] == "succeeded"
    api.batch.assert_called_once_with(str(tmp_path), False)


@pytest.mark.parametrize("error,message,logged", [
    (ValueError("Invalid levels"), "Invalid levels", "Error: Invalid levels"),
    (KeyError("gerter"), "KeyError: 'gerter'", "Traceback (most recent call last):"),
])
def test_failed_run_reports_the_error_like_the_desktop_dialog(api, tmp_path, error, message, logged):
    api.batch.side_effect = error

    with routed_output(api):
        _, body = call(api, "/api/runs", body={"folder": str(tmp_path)})
        run = wait_for_run(api, body["run"]["id"])

    assert run["status"] == "failed"
    assert run["error"] == message
    assert any(line.endswith(logged) for line in run["lines"])
    status, body = call(api, "/api/runs", body={"folder": str(tmp_path)})
    assert status == 201
    wait_for_run(api, body["run"]["id"])


@pytest.mark.parametrize("body,expected_status", [
    ({"folder": "relative"}, 400),
    ({"folder": "{tmp}\\missing"}, 404),
    ({"folder": "{tmp}", "include_subfolders": "yes"}, 400),
])
def test_invalid_run_requests_do_not_start_a_run(api, tmp_path, body, expected_status):
    body = {key: value.format(tmp=tmp_path) if isinstance(value, str) else value
            for key, value in body.items()}

    status, response = call(api, "/api/runs", body=body)

    assert status == expected_status
    assert response["error"]
    api.batch.assert_not_called()


def test_browse_lists_visible_subfolders_and_command_files(api, tmp_path):
    for name in ("beta", "Alpha", "hidden"):
        (tmp_path / name).mkdir()
    ctypes.windll.kernel32.SetFileAttributesW(str(tmp_path / "hidden"), 0x2)
    for name in ("psrio_commands.csv", "folders.csv", "notes.txt"):
        (tmp_path / name).touch()

    status, body = call(api, "/api/browse?" + urlencode({"path": str(tmp_path)}))

    assert status == 200
    assert body["path"] == str(tmp_path)
    assert body["parent"] == str(tmp_path.parent)
    assert body["folders"] == [
        {"name": "Alpha", "path": str(tmp_path / "Alpha")},
        {"name": "beta", "path": str(tmp_path / "beta")},
    ]
    assert body["command_files"] == ["folders.csv", "psrio_commands.csv"]

    _, drives = call(api, "/api/browse")
    assert drives["parent"] is None
    assert {"name": "C:\\", "path": "C:\\"} in drives["folders"]
    assert call(api, "/api/browse?path=relative")[0] == 400
