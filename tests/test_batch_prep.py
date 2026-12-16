import pytest

from PSRTools.BatchPrep import prepare_batch_folders


def test_batch_rebuilds_enabled_files_without_changing_parent_or_disabled_files(tmp_path):
    alpha = tmp_path / "alpha"
    alpha.mkdir()
    beta = tmp_path / "nested" / "beta"
    (tmp_path / "folders.csv").write_text(
        f"Folder,Cloud,IO\nalpha,1,1\n{beta},1,1\ncloud,1,0\nskip,0,0\n#ignored,1,1\n"
    )
    cloud_header = "command,version,price,memory,processes,pathname,parent_id,id,output_files,extensions\r\n"
    alpha_row = r"Download,18,TRUE,,,C:\models\alpha\2029,,123,beta," + "\r\n"
    other_row = r"Download,18,TRUE,,,C:\models\\2029,,456,beta," + "\r\n"
    duplicate = r"Download,18,TRUE,,,C:\models\unused\2029,,123,beta,"
    cloud_template = (cloud_header + alpha_row + other_row + duplicate).encode("utf-8-sig")
    (tmp_path / "psrcloud_commands.csv").write_bytes(cloud_template)
    io_header = "command,pathname,levels,spawn,file,agents\n"
    io_template = (
        io_header
        + r"csv,C:\semilla\semilla\2029,X,,cmgbus,semilla" + "\n"
        + r"skip,\\server\share\\2030,M,,otro,café" + "\n"
        + r"csv,C:\semilla\\2029,X,,cmgbus,semilla"
    ).encode("latin-1")
    (tmp_path / "psrio_commands.csv").write_bytes(io_template)
    (alpha / "psrcloud_commands.csv").write_text("stale IDs and clones")
    (alpha / "psrio_commands.csv").write_text("stale IO rows")
    (tmp_path / "cloud").mkdir()
    disabled_file = tmp_path / "cloud" / "psrio_commands.csv"
    disabled_file.write_bytes(b"leave alone")

    prepare_batch_folders(str(tmp_path))

    for folder in (alpha, beta, tmp_path / "cloud"):
        assert (folder / "psrcloud_commands.csv").read_bytes() == (
            cloud_header
            + rf"Download,18,TRUE,,,C:\models\{folder.name}\2029,,123,beta," + "\r\n"
            + rf"Download,18,TRUE,,,C:\models\{folder.name}\2029,,456,beta," + "\r\n"
        ).encode()
    for folder in (alpha, beta):
        assert (folder / "psrio_commands.csv").read_text(encoding="utf-8") == (
            io_header
            + rf"csv,C:\semilla\{folder.name}\2029,X,,cmgbus,semilla" + "\n"
            + rf"skip,\\server\share\{folder.name}\2030,M,,otro,café" + "\n"
        )
    assert disabled_file.read_bytes() == b"leave alone"
    assert not (tmp_path / "skip").exists()
    assert not (tmp_path / "#ignored").exists()
    assert (tmp_path / "psrcloud_commands.csv").read_bytes() == cloud_template
    assert (tmp_path / "psrio_commands.csv").read_bytes() == io_template


def test_missing_parent_template_aborts_before_overwriting_even_if_child_has_one(tmp_path):
    (tmp_path / "folders.csv").write_text("Folder,Cloud,IO\njob,1,1\n")
    (tmp_path / "psrcloud_commands.csv").write_text("command,v,p,m,n,pathname,parent,id,out,ext\n")
    job = tmp_path / "job"
    job.mkdir()
    for filename in ("psrcloud_commands.csv", "psrio_commands.csv"):
        (job / filename).write_bytes(b"original")

    with pytest.raises(FileNotFoundError) as error:
        prepare_batch_folders(str(tmp_path))

    assert error.value.filename == str(tmp_path / "psrio_commands.csv")
    assert (job / "psrcloud_commands.csv").read_bytes() == b"original"


def test_io_only_batch_needs_no_cloud_template_and_rejects_parent_as_destination(tmp_path):
    folders = tmp_path / "folders.csv"
    folders.write_text("Folder,Cloud,IO\nchild,0,1\n")
    source = tmp_path / "psrio_commands.csv"
    source.write_text("command,pathname,levels,spawn,file,agents\n")
    prepare_batch_folders(str(tmp_path))
    assert (tmp_path / "child" / source.name).read_bytes() == source.read_bytes()

    folders.write_text("Folder,Cloud,IO\n.,0,1\n")
    with pytest.raises(ValueError, match="distinct from the batch parent"):
        prepare_batch_folders(str(tmp_path))
