from fastink.storage.utils import parse_ls_entry


def test_cvmfs_short_listing_marks_files_and_dirs():
    # CVMFS reports no owner/group, so xrdfs prints only
    # "<mode> <date> <time> <size> <path>".
    f = parse_ls_entry(
        "-r-x 2026-10-09 03:45:32        7287 /cvmfs/common.ihep.ac.cn/software/opencode/opencode-2.0.26-linux-x86_64/bin/opencode",
        dname="/cvmfs",
    )
    assert f["type"] == "file"
    assert f["path"].endswith("/bin/opencode")
    assert f["size"] == "7.12 KB"
    assert f["permission"] == "-r-x"

    d = parse_ls_entry(
        "dr-x 2026-11-24 04:22:17          33 /cvmfs/common.ihep.ac.cn/software/opencode/cache",
        dname="/cvmfs",
    )
    assert d["type"] == "directory"
    assert d["size"] == "33 B"


def test_normal_long_listing_keeps_owner_and_group():
    e = parse_ls_entry("-rw-r--r-- root root 6 2026-11-24 06:24:08 /tmp/f1")
    assert e["type"] == "file"
    assert (e["user"], e["group"]) == ("root", "root")
    assert e["path"] == "/tmp/f1"
    assert e["size"] == "6 B"


def test_directory_with_spaces_in_name():
    e = parse_ls_entry("drwxr-xr-x root root 6 2026-11-24 06:24:08 /tmp/my dir")
    assert e["type"] == "directory"
    assert e["path"] == "/tmp/my dir"


def test_cvmfs_short_listing_keeps_paths_with_spaces():
    e = parse_ls_entry("dr-x 2026-11-24 06:47:25           6 /data/sp ace dir")
    assert e["type"] == "directory"
    assert e["path"] == "/data/sp ace dir"


def test_symlink_is_resolved_through_the_local_filesystem(tmp_path):
    (tmp_path / "realdir").mkdir()
    (tmp_path / "realfile").write_text("x")
    (tmp_path / "link_to_dir").symlink_to(tmp_path / "realdir")
    (tmp_path / "link_to_file").symlink_to(tmp_path / "realfile")
    line = "lrwxrwxrwx root root 2 2026-11-24 06:24:08 {}/link_to_{} -> target"

    d = parse_ls_entry(line.format(tmp_path, "dir"))
    assert (d["type"], d["permission"]) == ("directory", "drwxrwxrwx")

    f = parse_ls_entry(line.format(tmp_path, "file"))
    assert (f["type"], f["permission"]) == ("file", "-rwxrwxrwx")


def test_xrootd6_short_listing_with_zone():
    # xrootd 6 prints local time and appends the zone, adding a column.
    plus8 = parse_ls_entry("-r-x 2026-10-09 11:45:32 +0800        7287 /cvmfs/x/opencode")
    assert plus8["type"] == "file"
    assert plus8["size"] == "7.12 KB"
    assert plus8["path"] == "/cvmfs/x/opencode"

    utc = parse_ls_entry("-r-x 2026-10-09 03:45:32 +0000        7287 /cvmfs/x/opencode")
    assert utc["size"] == "7.12 KB"
    assert utc["path"] == "/cvmfs/x/opencode"
    # Same instant: the two renderings must agree whatever the test host's zone.
    assert plus8["time"] == utc["time"]


def test_xrootd6_long_listing_with_zone():
    plus8 = parse_ls_entry("-rw-r--r-- root root 6 2026-11-24 06:24:08 +0800 /tmp/f1")
    utc = parse_ls_entry("-rw-r--r-- root root 6 2026-11-23 22:24:08 +0000 /tmp/f1")
    legacy = parse_ls_entry("-rw-r--r-- root root 6 2026-11-23 22:24:08 /tmp/f1")
    assert plus8["user"] == utc["user"] == legacy["user"] == "root"
    assert plus8["path"] == utc["path"] == legacy["path"] == "/tmp/f1"
    assert plus8["size"] == "6 B"
    assert plus8["time"] == utc["time"]
    # xrootd < 6 printed UTC without a zone; that reading is kept.
    assert legacy["time"] == utc["time"]


def test_xrootd6_zone_with_spaces_in_path():
    e = parse_ls_entry("dr-x 2026-11-24 06:47:25 +0800 6 /data/sp ace dir")
    assert (e["type"], e["size"], e["path"]) == ("directory", "6 B", "/data/sp ace dir")


def test_hidden_and_noise_lines_are_skipped():
    assert parse_ls_entry("") is None
    assert parse_ls_entry("total 12") is None
    assert parse_ls_entry("-rw-r--r-- root root 6 2026-11-24 06:24:08 /tmp/.hidden") is None
    assert (
        parse_ls_entry(
            "-rw-r--r-- root root 6 2026-11-24 06:24:08 /tmp/.hidden", showhidden=True
        )["type"]
        == "file"
    )


def test_dotfile_stat_ignores_the_hidden_filter(tmp_path):
    line = "-rw------- root root 12 2026-11-24 06:24:08 +0000 /home/x/.bashrc"
    # Listing hides dotfiles, but stat'ing one known path must still answer.
    assert parse_ls_entry(line) is None
    entry = parse_ls_entry(line, raw=True, showhidden=True)
    assert (entry["size"], entry["path"]) == (12, "/home/x/.bashrc")
