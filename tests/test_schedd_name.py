"""computing.schedd_host resolution against the collector's registered names."""

from fastink.computing.htc.schedd_name import locate_schedd, resolve_schedd_name


def test_full_name_is_matched_exactly():
    names = ["scheduler@a", "other@a"]
    assert resolve_schedd_name(names, "other@a") == "other@a"
    assert resolve_schedd_name(names, "scheduler@b") is None


def test_bare_hostname_matches_a_single_schedd():
    assert resolve_schedd_name(["scheduler@host.a"], "host.a") == "scheduler@host.a"
    assert resolve_schedd_name(["batch@host.a"], "host.a") == "batch@host.a"


def test_bare_hostname_is_ambiguous_with_two_schedds():
    assert resolve_schedd_name(["scheduler@host", "batch@host"], "host") is None


def test_unknown_or_empty_values_return_none():
    assert resolve_schedd_name(["scheduler@host"], "other") is None
    assert resolve_schedd_name(["scheduler@host"], "") is None


class _LocateError(Exception):
    pass


class _FakeHtcondor:
    HTCondorLocateError = _LocateError

    class DaemonTypes:
        Schedd = "schedd"

    class AdTypes:
        Schedd = "schedd-ad"


class _FakeCollector:
    def __init__(self, names):
        self.names = list(names)
        self.located = []
        self.queried = 0

    def locate(self, kind, name):
        assert kind == "schedd"
        self.located.append(name)
        if name in self.names:
            return {"Name": name}
        raise _LocateError("not found")

    def query(self, kind, projection=None):
        assert kind == "schedd-ad" and projection == ["Name"]
        self.queried += 1
        return [{"Name": name} for name in self.names]


def test_locate_schedd_exact_name_needs_no_query():
    coll = _FakeCollector(["scheduler@host"])
    assert locate_schedd(coll, _FakeHtcondor, "scheduler@host") == {
        "Name": "scheduler@host"
    }
    assert coll.located == ["scheduler@host"]
    assert coll.queried == 0


def test_locate_schedd_resolves_a_bare_hostname():
    coll = _FakeCollector(["scheduler@host"])
    assert locate_schedd(coll, _FakeHtcondor, "host") == {"Name": "scheduler@host"}
    assert coll.located == ["host", "scheduler@host"]
    assert coll.queried == 1


def test_locate_schedd_reports_the_registered_names():
    coll = _FakeCollector(["scheduler@host", "batch@other"])
    try:
        locate_schedd(coll, _FakeHtcondor, "missing")
    except _LocateError as exc:
        message = str(exc)
    else:  # pragma: no cover - the call must raise
        raise AssertionError("expected HTCondorLocateError")
    assert "registered names" in message
    assert "scheduler@host" in message and "batch@other" in message
