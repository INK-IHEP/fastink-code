"""insert_job_info upsert semantics (HTCondor ClusterId reuse).

Every call site registers a NEW job, so any existing row for the same
(jobid, clusterid) key belongs to a previous, unrelated job and must be
fully reset -- and its gateway port torn down AFTER the transaction commits.

Runs against an in-memory SQLite database bound through the real
transactional_session decorator -- no site DB needed.  delete_gateway_iptable
is mocked out (no gateway in the test environment).
"""

import asyncio
import pytest
from sqlalchemy import create_engine, event, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session, scoped_session, sessionmaker

from fastink.computing.tools.db import db_tools
from fastink.database.sqla import models
from fastink.database.sqla import session as db_session


@pytest.fixture()
def sqlite_db(monkeypatch):
    engine = create_engine("sqlite:///:memory:", future=True)
    # Only the table under test: the full models metadata carries index names
    # that collide across unrelated tables on SQLite (MySQL scopes them per
    # table, SQLite globally), which makes a wholesale create_all fail.
    models.JobInfo.__table__.create(engine)
    scoped = scoped_session(
        sessionmaker(bind=engine, autoflush=True, expire_on_commit=True, future=True)
    )
    monkeypatch.setattr(db_session, "_ENGINE", engine)
    monkeypatch.setattr(db_session, "_SESSION", scoped)
    yield scoped
    scoped.remove()
    engine.dispose()


@pytest.fixture()
def gateway_calls(monkeypatch):
    """Record delete_gateway_iptable invocations instead of doing SSH."""
    calls = []
    monkeypatch.setattr(db_tools, "delete_gateway_iptable", lambda port: calls.append(port))
    return calls


def _rows(scoped):
    s = scoped()
    try:
        return s.execute(select(models.JobInfo)).scalars().all()
    finally:
        s.close()


def _insert(uid=1001, jobid=22368, clusterid="htcondor", job_type="enode",
            outpath="/tmp/a.out", errpath="/tmp/a.err", job_path="/tmp/jobA"):
    asyncio.run(db_tools.insert_job_info(uid, jobid, outpath, errpath, job_type, job_path, clusterid))


def _make_stale(scoped, *, status="RUNNING", port=0, clean=0):
    s = scoped()
    row = s.execute(select(models.JobInfo)).scalar()
    row.job_status = status
    row.connect_sign = "True"
    row.iptable_status = port
    row.iptable_clean = clean
    s.commit()
    row_id = row.id
    s.close()
    return row_id


def _assert_reset(r, uid=None):
    if uid is not None:
        assert r.uid == uid
    assert r.job_status == "SUBMITTED"
    assert r.job_start_time is None
    assert r.job_end_time is None
    assert r.connect_sign == "False"
    assert r.iptable_status == 0
    assert r.iptable_clean == 0


def test_fresh_insert_creates_row(sqlite_db):
    _insert()
    rows = _rows(sqlite_db)
    assert len(rows) == 1
    r = rows[0]
    assert (r.uid, r.jobid, r.clusterid) == (1001, 22368, "htcondor")
    assert r.job_status == "SUBMITTED"
    assert r.outpath == "/tmp/a.out"


@pytest.mark.parametrize("status,clean", [
    ("RUNNING", 0),   # stale in-flight row (cluster was reset)
    ("COMPLETED", 1), # terminal row with gateway already torn down
])
def test_same_uid_recycled_id_resets_runtime_state(sqlite_db, gateway_calls, status, clean):
    """Same uid + any old row (stale, cluster was reset): the new job must
    get a clean slate, not inherit the old job's status or a cleaned
    iptable_clean=1 that would block gateway creation."""
    _insert()
    _make_stale(sqlite_db, status=status, clean=clean)

    _insert(outpath="/tmp/new.out", errpath="/tmp/new.err", job_path="/tmp/jobB")

    rows = _rows(sqlite_db)
    assert len(rows) == 1
    r = rows[0]
    assert r.outpath == "/tmp/new.out"
    assert r.job_path == "/tmp/jobB"
    _assert_reset(r)
    assert gateway_calls == []  # no open port to tear down (clean=1 already done)


def test_cross_uid_takeover_without_raising(sqlite_db):
    _insert(uid=21628, job_type="vscode")
    old_id = _make_stale(sqlite_db, status="COMPLETED", clean=1)

    _insert(uid=60016, job_type="enode", outpath="/tmp/shijy.out",
            errpath="/tmp/shijy.err", job_path="/tmp/shijy_job")

    rows = _rows(sqlite_db)
    assert len(rows) == 1
    r = rows[0]
    assert r.id == old_id  # same row, taken over
    assert r.outpath == "/tmp/shijy.out"
    assert r.job_path == "/tmp/shijy_job"
    _assert_reset(r, uid=60016)


@pytest.mark.parametrize("old_uid,new_uid,port", [
    (21628, 60016, 12345),   # cross-uid reuse
    (1001, 1001, 23456),     # same-uid reuse
])
def test_open_gateway_port_torn_down_after_commit(sqlite_db, monkeypatch,
                                                  old_uid, new_uid, port):
    """The gateway port must be torn down AFTER the transaction commits.

    transactional_session owns an independent Session and uses a thread-local
    active marker. Run the spy on the event-loop thread so it can observe that
    marker; engine events record commit and connection return before teardown.
    """
    transaction_states = []
    lifecycle = []
    event.listen(db_session._ENGINE, "commit", lambda connection: lifecycle.append("commit"))
    event.listen(
        db_session._ENGINE,
        "checkin",
        lambda dbapi_connection, connection_record: lifecycle.append("checkin"),
    )

    def spy(p):
        assert p == port  # the correct port is torn down
        transaction_states.append((db_session._WRITE_STATE.active, list(lifecycle)))

    async def direct_to_thread(func, *args):
        func(*args)

    monkeypatch.setattr(db_tools, "delete_gateway_iptable", spy)
    monkeypatch.setattr(db_tools.asyncio, "to_thread", direct_to_thread)

    _insert(uid=old_uid, job_type="enode")
    _make_stale(sqlite_db, status="RUNNING", port=port, clean=0)

    lifecycle.clear()
    _insert(uid=new_uid, job_type="enode", outpath="/tmp/new.out",
            errpath="/tmp/new.err", job_path="/tmp/new_job")

    r = _rows(sqlite_db)[0]
    _assert_reset(r, uid=new_uid)
    # The owned transaction committed, returned its connection, and cleared
    # its active marker before the gateway callback; don't create a scoped session.
    assert transaction_states == [(False, ["commit", "checkin"])]


def test_gateway_not_called_when_commit_fails(sqlite_db, gateway_calls, monkeypatch):
    """If the real transaction commit fails, the gateway port must NOT be
    torn down (the row still points at it).  This drives the REAL upsert and
    injects the failure at session.commit, not by replacing the whole
    function, so it would also fail under a pre-commit-teardown design."""
    _insert(uid=21628, job_type="enode")
    _make_stale(sqlite_db, status="RUNNING", port=12345, clean=0)

    commit_calls = []

    def failing_commit(self):
        commit_calls.append(type(self))
        raise IntegrityError("simulated commit failure", None, None)

    monkeypatch.setattr(Session, "commit", failing_commit)

    with pytest.raises(IntegrityError):
        _insert(uid=60016)

    assert len(commit_calls) == 2  # insert_job_info retries once after IntegrityError
    assert gateway_calls == []  # nothing torn down because the commit failed


def test_upsert_reraises_integrity_error_unwrapped(sqlite_db, monkeypatch):
    """The inner _upsert_job_info must let IntegrityError keep its type (not
    wrap it into a generic Exception), or the retry in insert_job_info would
    be dead code.  This test drives the REAL _upsert_job_info to its flush
    with a genuine unique-key violation."""
    # First registration creates the row through the real path.
    _insert(uid=21628)

    # Force a genuine unique-key collision on the next flush: pretend the
    # SELECT found nothing (so the code takes the INSERT branch) even though
    # the row exists.
    real_execute = Session.execute
    intercepted = []

    class EmptyResult:
        def scalar(self):
            return None

    def blind_execute(self, stmt, *a, **k):
        # Only blind the JobInfo SELECT that looks up the existing row;
        # everything else behaves normally.
        sql = str(stmt)
        if "job_info_table" in sql and sql.lstrip().upper().startswith("SELECT"):
            intercepted.append((type(self), sql))
            return EmptyResult()
        return real_execute(self, stmt, *a, **k)

    monkeypatch.setattr(Session, "execute", blind_execute)

    with pytest.raises(IntegrityError):
        db_tools._upsert_job_info(60016, 22368, "/tmp/x.out", "/tmp/x.err",
                                  "enode", "/tmp/x_job", "htcondor")
    assert len(intercepted) == 1
    assert "job_info_table" in intercepted[0][1]


def test_concurrent_first_registration_retries_on_integrity_error(sqlite_db, monkeypatch):
    """Two concurrent FIRST registrations of the same key: the loser's INSERT
    hits the unique constraint; insert_job_info must retry the upsert (which
    then takes the update path) instead of surfacing the error."""
    real_upsert = db_tools._upsert_job_info
    attempts = []

    def flaky(*a, **k):
        attempts.append(1)
        if len(attempts) == 1:
            raise IntegrityError("Duplicate entry", None, None)
        return real_upsert(*a, **k)

    monkeypatch.setattr(db_tools, "_upsert_job_info", flaky)

    # must not raise despite the first attempt failing
    _insert(uid=60016)

    assert len(attempts) == 2  # retried once
    r = _rows(sqlite_db)[0]
    assert r.uid == 60016
    assert r.job_status == "SUBMITTED"


def test_gateway_teardown_failure_does_not_block_registration(sqlite_db, monkeypatch):
    """A failing delete_gateway_iptable must not abort the job registration;
    the row is still reset and the port is logged for manual cleanup."""
    def boom(port):
        raise RuntimeError("ssh unreachable")
    monkeypatch.setattr(db_tools, "delete_gateway_iptable", boom)

    _insert(uid=21628, job_type="enode")
    _make_stale(sqlite_db, status="RUNNING", port=12345, clean=0)

    # must not raise
    _insert(uid=60016, job_type="enode", outpath="/tmp/new.out",
            errpath="/tmp/new.err", job_path="/tmp/new_job")

    r = _rows(sqlite_db)[0]
    _assert_reset(r, uid=60016)


def test_takeover_then_status_flow_unchanged(sqlite_db):
    """After a takeover, the normal status-update helpers still work."""
    _insert(uid=21628)
    _insert(uid=60016, job_type="enode")
    db_tools.update_job_status(60016, 22368, "RUNNING", "htcondor")
    job_type, status, _, _ = db_tools.get_job_info(60016, 22368, "htcondor")
    assert (job_type, status) == ("enode", "RUNNING")
