import pytest
from fastapi import APIRouter, FastAPI
from fastapi.testclient import TestClient

from fastink.common.plugin_interface import PluginManager


def _effective_routes(container):
    return [
        (effective_path, route)
        for route, _, effective_path in PluginManager._collect_effective_routes(container)
    ]


def _route_count(app, path, method):
    return sum(
        method in (route.methods or set())
        for actual_path, route in _effective_routes(app.routes)
        if actual_path == path
    )


def _endpoint(version):
    def handler():
        return {"version": version}
    return handler


def _register(router, path, version):
    router.get(path)(_endpoint(version))


def _build_prefix_pair(form):
    app = FastAPI()
    if form == "mounts":
        v2, v3 = APIRouter(), APIRouter()
        _register(v2, "/service/openclaw/template", 2)
        _register(v3, "/service/openclaw/template", 3)
        suffix = "/service/openclaw/template"
    elif form == "router-prefix":
        v2, v3 = APIRouter(prefix="/nested"), APIRouter(prefix="/nested")
        _register(v2, "/service/access_rootfile", 2)
        _register(v3, "/service/access_rootfile", 3)
        suffix = "/nested/service/access_rootfile"
    else:
        v2_sub, v3_sub = APIRouter(), APIRouter()
        _register(v2_sub, "/y", 2)
        _register(v3_sub, "/y", 3)
        v2, v3 = APIRouter(), APIRouter()
        if form == "combined":
            v2, v3 = APIRouter(prefix="/nested"), APIRouter(prefix="/nested")
            suffix = "/nested/x/y"
        else:
            suffix = "/x/y"
        v2.include_router(v2_sub, prefix="/x")
        v3.include_router(v3_sub, prefix="/x")
    app.include_router(v2, prefix="/api/v2")
    app.include_router(v3, prefix="/api/v3")
    return app, f"/api/v2{suffix}", f"/api/v3{suffix}"


@pytest.mark.parametrize("form", ["mounts", "router-prefix", "nested-include", "combined"])
def test_same_suffix_on_different_prefixes_both_survive(form):
    app, v2_path, v3_path = _build_prefix_pair(form)

    PluginManager.dedup_routes_last_wins(app)

    assert _route_count(app, v2_path, "GET") == 1
    assert _route_count(app, v3_path, "GET") == 1
    client = TestClient(app)
    assert client.get(v2_path).json() == {"version": 2}
    assert client.get(v3_path).json() == {"version": 3}


def test_same_effective_route_still_uses_last_registration():
    app = FastAPI()
    builtin, plugin = APIRouter(), APIRouter()

    @builtin.get("/service/openclaw/template")
    def builtin_template():
        return {"owner": "builtin"}

    @plugin.get("/service/openclaw/template")
    def plugin_template():
        return {"owner": "plugin"}

    app.include_router(builtin, prefix="/api/v2")
    app.include_router(plugin, prefix="/api/v2")
    PluginManager.dedup_routes_last_wins(app)

    assert _route_count(app, "/api/v2/service/openclaw/template", "GET") == 1
    assert TestClient(app).get("/api/v2/service/openclaw/template").json() == {"owner": "plugin"}


def test_unknown_wrapper_prefix_is_skipped_with_warning(caplog):
    class Wrapper:
        def __init__(self, router):
            self.original_router = router

    child = APIRouter()
    _register(child, "/x", 2)

    with caplog.at_level("WARNING"):
        routes = PluginManager._collect_effective_routes([Wrapper(child)])

    assert routes == []
    assert "mount prefix" in caplog.text


def test_real_app_keeps_v2_and_v3_routes():
    from fastink.main import app

    actual = [
        (actual_path, method)
        for actual_path, route in _effective_routes(app.routes)
        for method in (route.methods or set())
    ]
    required = {
        ("/api/v2/service/access_rootfile", "POST"),
        ("/api/v3/service/access_rootfile", "POST"),
        ("/api/v2/service/openclaw/template", "GET"),
        ("/api/v3/service/openclaw/template", "GET"),
        ("/status", "GET"),
        ("/api/v3/status", "GET"),
        ("/api/v2/auth/get_user", "GET"),
        ("/api/v2/admin/get_user", "GET"),
        ("/api/v2/auth/create_user", "POST"),
        ("/api/v2/admin/create_user", "POST"),
    }
    assert len(actual) == len(set(actual))
    for path, method in required:
        assert actual.count((path, method)) == 1, (path, method)
