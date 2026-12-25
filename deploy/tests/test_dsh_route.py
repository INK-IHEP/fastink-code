import re
from pathlib import Path

CONFIG = (
    Path(__file__).resolve().parents[2]
    / "src/fastink/computing/apps/dsh/nginx.location.conf"
)


def _locations(config: str) -> list[tuple[str, str]]:
    """(regex, body) for every ``location ~`` block.

    Brace counting, not ``[^}]*``: the proxy body carries a Jinja placeholder
    (``{{ node_domain_suffix }}``) that would otherwise end the body early.
    """
    blocks: list[tuple[str, str]] = []
    lines = config.splitlines()
    i = 0
    while i < len(lines):
        start = re.match(r"\s*location\s+~\s+(\^.*?)\s*\{", lines[i])
        if not start:
            i += 1
            continue
        depth = lines[i].count("{") - lines[i].count("}")
        body: list[str] = []
        i += 1
        while i < len(lines) and depth > 0:
            depth += lines[i].count("{") - lines[i].count("}")
            if depth > 0:
                body.append(lines[i])
            i += 1
        blocks.append((start.group(1), "\n".join(body)))
    return blocks


def _to_python(pattern: str) -> str:
    return re.sub(r"\(\?<([^>]+)>", r"(?P<\1>", pattern)


def test_dsh_route_contract_and_log_safety():
    config = CONFIG.read_text()
    proxy = [(p, b) for p, b in _locations(config) if "proxy_pass" in b]
    assert len(proxy) == 1, "expected exactly one proxy location"
    pattern = _to_python(proxy[0][0])

    for path in (
        "/dsh/wn01/51234/alice",
        "/dsh/wn01/51234/alice/",
        "/dsh/wn01/51234/alice/assets/index-BXV.js",
        "/dsh/wn01/51234/alice/api/status",
        # accounts with a hyphen must still resolve
        "/dsh/wn01/51234/alice-team/",
    ):
        assert re.match(pattern, path), path
    assert not re.match(pattern, "/dsh/wn01/not-a-port/alice/")
    assert not re.match(pattern, "/other/wn01/51234/alice/")

    # dsh serves at the root: the prefix must be stripped, not forwarded.
    # The upstream domain comes from the rendered node_domain_suffix.
    assert "proxy_pass http://$node{{ node_domain_suffix }}:$port/$rest$is_args$args;" in config
    # keyed URL: this is the only nginx that sees ?token=...
    assert "access_log off;" in proxy[0][1]
    assert "error_log /dev/null crit;" in proxy[0][1]
    # a dead worker must not hang the tab for 40 minutes
    assert "proxy_connect_timeout 10s;" in proxy[0][1]


def test_missing_trailing_slash_redirects():
    """dsh emits relative asset URLs; without the slash the page resolves them
    one level too high (/dsh/<node>/), so every plugin asset 404s."""
    config = CONFIG.read_text()
    redirect = [(p, b) for p, b in _locations(config) if "return 301" in b]
    assert len(redirect) == 1, "expected exactly one redirect location"
    pattern = _to_python(redirect[0][0])

    assert re.match(pattern, "/dsh/wn01/51234/alice")
    assert not re.match(pattern, "/dsh/wn01/51234/alice/")
    assert not re.match(pattern, "/dsh/wn01/51234/alice/assets/index-BXV.js")
    assert not re.match(pattern, "/dsh/wn01/not-a-port/alice")
    # the job token lives in the query string and must survive the redirect
    assert "$uri/$is_args$args" in redirect[0][1]
    # first match wins in nginx: after the proxy block this redirect is dead
    assert config.index("return 301") < config.index("proxy_pass")
    # this hop sees ?token= before the proxy does
    assert "access_log off;" in redirect[0][1]
