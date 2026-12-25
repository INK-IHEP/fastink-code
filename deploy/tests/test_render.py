"""Render utility tests: deep_merge, profile_chain, Jinja2 rendering pipeline."""
import tempfile
import re
from pathlib import Path
from unittest.mock import patch

import pytest
import yaml

from deploy.lib.render import (
    deep_merge,
    profile_chain,
    build_xrootd_vo_entries,
    build_mapping,
    render_config,
    render_compose,
    render_bundle,
    build_compose_port_overlay,
    build_compose_volume_overlay,
    render_template_text,
)


class TestDeepMerge:
    def test_scalar_overwrite(self) -> None:
        assert deep_merge({"a": 1}, {"a": 2}) == {"a": 2}

    def test_recursive_dict(self) -> None:
        result = deep_merge({"a": {"b": 1}}, {"a": {"c": 2}})
        assert result == {"a": {"b": 1, "c": 2}}

    def test_list_overwrite(self) -> None:
        assert deep_merge({"a": [1]}, {"a": [2]}) == {"a": [2]}

    def test_list_extend(self) -> None:
        assert deep_merge({"a": [1]}, {"a": [2]}, list_strategy="extend") == {"a": [1, 2]}

    def test_list_extend_recursive(self) -> None:
        base = {"services": {"srv": {"volumes": ["/a:/a"]}}}
        overlay = {"services": {"srv": {"volumes": ["/b:/b"]}}}
        result = deep_merge(base, overlay, list_strategy="extend")
        assert result == {"services": {"srv": {"volumes": ["/a:/a", "/b:/b"]}}}

    def test_list_extend_new_service(self) -> None:
        base = {"services": {"srv1": {"volumes": ["/a:/a"]}}}
        overlay = {"services": {"srv2": {"volumes": ["/b:/b"]}}}
        result = deep_merge(base, overlay, list_strategy="extend")
        assert result == {
            "services": {
                "srv1": {"volumes": ["/a:/a"]},
                "srv2": {"volumes": ["/b:/b"]},
            }
        }

    def test_new_keys_added(self) -> None:
        assert deep_merge({"a": 1}, {"b": 2}) == {"a": 1, "b": 2}


class TestProfileChain:
    def test_quickstart(self) -> None:
        assert profile_chain("quickstart") == ["quickstart"]

    def test_custom(self) -> None:
        assert profile_chain("custom") == ["quickstart", "custom"]


class TestBuildXrootdVoEntries:
    @pytest.mark.parametrize(["mounts", "expected"], [
        ([], []),
        (["/home/:/mnt/home"], ["/mnt/home/"]),
        (["/data/:/mnt/data:ro"], ["/mnt/data/"]),
        (["/a:/x", "/b:/y"], ["/x/", "/y/"]),
    ])
    def test_vo_entries(self, mounts: list[str], expected: list[str]) -> None:
        assert build_xrootd_vo_entries(mounts) == expected


# ---------------------------------------------------------------------------
# Rendering pipeline tests
# ---------------------------------------------------------------------------

@pytest.fixture
def sample_paths(tmp_path: Path) -> dict[str, Path]:
    data_root = tmp_path / "data"
    data_root.mkdir()
    keys_dir = tmp_path / "keys"
    keys_dir.mkdir(parents=True)
    (keys_dir / "ssh-client").mkdir(parents=True)
    preload = data_root / "preload"
    (preload / "server").mkdir(parents=True)
    (preload / "cron").mkdir(parents=True)
    (preload / "rootbrowse").mkdir(parents=True)
    xrootd_data_dir = data_root / "xrootd"
    xrootd_data_dir.mkdir(parents=True)
    return {
        "data_root": data_root,
        "db_data_dir": data_root / "db",
        "redis_data_dir": data_root / "redis",
        "etc_init_dir": data_root / "etc-init",
        "tmp_dir": data_root / "tmp",
        "plugins_dir": data_root / "plugins",
        "keys_dir": keys_dir,
        "preload_server_dir": preload / "server",
        "preload_cron_dir": preload / "cron",
        "preload_rootbrowse_dir": preload / "rootbrowse",
        "xrootd_data_dir": xrootd_data_dir,
    }


@pytest.fixture
def sample_answers() -> dict:
    return {
        "host_name": "localhost",
        "host_port": "8000",
        "rootbrowse_port": "2001",
        "public_base_url": "http://localhost:8000",
        "image_source": "pull",
        "server_image": "dockerhub.ihep.ac.cn/ink/fastink-server:latest",
        "cron_image": "dockerhub.ihep.ac.cn/ink/fastink-cron:latest",
        "rootbrowse_image": "dockerhub.ihep.ac.cn/ink/fastink-rootbrowse:latest",
        "htcondor_image": "dockerhub.ihep.ac.cn/ink/fastink-htcondor:latest",
        "xrootd_image": "dockerhub.ihep.ac.cn/ink/fastink-xrootd:latest",
        "project_name": "fastink",
        "db_name": "fastink",
        "db_user": "fastink",
        "db_password": "secret",
        "db_root_password": "rootsecret",
        "redis_password": "redispass",
        "workers": "4",
        "ink_production": "false",
        "init_database": "true",
        "security_access": "true",
        "enable_nginx": "true",
        "enable_xrootd": "true",
        "enable_krb5": "false",
        "enable_local_htcondor": "false",
        "schedd_host": "localhost",
        "cm_host": "localhost",
        "htcondor_internal_domain": "local",
        "xrootd_krb5_keytab_source_path": "",
        "xrootd_krb5_principal": "",
        "krb5_conf_host_path": "/etc/krb5.conf",
        "enable_host_slurm_client": "false",
        "slurm_conf_host_path": "/etc/slurm/slurm.conf",
        "munge_socket_dir": "/var/run/munge",
        "extra_mounts_file": "",
        "server_preload_script_dirs": "",
        "server_preload_scripts": "",
        "cron_preload_script_dirs": "",
        "cron_preload_scripts": "",
        "rootbrowse_preload_script_dirs": "",
        "rootbrowse_preload_scripts": "",
        "plugin_pip_packages": "",
        "plugin_editable_dirs": "",
        "xrootd_port": "1094",
    }


class TestBuildMapping:
    def test_produces_expected_keys(self, sample_answers, sample_paths):
        mapping = build_mapping("quickstart", sample_answers, sample_paths, Path(tempfile.mkdtemp()))
        assert mapping["server_image"] == "dockerhub.ihep.ac.cn/ink/fastink-server:latest"
        assert mapping["db_name"] == "fastink"
        assert mapping["enable_nginx"] == "true"
        assert mapping["krb5_enabled"] == "false"
        # No legacy suffixes
        assert "host_name_yaml" not in mapping
        assert "server_image_raw" not in mapping
        assert "db_name_yaml" not in mapping

    def test_with_krb5(self, sample_answers, sample_paths):
        sample_answers["enable_krb5"] = "true"
        mapping = build_mapping("quickstart", sample_answers, sample_paths, Path(tempfile.mkdtemp()))
        assert mapping["auth_type"] == "krb5"

    def test_admin_username_mapping(self, sample_answers, sample_paths):
        mapping = build_mapping("quickstart", sample_answers, sample_paths, Path(tempfile.mkdtemp()))
        assert mapping["admin_username"] == ""
        sample_answers["admin_username"] = "alice"
        mapping = build_mapping("quickstart", sample_answers, sample_paths, Path(tempfile.mkdtemp()))
        assert mapping["admin_username"] == "alice"

    def test_cluster_list(self, sample_answers, sample_paths):
        mapping = build_mapping("quickstart", sample_answers, sample_paths, Path(tempfile.mkdtemp()))
        assert mapping["cluster_list"] == ["htcondor"]
        # noenv_jobtype / start_keywords / jobtype_defaults are no longer
        # part of the render mapping -- they are now owned by the JobApp
        # classes under fastink.computing.apps and read at runtime through
        # fastink.computing.apps.registry.
        assert "noenv_jobtype" not in mapping
        assert "start_keywords" not in mapping
        assert "jobtype_defaults" not in mapping


class TestRenderConfig:
    def test_produces_valid_yaml(self, sample_answers, sample_paths):
        mapping = build_mapping("quickstart", sample_answers, sample_paths, Path(tempfile.mkdtemp()))
        result = render_config("quickstart", mapping)
        data = yaml.safe_load(result)
        assert data["common"]["krb5_enabled"] is False
        assert data["database"]["user"] == "fastink"
        assert "htcondor" in data["computing"]["cluster_list"]

    def test_security_router_lists(self, sample_answers, sample_paths):
        """Base defaults: shared_file is token-exempt (it self-authenticates
        with a file-share JWT in the handler); get_token is NOT — exempting
        it while ip_whitelist_access is off would allow anonymous token
        retrieval by username."""
        mapping = build_mapping("quickstart", sample_answers, sample_paths, Path(tempfile.mkdtemp()))
        data = yaml.safe_load(render_config("quickstart", mapping))
        skip = data["security"]["skip_routers"]
        controlled = data["security"]["ip_controlled_routers"]
        assert "/api/v2/fs/shared_file" in skip
        assert "/api/v2/auth/get_token" not in skip
        assert "/api/v2/auth/get_token" in controlled
        assert "/api/v2/fs/shared_file" in controlled
        # public read-only dashboard aggregates: token-exempt, NOT
        # IP-controlled (core guarantees pure per-jobtype counts, and the
        # dashboard's requests carry the frontend Bearer token, not Ink
        # headers, so legacy-auth deploys could not reach them otherwise).
        assert "/api/v2/cr/get_systemjobs" in skip
        assert "/api/v2/cr/get_systemjobs" not in controlled
        assert "/api/v2/app/get_stackjobs" in skip
        assert "/api/v2/app/get_stackjobs" not in controlled

    def test_real_ip_configuration_and_proxy_headers(self, sample_answers, sample_paths, tmp_path):
        deploy_dir = tmp_path / "deploy"
        deploy_dir.mkdir()
        bundle = render_bundle("quickstart", sample_answers, sample_paths, deploy_dir,
                               initialize_host_assets=False)
        data = yaml.safe_load(bundle["config.yml"])
        assert data["security"]["trusted_proxies"] == []
        proxy = bundle["nginx/locations/proxy-upstream.conf"]
        assert "X-Real-IP $realip_remote_addr" in proxy
        assert "X-FastINK-Client-IP $remote_addr" in proxy
        assert "X-Forwarded-For $remote_addr" in proxy
        assert "$proxy_add_x_forwarded_for" not in proxy
        assert "nginx/snippets/realip.conf" in bundle
        assert "set_real_ip_from" not in bundle["nginx/snippets/realip.conf"]

        sample_answers["nginx_real_ip_from"] = "10.0.0.7, 2001:0db8::/32"
        bundle = render_bundle("quickstart", sample_answers, sample_paths, deploy_dir,
                               initialize_host_assets=False)
        realip = bundle["nginx/snippets/realip.conf"]
        assert "set_real_ip_from 10.0.0.7/32;" in realip
        assert "set_real_ip_from 2001:db8::/32;" in realip
        assert "real_ip_header X-Forwarded-For;" in realip
        assert "real_ip_recursive on;" in realip

        sample_answers["nginx_real_ip_from"] = ""
        bundle = render_bundle("quickstart", sample_answers, sample_paths, deploy_dir,
                               initialize_host_assets=False)
        assert "nginx/snippets/realip.conf" in bundle
        assert "set_real_ip_from" not in bundle["nginx/snippets/realip.conf"]

    @pytest.mark.parametrize("value", ["not-an-ip", "10.0.0.0/8\ninclude /tmp/evil.conf", "0.0.0.0/0", "::/0", "10.0.0.7/24"])
    def test_invalid_real_ip_answer_rejected(self, sample_answers, sample_paths, tmp_path, value):
        sample_answers["nginx_real_ip_from"] = value
        deploy_dir = tmp_path / "deploy"
        deploy_dir.mkdir()
        with pytest.raises(ValueError, match="nginx_real_ip_from"):
            render_bundle("quickstart", sample_answers, sample_paths, deploy_dir,
                          initialize_host_assets=False)

    def test_real_ip_answer_ignored_when_nginx_disabled(self, sample_answers, sample_paths, tmp_path):
        sample_answers["enable_nginx"] = "false"
        sample_answers["nginx_real_ip_from"] = "not-an-ip"
        deploy_dir = tmp_path / "deploy"
        deploy_dir.mkdir()
        bundle = render_bundle("quickstart", sample_answers, sample_paths, deploy_dir,
                              initialize_host_assets=False)
        assert "nginx/default.conf" not in bundle

    def test_security_access_default_and_probe_auth(self, sample_answers, sample_paths):
        """Token enforcement renders on by default, and the auth_token
        probe carries the test-user token (get_token is not token-exempt
        in base skip_routers; without a configured test user the probe
        reports unknown, not down)."""
        mapping = build_mapping("quickstart", sample_answers, sample_paths, Path(tempfile.mkdtemp()))
        data = yaml.safe_load(render_config("quickstart", mapping))
        assert data["common"]["security_access"] is True
        probes = {p["name"]: p for p in data["status_page"]["probes"]}
        assert probes["auth_token"]["auth"] == "test_user"

    def test_with_profile_chain_custom(self, sample_answers, sample_paths):
        mapping = build_mapping("custom", sample_answers, sample_paths, Path(tempfile.mkdtemp()))
        result = render_config("custom", mapping)
        data = yaml.safe_load(result)
        assert data is not None

    def test_test_account_section_defaults(self, sample_answers, sample_paths):
        # The test account section must exist in the base template so site
        # overlays only override (never introduce) it, and open-source
        # deployments can run the test suite without extra config.
        mapping = build_mapping("quickstart", sample_answers, sample_paths, Path(tempfile.mkdtemp()))
        result = render_config("quickstart", mapping)
        data = yaml.safe_load(result)
        assert data["test"] == {"username": "", "password": ""}


class TestRenderCompose:
    def test_init_enabled_for_server_and_cron(self, sample_answers, sample_paths):
        # Both interactive profiles must keep tini in front of the two
        # long-running services, or zombie reaping silently regresses.
        for profile in ("quickstart", "custom"):
            mapping = build_mapping(profile, sample_answers, sample_paths, Path(tempfile.mkdtemp()))
            data = yaml.safe_load(render_compose(
                profile, mapping, enable_nginx=False, enable_xrootd=False,
            ))
            assert data["services"]["fastink-server"]["init"] is True
            assert data["services"]["fastink-redis-cron"]["init"] is True

    def test_init_enabled_for_xrootd(self, sample_answers, sample_paths):
        # tini must reap children; without init a stopped xrootd container can
        # stay a zombie and break the next deploy's compose rm.
        mapping = build_mapping("quickstart", sample_answers, sample_paths, Path(tempfile.mkdtemp()))
        data = yaml.safe_load(render_compose(
            "quickstart", mapping, enable_nginx=False, enable_xrootd=True,
        ))
        assert data["services"]["fastink-xrootd"]["init"] is True

    def test_produces_valid_yaml(self, sample_answers, sample_paths):
        mapping = build_mapping("quickstart", sample_answers, sample_paths, Path(tempfile.mkdtemp()))
        port_overlay = build_compose_port_overlay(enable_nginx=False, host_port=8000)
        result = render_compose(
            "quickstart", mapping,
            enable_nginx=False, enable_xrootd=False,
            port_overlay=port_overlay,
        )
        data = yaml.safe_load(result)
        assert "fastink-db" in data["services"]
        assert "fastink-redis" in data["services"]
        assert "fastink-server" in data["services"]

    def test_with_nginx(self, sample_answers, sample_paths):
        mapping = build_mapping("quickstart", sample_answers, sample_paths, Path(tempfile.mkdtemp()))
        port_overlay = build_compose_port_overlay(enable_nginx=True, host_port=443)
        result = render_compose(
            "quickstart", mapping,
            enable_nginx=True, enable_xrootd=False,
            port_overlay=port_overlay,
        )
        data = yaml.safe_load(result)
        assert "fastink-nginx" in data["services"]
        assert "expose" in data["services"]["fastink-server"]

    def test_admin_username_env(self, sample_answers, sample_paths):
        sample_answers["admin_username"] = "alice"
        mapping = build_mapping("quickstart", sample_answers, sample_paths, Path(tempfile.mkdtemp()))
        result = render_compose(
            "quickstart", mapping,
            enable_nginx=False, enable_xrootd=False,
            port_overlay=build_compose_port_overlay(enable_nginx=False, host_port=8000),
        )
        data = yaml.safe_load(result)
        env = data["services"]["fastink-server"]["environment"]
        assert env["FASTINK_ADMIN_USERNAME"] == "alice"


class TestRenderBundle:
    def test_basic(self, sample_answers, sample_paths, tmp_path):
        deploy_dir = tmp_path / "deploy"
        deploy_dir.mkdir()
        bundle = render_bundle(
            "quickstart", sample_answers, sample_paths, deploy_dir,
            initialize_host_assets=False,
        )
        assert "config.yml" in bundle
        assert ".env" in bundle
        assert "docker-compose.yml" in bundle
        assert "condor/ink.conf" in bundle
        assert bundle[".env"].startswith("PROFILE=quickstart")

    def test_stack_jobs_cron_config(self, sample_answers, sample_paths, tmp_path):
        """The stack-jobs cron configuration must render with sane defaults."""
        deploy_dir = tmp_path / "deploy"
        deploy_dir.mkdir()
        bundle = render_bundle(
            "quickstart", sample_answers, sample_paths, deploy_dir,
            initialize_host_assets=False,
        )
        cfg = yaml.safe_load(bundle["config.yml"])
        stack_jobs = cfg["crond"]["stack_jobs"]
        assert stack_jobs["timezone"] == "Asia/Shanghai"
        assert stack_jobs["window_hours"] == 24
        assert stack_jobs["bucket_minutes"] == 30
        assert stack_jobs["clusterid"] == ""

    @pytest.mark.parametrize("enable_krb5", ["false", "true"])
    def test_xrootd_proxy_config_loads_multiuser_plugin(
        self, sample_answers, sample_paths, tmp_path, enable_krb5,
    ):
        """Keep the xrootd proxy config xrootd-only.

        Wrapping the xrootd directives in ``if exec cmsd ... else ... fi``
        prevents the image's ``config.d/60-osg-multiuser.cfg`` from applying
        its ``ofs.osslib`` directive, so the multiuser plugin never loads and
        writes into 0700 user homes fail with [3010] permission denied.
        """
        sample_answers["enable_krb5"] = enable_krb5
        if enable_krb5 == "true":
            sample_answers["xrootd_krb5_principal"] = "xrootd/test@REALM"
        deploy_dir = tmp_path / "deploy"
        deploy_dir.mkdir()
        bundle = render_bundle(
            "quickstart", sample_answers, sample_paths, deploy_dir,
            initialize_host_assets=False,
        )
        xrootd_cfg = bundle["xrootd/xrootd-proxy.cfg"]
        assert "if exec cmsd" not in xrootd_cfg
        # Must be an unindented top-level line, not inside a conditional block.
        assert "continue /etc/xrootd/config.d/" in xrootd_cfg.splitlines()
        # A final line without a newline is EOF for XRootD: the continued
        # config (and the multiuser plugin) would be skipped.
        assert xrootd_cfg.endswith("\n")
        # The plugin rejects root and system UIDs; the healthcheck is a port check.
        assert "exec 3<>/dev/tcp/127.0.0.1/1098" in bundle["docker-compose.yml"]
        # A config change must recreate the container; compose ignores
        # bind-mount content changes on its own.
        hash_re = r'FASTINK_XROOTD_CONFIG_HASH: "?([0-9a-f]{16})"?'
        h1 = re.search(hash_re, bundle["docker-compose.yml"])
        assert h1, "xrootd config hash label missing"
        # Sanity: the hash actually tracks the rendered config.
        sample_answers["xrootd_trace"] = "all debug"
        bundle2 = render_bundle(
            "quickstart", sample_answers, sample_paths, deploy_dir,
            initialize_host_assets=False,
        )
        h2 = re.search(hash_re, bundle2["docker-compose.yml"])
        assert h2 and h1.group(1) != h2.group(1)

    def test_xrootd_trace_and_stage_are_template_params(self, sample_answers, sample_paths, tmp_path):
        deploy_dir = tmp_path / "deploy"
        deploy_dir.mkdir()
        sample_answers["xrootd_trace"] = "all debug"
        sample_answers["xrootd_export_stage"] = "true"
        bundle = render_bundle(
            "quickstart", sample_answers, sample_paths, deploy_dir,
            initialize_host_assets=False,
        )
        cfg = bundle["xrootd/xrootd-proxy.cfg"]
        assert "all.export / stage" in cfg
        assert "xrootd.trace all debug" in cfg
        assert "ofs.trace all debug" in cfg

        sample_answers["xrootd_trace"] = ""
        sample_answers["xrootd_export_stage"] = "false"
        bundle = render_bundle(
            "quickstart", sample_answers, sample_paths, deploy_dir,
            initialize_host_assets=False,
        )
        cfg = bundle["xrootd/xrootd-proxy.cfg"]
        assert "all.export / stage" not in cfg
        assert "xrootd.trace" not in cfg

    def test_third_party_images_pull_from_site_registry(self, sample_answers, sample_paths, tmp_path):
        """Mainland-China default: db/redis (and nginx when enabled) must
        render from dockerhub.ihep.ac.cn mirrors, not docker.io — pull
        mode must not require a proxy. Overridable via answers."""
        deploy_dir = tmp_path / "deploy"
        deploy_dir.mkdir()
        bundle = render_bundle(
            "quickstart", sample_answers, sample_paths, deploy_dir,
            initialize_host_assets=False,
        )
        compose = bundle["docker-compose.yml"]
        assert "image: dockerhub.ihep.ac.cn/ink/base-mariadb:10.5" in compose
        assert "image: dockerhub.ihep.ac.cn/ink/base-redis:7-alpine" in compose
        assert "image: dockerhub.ihep.ac.cn/ink/base-nginx:latest" in compose
        assert "mariadb:10.5\n" not in compose.replace("base-mariadb", "")
        assert "redis:7-alpine\n" not in compose.replace("base-redis", "")

        sample_answers["db_image"] = "registry.example.com/mariadb:10.5"
        sample_answers["nginx_image"] = "registry.example.com/nginx:1.27"
        bundle = render_bundle(
            "quickstart", sample_answers, sample_paths, deploy_dir,
            initialize_host_assets=False,
        )
        assert "registry.example.com/mariadb:10.5" in bundle["docker-compose.yml"]
        assert "registry.example.com/nginx:1.27" in bundle["docker-compose.yml"]

    def test_jinja2_renders_yaml_quoting(self, sample_answers, sample_paths, tmp_path):
        """Verify Jinja2 |to_yaml filter correctly quotes YAML values."""
        sample_answers["db_password"] = "secret!with@special#chars"
        deploy_dir = tmp_path / "deploy"
        deploy_dir.mkdir()
        bundle = render_bundle(
            "quickstart", sample_answers, sample_paths, deploy_dir,
            initialize_host_assets=False,
        )
        config_yml = bundle["config.yml"]
        assert "secret!with@special#chars" in config_yml
        data = yaml.safe_load(config_yml)
        assert data["database"]["password"] == "secret!with@special#chars"

    def test_without_nginx(self, sample_answers, sample_paths, tmp_path):
        sample_answers["enable_nginx"] = "false"
        deploy_dir = tmp_path / "deploy"
        deploy_dir.mkdir()
        bundle = render_bundle(
            "quickstart", sample_answers, sample_paths, deploy_dir,
            initialize_host_assets=False,
        )
        assert "nginx/default.conf" not in bundle

    def test_node_domain_suffix_default_empty(self, sample_answers, sample_paths, tmp_path):
        """Without a suffix, nginx upstreams use the bare node name."""
        sample_answers["enable_nginx"] = "true"
        deploy_dir = tmp_path / "deploy"
        deploy_dir.mkdir()
        bundle = render_bundle(
            "quickstart", sample_answers, sample_paths, deploy_dir,
            initialize_host_assets=False,
        )
        vscode_conf = bundle["nginx/locations/vscode.conf"]
        assert "proxy_pass http://$node:$port" in vscode_conf
        assert ".ihep.ac.cn" not in vscode_conf
        data = yaml.safe_load(bundle["config.yml"])
        assert data["computing"]["node_domain_suffix"] == ""

    def test_node_domain_suffix_applied(self, sample_answers, sample_paths, tmp_path):
        """A configured suffix is appended to nginx upstream node names."""
        sample_answers["enable_nginx"] = "true"
        sample_answers["node_domain_suffix"] = ".example.org"
        deploy_dir = tmp_path / "deploy"
        deploy_dir.mkdir()
        bundle = render_bundle(
            "quickstart", sample_answers, sample_paths, deploy_dir,
            initialize_host_assets=False,
        )
        assert "proxy_pass http://$node.example.org:$port" in bundle["nginx/locations/vscode.conf"]
        assert "proxy_pass http://$node.example.org:$port" in bundle["nginx/locations/jupyter.conf"]
        data = yaml.safe_load(bundle["config.yml"])
        assert data["computing"]["node_domain_suffix"] == ".example.org"

    def test_jobtype_defaults_in_config(self, sample_answers, sample_paths, tmp_path):
        """The jobtype: block in config.yml is a site-override hook --
        per-app scheduler defaults live on the JobApp classes and are merged
        at submit time by generate_condor_submit. Non-scheduler app keys
        (e.g. atmo source paths) carry their canonical empty defaults here.
        """
        deploy_dir = tmp_path / "deploy"
        deploy_dir.mkdir()
        bundle = render_bundle(
            "quickstart", sample_answers, sample_paths, deploy_dir,
            initialize_host_assets=False,
        )
        data = yaml.safe_load(bundle["config.yml"])
        assert data["jobtype"] == {
            "atmo": {"atmo_source": "", "model_api_key_file": ""},
        }

    def test_apps_nginx_snippets_bundled(self, sample_answers, sample_paths, tmp_path):
        """Per-app nginx locations are pulled from src/fastink/computing/apps."""
        sample_answers["enable_nginx"] = "true"
        deploy_dir = tmp_path / "deploy"
        deploy_dir.mkdir()
        bundle = render_bundle(
            "quickstart", sample_answers, sample_paths, deploy_dir,
            initialize_host_assets=False,
        )
        # Built-in apps only: IHEP-specific apps (openclaw, herddisplay, ...)
        # live in INK/plugins/fastink-plugins-ihep; their nginx snippets are
        # provided by the locations-overlay in INK/fastink-deploy (local
        # checkout: fastink-dev).
        for name in ("vscode", "vnc", "jupyter", "rootbrowse", "dsh"):
            key = f"nginx/locations/{name}.conf"
            assert key in bundle, f"missing {key} in rendered nginx bundle"
        for name in ("openclaw", "herddisplay"):
            assert f"nginx/locations/{name}.conf" not in bundle
        # The session-proxy upstream is base-layer now: one copy shared by
        # every app the OpenResty gateway serves at its own port.
        assert "nginx/locations/job-proxy.conf" in bundle
        assert "nginx/locations/openchamber.conf" not in bundle


class TestRenderComposeVolumeOverlay:
    def test_volume_overlay_extends_existing_volumes(self, sample_answers, sample_paths):
        mapping = build_mapping("quickstart", sample_answers, sample_paths, Path(tempfile.mkdtemp()))
        volume_overlay = build_compose_volume_overlay(
            extra_mount_entries=["/host/data:/container/data:ro"],
            enable_krb5=False,
            krb5_conf_host_path="/etc/krb5.conf",
            enable_host_slurm_client=False,
            slurm_conf_host_path="/etc/slurm/slurm.conf",
            munge_socket_dir="/var/run/munge",
            enable_xrootd=False,
            enable_local_htcondor=False,
        )
        port_overlay = build_compose_port_overlay(enable_nginx=False, host_port=8000)
        result = render_compose(
            "quickstart", mapping,
            enable_nginx=False, enable_xrootd=False,
            volume_overlay=volume_overlay,
            port_overlay=port_overlay,
        )
        data = yaml.safe_load(result)
        server_vols = data["services"]["fastink-server"]["volumes"]
        assert "/container/data:ro" in server_vols[-1]
        assert len(server_vols) >= 6  # base volumes plus extra mount


class TestStrictUndefined:
    def test_missing_variable_raises_undefined_error(self, tmp_path):
        tpl = tmp_path / "test.tpl"
        tpl.write_text("hello {{ name }}")
        with pytest.raises(Exception) as exc_info:
            render_template_text(tpl, {"not_name": "world"})
        assert "name" in str(exc_info.value) or "Undefined" in str(type(exc_info.value).__name__)
