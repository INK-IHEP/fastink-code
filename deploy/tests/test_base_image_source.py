import pytest

from lib.base_image_source import (
    IHEP_BASE_IMAGES,
    PUBLIC_BASE_IMAGES,
    enabled_base_services,
    resolve_base_images,
)


def test_enabled_services_respects_features():
    assert enabled_base_services({}) == ["init", "server", "rootbrowse"]
    assert enabled_base_services({"enable_xrootd": "true"}) == [
        "init", "server", "rootbrowse", "xrootd",
    ]
    assert enabled_base_services({"enable_local_htcondor": True}) == [
        "init", "server", "rootbrowse", "htcondor",
    ]


def test_auto_uses_public_when_reachable():
    answers = {"enable_xrootd": "true"}
    images = resolve_base_images(answers, probe=lambda ref: True)
    assert images["xrootd"] == PUBLIC_BASE_IMAGES["xrootd"]
    assert images["server"] == PUBLIC_BASE_IMAGES["server"]


def test_auto_falls_back_to_ihep():
    answers = {"enable_xrootd": "true"}

    def probe(ref):
        return ref in IHEP_BASE_IMAGES.values()

    images = resolve_base_images(answers, probe=probe)
    assert images["xrootd"] == IHEP_BASE_IMAGES["xrootd"]
    assert images["server"] == IHEP_BASE_IMAGES["server"]


def test_forced_modes_do_not_probe():
    def probe(ref):
        raise AssertionError("probe must not be called")

    answers = {"base_image_source": "public", "enable_xrootd": "true"}
    assert resolve_base_images(answers, probe=probe)["xrootd"] == \
        PUBLIC_BASE_IMAGES["xrootd"]
    answers = {"base_image_source": "ihep", "enable_xrootd": "true"}
    assert resolve_base_images(answers, probe=probe)["xrootd"] == \
        IHEP_BASE_IMAGES["xrootd"]


def test_both_sources_unreachable_falls_back_public():
    with pytest.warns(UserWarning, match="falling back"):
        images = resolve_base_images({"enable_xrootd": "true"}, probe=lambda ref: False)
    assert images["xrootd"] == PUBLIC_BASE_IMAGES["xrootd"]


def test_service_filter_only_resolves_requested_services():
    images = resolve_base_images(
        {"enable_xrootd": "true", "enable_local_htcondor": "true"},
        services=["xrootd"],
        probe=lambda ref: True,
    )
    assert set(images) == {"xrootd"}


def test_unknown_mode_raises():
    with pytest.raises(ValueError, match="Unsupported base_image_source"):
        resolve_base_images({"base_image_source": "mirror"})
