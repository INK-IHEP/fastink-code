from pathlib import Path

TEMPLATE = Path(__file__).resolve().parents[1] / "templates/base/config.yml.tpl"


def test_higraf_proxy_port_has_a_base_default():
    """Repository rule: overlays may only override keys the base template declares.

    The check lives here (not in the site overlay repo) so CI actually runs it:
    the deploy job checks out fastink-code only.
    """
    text = TEMPLATE.read_text()

    assert "\n  higraf_proxy_port: 0\n" in text, "computing.higraf_proxy_port needs a base default"
