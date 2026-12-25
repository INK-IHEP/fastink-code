"""auth.krb5_validate answers must be complete and consistent."""

import pytest


def _answers(**overrides):
    answers = {
        "enable_krb5": True,
        "krb5_validate_service_principal": "xrootd/host.example@REALM",
        "krb5_validate_realm": "REALM",
    }
    answers.update(overrides)
    return answers


def test_valid_settings_return_a_note(cmd_deploy):
    notes = cmd_deploy.validate_krb5_auth_settings(_answers())
    assert any("xrootd/host.example@REALM" in note for note in notes)


def test_empty_values_fail_fast(cmd_deploy):
    with pytest.raises(RuntimeError, match="krb5_validate_service_principal"):
        cmd_deploy.validate_krb5_auth_settings(
            _answers(krb5_validate_service_principal="")
        )
    with pytest.raises(RuntimeError, match="krb5_validate_realm"):
        cmd_deploy.validate_krb5_auth_settings(_answers(krb5_validate_realm=""))


def test_principal_without_realm_is_rejected(cmd_deploy):
    with pytest.raises(RuntimeError, match="exactly one"):
        cmd_deploy.validate_krb5_auth_settings(
            _answers(krb5_validate_service_principal="xrootd/host.example")
        )


def test_principal_without_service_component_is_rejected(cmd_deploy):
    with pytest.raises(RuntimeError, match="non-empty service"):
        cmd_deploy.validate_krb5_auth_settings(
            _answers(krb5_validate_service_principal="@REALM")
        )


def test_realm_mismatch_is_rejected(cmd_deploy):
    with pytest.raises(RuntimeError, match="does not match"):
        cmd_deploy.validate_krb5_auth_settings(_answers(krb5_validate_realm="OTHER"))


def test_krbtgt_principal_is_rejected(cmd_deploy):
    with pytest.raises(RuntimeError, match="krbtgt"):
        cmd_deploy.validate_krb5_auth_settings(
            _answers(krb5_validate_service_principal="krbtgt/REALM@REALM")
        )


def test_multiple_at_separators_are_rejected(cmd_deploy):
    with pytest.raises(RuntimeError, match="exactly one"):
        cmd_deploy.validate_krb5_auth_settings(
            _answers(krb5_validate_service_principal="a@b@REALM")
        )


def test_empty_principal_component_is_rejected(cmd_deploy):
    with pytest.raises(RuntimeError, match="empty components"):
        cmd_deploy.validate_krb5_auth_settings(
            _answers(krb5_validate_service_principal="x/@REALM")
        )


def test_krbtgt_without_slash_is_rejected(cmd_deploy):
    with pytest.raises(RuntimeError, match="krbtgt"):
        cmd_deploy.validate_krb5_auth_settings(
            _answers(krb5_validate_service_principal="krbtgt@REALM")
        )


def test_realm_with_separator_is_rejected(cmd_deploy):
    with pytest.raises(RuntimeError, match="one unescaped component"):
        cmd_deploy.validate_krb5_auth_settings(
            _answers(krb5_validate_realm="REALM/EXTRA")
        )


def test_zero_width_character_is_rejected(cmd_deploy):
    with pytest.raises(RuntimeError, match="control characters"):
        cmd_deploy.validate_krb5_auth_settings(
            _answers(krb5_validate_service_principal="xrootd/host\u200b@REALM")
        )


def test_bom_in_realm_is_rejected(cmd_deploy):
    with pytest.raises(RuntimeError, match="control characters"):
        cmd_deploy.validate_krb5_auth_settings(
            _answers(krb5_validate_realm="\ufeffREALM")
        )
