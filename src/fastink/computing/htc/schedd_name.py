"""Map ``computing.schedd_host`` to the collector's schedd ``Name``.

``htcondor.Collector.locate(DaemonTypes.Schedd, name)`` matches the ClassAd
``Name`` exactly (``scheduler@host`` by default), while operators commonly
configure the bare hostname.  Accepting the bare form when it identifies a
single schedd keeps ``schedd_host: host`` working, and refuses to guess when
two schedds share a host.
"""

from typing import Iterable, Optional


def resolve_schedd_name(names: Iterable[str], configured: str) -> Optional[str]:
    """Return the registered schedd ``Name`` for ``configured``.

    ``None`` means "no match, or ambiguous" -- the caller decides which error
    to raise.  A value containing ``@`` is treated as an exact Name; a bare
    hostname matches ``<local-name>@<host>`` only when exactly one schedd does.
    """
    configured = (configured or "").strip()
    if not configured:
        return None
    known = [str(name) for name in names if name]
    if "@" in configured:
        return configured if configured in known else None
    matches = [
        name for name in known
        if name == configured or name.endswith("@" + configured)
    ]
    return matches[0] if len(matches) == 1 else None


def locate_schedd(coll, htcondor, configured: str):
    """Collector schedd ad for ``configured``, accepting a bare hostname.

    ``locate()`` compares the full ClassAd Name, so a configured hostname is
    resolved through the collector's registered names.  ``htcondor`` is passed
    in to keep this testable without the real bindings.
    """
    try:
        return coll.locate(htcondor.DaemonTypes.Schedd, configured)
    except htcondor.HTCondorLocateError as exc:
        names = [
            str(ad.get("Name", ""))
            for ad in coll.query(htcondor.AdTypes.Schedd, projection=["Name"])
            if ad.get("Name")
        ]
        match = resolve_schedd_name(names, configured)
        if match is None:
            raise htcondor.HTCondorLocateError(
                f"schedd {configured!r} is not registered with the collector; "
                f"registered names: {sorted(names) or '(none)'}. Set "
                "computing.schedd_host to the ClassAd Name printed by "
                "`condor_status -schedd -af Name` (e.g. scheduler@host)."
            ) from exc
        return coll.locate(htcondor.DaemonTypes.Schedd, match)
