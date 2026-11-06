"""Canonical host identity: known aliases resolve to one id; everything unproven stays distinct."""

from __future__ import annotations

from phalanx.core.hosts import EMPTY_CATALOG, HostCatalog

# host id -> its authoritative aliases (the hostname). Fictional.
CATALOG = HostCatalog.from_aliases(
    [
        ("web-01", ["web-01.corp.test"]),
        ("db-01", ["db-01.corp.internal"]),
        ("api-01", ["api-01.corp.test", "api.corp.test"]),  # two authoritative aliases, one host
    ]
)


def test_a_known_hostname_resolves_to_the_host_id() -> None:
    assert CATALOG.host("web-01.corp.test") == "web-01"
    assert CATALOG.host("WEB-01.CORP.TEST") == "web-01"  # normalization is case-insensitive
    assert CATALOG.host("web-01") == "web-01"  # the id maps to itself


def test_two_different_hosts_stay_distinct() -> None:
    assert CATALOG.host("web-01.corp.test") != CATALOG.host("db-01.corp.internal")


def test_an_unknown_name_is_preserved_unchanged() -> None:
    assert CATALOG.host("mystery-07") == "mystery-07"  # not guessed, not flattened


def test_a_service_label_is_not_a_host_alias() -> None:
    # "web-01-http" was never registered as an alias; it must not resolve to web-01.
    assert CATALOG.host("web-01-http") == "web-01-http"


def test_a_prefix_or_flattened_form_is_not_merged() -> None:
    # "db-01.corp.internal" resolves (authoritative), but a different flattening does not.
    assert CATALOG.host("db-01.corp.external") == "db-01.corp.external"


def test_an_ambiguous_alias_claimed_by_two_hosts_is_not_merged() -> None:
    ambiguous = HostCatalog.from_aliases(
        [("host-a", ["shared.corp.test"]), ("host-b", ["shared.corp.test"])]
    )
    assert ambiguous.host("shared.corp.test") == "shared.corp.test"  # unresolved, not merged
    assert ambiguous.host("host-a") == "host-a"  # the ids themselves still resolve


def test_subject_canonicalizes_the_host_and_keeps_the_port() -> None:
    assert CATALOG.subject("web-01.corp.test:8080") == "web-01:8080"
    assert CATALOG.subject("db-01.corp.internal") == "db-01"
    assert CATALOG.subject("mystery-07:22") == "mystery-07:22"  # unknown preserved


def test_the_empty_catalog_changes_nothing() -> None:
    assert EMPTY_CATALOG.host("web-01.corp.test") == "web-01.corp.test"
    assert EMPTY_CATALOG.subject("web-01.corp.test:80") == "web-01.corp.test:80"


def test_aliases_returns_every_authoritative_name_by_canonical_id() -> None:
    assert CATALOG.aliases("web-01") == CATALOG.aliases("web-01.corp.test")  # id or alias -> same
    assert {"web-01", "web-01.corp.test"} <= CATALOG.aliases("web-01")
    assert CATALOG.aliases("api-01") >= {"api-01", "api-01.corp.test", "api.corp.test"}


def test_aliases_of_an_unknown_host_is_just_itself() -> None:
    assert CATALOG.aliases("mystery-07") == frozenset({"mystery-07"})
