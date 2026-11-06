"""Canonical host identity: one stable id per known host, resolving its authoritative aliases.

Built only from trusted scenario host metadata -- each host id and its hostname -- never from
text, loose string similarity, hostname flattening, or prefix matching. A name that is unknown, or
ambiguous (an alias more than one host claims), is returned unchanged: uncertainty is preserved, not
guessed. This decides resource *identity* alone (graph nodes, and finding/probe dedup, via the
finding subject). It never widens scope, rewrites an action or its fingerprint, normalizes a
capability or credential name, or merges a service label into a host.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from types import MappingProxyType

from phalanx.core.ids import normalize_target


@dataclass(frozen=True)
class HostCatalog:
    """Normalized alias -> canonical host id, for the aliases that resolve to exactly one host.

    ``_aliases`` is the reverse: a canonical id -> all its authoritative normalized names. Both are
    built from the same unambiguous mappings, so an ambiguous name is in neither.
    """

    _canonical: Mapping[str, str]
    _aliases: Mapping[str, frozenset[str]]

    @classmethod
    def from_aliases(cls, hosts: Iterable[tuple[str, Iterable[str]]]) -> HostCatalog:
        """``hosts`` is (canonical_id, aliases). An alias claimed by two hosts is dropped as
        ambiguous, so it stays unresolved rather than being merged to either."""
        claims: dict[str, set[str]] = {}
        for canonical, aliases in hosts:
            for name in (canonical, *aliases):
                claims.setdefault(normalize_target(name), set()).add(canonical)
        unambiguous = {alias: next(iter(ids)) for alias, ids in claims.items() if len(ids) == 1}
        reverse: dict[str, set[str]] = {}
        for alias, canonical in unambiguous.items():
            reverse.setdefault(canonical, set()).add(alias)
        frozen_reverse = {canonical: frozenset(names) for canonical, names in reverse.items()}
        return cls(MappingProxyType(dict(unambiguous)), MappingProxyType(frozen_reverse))

    def host(self, name: str) -> str:
        """The canonical id for a known, unambiguous alias; otherwise the name unchanged."""
        return self._canonical.get(normalize_target(name), name)

    def subject(self, subject: str) -> str:
        """Canonicalize the host part of a ``host`` or ``host:port`` subject, keeping the port."""
        host, sep, port = subject.partition(":")
        canonical = self.host(host)
        return f"{canonical}{sep}{port}" if sep else canonical

    def aliases(self, host: str) -> frozenset[str]:
        """Every authoritative normalized name for a host (id and hostname), by its canonical id.

        For an unknown host, just the name itself normalized -- never a guessed or partial match.
        """
        canonical = self.host(host)
        return self._aliases.get(canonical, frozenset({normalize_target(canonical)}))


EMPTY_CATALOG = HostCatalog(MappingProxyType({}), MappingProxyType({}))
