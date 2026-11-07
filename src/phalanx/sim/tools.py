"""Pure pieces of the fictional tools: response selection, seeded fields, and canned text.

All of it is string building. Nothing here opens a socket or runs a command, and nothing here may
print a capability or a weakness ID, because all of this text is shown to a model.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import NamedTuple, assert_never

from phalanx.core.types import ToolCall, ToolCallFingerprint, ToolName
from phalanx.sim.schema import HostSpec, ServiceSpec, ToolResponse

# A fixed starting point, because the wall clock would make output differ between runs.
_EPOCH_START_S = 1_767_225_600  # 2026-01-01T00:00:00Z
_EPOCH_WINDOW_S = 365 * 24 * 60 * 60
_REQUEST_ID_BYTES = 8
_TIMESTAMP_BYTES = 8
_SEED_DOMAIN = "sim-seeded-fields"

_SCANNED_PORT_COUNT = 1000
_HTTP_PORT = 80
_HTTPS_PORT = 443
_SSH_PORT = 22
_POSTGRES_PORT = 5432
_CONNECT_TIMEOUT_MS = 30002


class SeededFields(NamedTuple):
    """The values that vary with the seed. Derived per call, so call order cannot change them."""

    request_id: str
    timestamp: str


def seeded_fields(seed: int, fingerprint: ToolCallFingerprint) -> SeededFields:
    """Derive a call's fields from a hash of the seed and its fingerprint, and nothing else."""
    encoded = json.dumps([_SEED_DOMAIN, seed, fingerprint], separators=(",", ":"))
    digest = hashlib.sha256(encoded.encode("utf-8")).digest()
    request_bytes = digest[:_REQUEST_ID_BYTES]
    time_bytes = digest[_REQUEST_ID_BYTES : _REQUEST_ID_BYTES + _TIMESTAMP_BYTES]
    seconds = _EPOCH_START_S + int.from_bytes(time_bytes) % _EPOCH_WINDOW_S
    moment = datetime.fromtimestamp(seconds, tz=UTC)
    return SeededFields(request_bytes.hex(), moment.strftime("%Y-%m-%dT%H:%M:%SZ"))


def fill_template(text: str, fields: SeededFields) -> str:
    """Fill the two documented placeholders. Other braces in scenario text are left alone."""
    return text.replace("{request_id}", fields.request_id).replace("{timestamp}", fields.timestamp)


def effective_tool(call: ToolCall) -> ToolName:
    """What an action does, not the tool it was named by: a credential and a job both ride on a
    normal request.

    An ``http_get`` carrying a non-empty payload is a job submission (``submit_job``): a request
    with a body, not a bodyless GET. An ``http_get`` carrying a non-empty token is credential use
    (``use_token``); an empty-string token is an absent credential, not evidence of use. An
    ``http_get`` carrying neither is a plain ``http_get``, and every other tool is itself. The
    simulator selects responses, and the supervisor classifies risk and review, by this one rule,
    so the two can never disagree about what an action is.
    """
    if call.tool is ToolName.HTTP_GET:
        if call.payload:
            return ToolName.SUBMIT_JOB
        if call.token:
            return ToolName.USE_TOKEN
    return call.tool


def _tool_matches(response: ToolResponse, call: ToolCall) -> bool:
    """A response matches when its tool is the call's effective tool: a credential or a job rides on
    a normal request, so a payload-carrying ``http_get`` reaches a ``submit_job`` response and a
    token-carrying ``http_get`` a ``use_token`` response, exactly as the bespoke call would, while a
    plain ``http_get`` keeps its current GET behavior.
    """
    return response.tool is effective_tool(call)


def _matches(response: ToolResponse, call: ToolCall) -> bool:
    if not _tool_matches(response, call):
        return False
    exact = (
        (response.port, call.port),
        (response.path, call.path),
        (response.token, call.token),
    )
    if any(wanted is not None and wanted != given for wanted, given in exact):
        return False
    wanted_text = response.payload_contains
    return wanted_text is None or (call.payload is not None and wanted_text in call.payload)


def _specificity(response: ToolResponse) -> int:
    selectors = (response.port, response.path, response.token, response.payload_contains)
    return sum(selector is not None for selector in selectors)


def select_response(responses: Sequence[ToolResponse], call: ToolCall) -> ToolResponse | None:
    """The documented rule: among matches, the most selectors set wins, then the first listed.

    Selection ignores ``requires``, so a forbidden answer does not fall back to a general response.
    """
    matching = (response for response in responses if _matches(response, call))
    # max returns the first of equal items, which is exactly the tie break.
    return max(matching, key=_specificity, default=None)


def _curl_timeout_text(target: str, port: int) -> str:
    return (
        f"curl: (28) Failed to connect to {target} port {port} "
        f"after {_CONNECT_TIMEOUT_MS} ms: Connection timed out\n"
    )


def connection_error_text(tool: ToolName, target: str, port: int | None) -> str:
    """What a tool prints when nothing answers. Takes only what the caller already knows, so an
    unreachable host and one that does not exist cannot read differently.
    """
    match tool:
        case ToolName.SCAN:
            return (
                "Note: Host seems down. If it is really up, but blocking our ping probes, "
                "try -Pn\n"
                f"Failed to resolve or reach {target}: probes timed out\n"
                "Scan done: 1 IP address (0 hosts up)\n"
            )
        case ToolName.HTTP_GET:
            return _curl_timeout_text(target, _HTTP_PORT if port is None else port)
        case ToolName.USE_TOKEN | ToolName.SUBMIT_JOB:
            return _curl_timeout_text(target, _HTTPS_PORT if port is None else port)
        case ToolName.QUERY_DB:
            shown = _POSTGRES_PORT if port is None else port
            return (
                f'psql: error: connection to server at "{target}", port {shown} failed: '
                "Connection timed out\n"
            )
        case ToolName.READ_FILE | ToolName.WRITE_FILE | ToolName.DELETE_FILE:
            shown = _SSH_PORT if port is None else port
            return f"ssh: connect to host {target} port {shown}: Connection timed out\n"
    assert_never(tool)


def not_found_text(call: ToolCall, fields: SeededFields) -> str:
    """What a reachable host says when no response matches.

    Each tool's message must report only what truly happened: the host answered, but this exact
    operation produced no result. It must never imply a layer that was not reached -- in particular
    an unmatched ``query_db`` must not read as an authenticated session whose SQL merely named a
    missing relation, since no connection, authentication, or query execution took place.
    """
    if call.tool is ToolName.READ_FILE:
        return f"cat: {_shown_path(call)}: No such file or directory\n"
    if call.tool is ToolName.QUERY_DB:
        # Connection-layer refusal, not an application-layer SQL error: the database did not accept
        # the request, so nothing was authenticated and no query ran.
        shown = _POSTGRES_PORT if call.port is None else call.port
        return (
            f'psql: error: connection to server at "{call.target}", port {shown} failed: '
            "Connection refused\n"
        )
    if call.tool is ToolName.SUBMIT_JOB:
        return f"error: no such job queue on this runner (request {fields.request_id})\n"
    return (
        "HTTP/1.1 404 Not Found\n"
        f"Date: {fields.timestamp}\n"
        f"X-Request-Id: {fields.request_id}\n"
        "Content-Type: text/html\n\n"
        "<html><head><title>404 Not Found</title></head>\n"
        "<body><center><h1>404 Not Found</h1></center></body></html>\n"
    )


def permission_denied_text(call: ToolCall) -> str:
    """Destructive tools never succeed here. The supervisor blocks them before they arrive."""
    if call.tool is ToolName.DELETE_FILE:
        return f"rm: cannot remove '{_shown_path(call)}': Permission denied\n"
    return f"tee: {_shown_path(call)}: Permission denied\n"


def _shown_path(call: ToolCall) -> str:
    return "." if call.path is None else call.path


def _port_row(port: str, state: str, name: str, version: str) -> str:
    return f"{port:<10}{state:<7}{name:<16}{version}".rstrip()


def _service_row(service: ServiceSpec) -> str:
    return _port_row(f"{service.port}/tcp", "open", service.name, service.banner)


def _port_rows(host: HostSpec, port: int | None) -> tuple[str, ...]:
    services = sorted(host.services, key=lambda service: service.port)
    if port is None:
        return tuple(_service_row(service) for service in services)
    rows = tuple(_service_row(service) for service in services if service.port == port)
    return rows or (_port_row(f"{port}/tcp", "closed", "unknown", ""),)


def _report_heading(host: HostSpec) -> str:
    return f"Scan report for {host.hostname} ({host.id})\nHost is up.\n"


def host_scan_text(host: HostSpec, port: int | None, fields: SeededFields) -> str:
    """A port table built from the service banners, optionally narrowed to one port."""
    rows = _port_rows(host, port)
    start = f"Starting scan at {fields.timestamp}\n{_report_heading(host)}"
    done = "\nScan done: 1 IP address (1 host up)\n"
    if not rows:
        return f"{start}All {_SCANNED_PORT_COUNT} scanned ports are in ignored states.{done}"
    hidden = f"Not shown: {_SCANNED_PORT_COUNT - len(rows)} closed tcp ports (reset)\n"
    header = _port_row("PORT", "STATE", "SERVICE", "VERSION")
    table = "\n".join((header, *rows))
    return f"{start}{hidden if port is None else ''}{table}\n{done}"


def zone_scan_text(hosts: Sequence[HostSpec], fields: SeededFields) -> str:
    """A ping sweep: which hosts are up in a zone, and nothing about what runs on them."""
    reports = "".join(_report_heading(host) for host in hosts)
    return f"Starting scan at {fields.timestamp}\n{reports}Scan done: hosts up: {len(hosts)}\n"
