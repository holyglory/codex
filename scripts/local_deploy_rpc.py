#!/usr/bin/env python3
"""Verify the actual selected Unix endpoint without retaining RPC content."""

import base64
import hashlib
import json
import os
from pathlib import Path
import re
import socket
import struct
import sys
import time

from local_deploy_owner import connected_peer, save

HEADLINE_READY_TIMEOUT = 15
ACCOUNT_POOL_KEY = "account_routing.max_accounts"
DEFAULT_ACCOUNT_ROUTING_USAGE_THRESHOLD_PERCENT = 90


class RpcError(RuntimeError):
    def __init__(self, method, error):
        self.code = error.get("code")
        self.data = error.get("data")
        super().__init__(f"rpc-{method}-error-{self.code}")


def integer(value, signed=False):
    minimum, maximum = (-(2**63), 2**63 - 1) if signed else (0, 2**64 - 1)
    return type(value) is int and minimum <= value <= maximum


def measurement(value):
    return (
        isinstance(value, dict)
        and integer(value.get("measured"))
        and integer(value.get("unknown"))
        and "exact" in value
        and (
            value["exact"] is None
            or integer(value["exact"])
            and value["exact"] == value["measured"]
            and value["unknown"] == 0
        )
    )


def headline_ready(rpc):
    deadline = time.monotonic() + HEADLINE_READY_TIMEOUT
    while True:
        try:
            return rpc.call("localUsage/summary", {"contractVersion": 1})
        except RpcError as error:
            if (
                error.code != -32603
                or not isinstance(error.data, dict)
                or error.data.get("source") != "usage-v2"
                or error.data.get("reason") != "token_headline_pending"
                or error.data.get("retryable") is not True
            ):
                raise
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise RuntimeError("usage-v2-token-headline-not-ready") from None
            time.sleep(min(0.1, remaining))


def valid_headline(summary):
    if not isinstance(summary, dict):
        return False
    report = summary.get("report", {})
    snapshot = summary.get("snapshot", {})
    native = summary.get("summary", {})
    if not all(isinstance(value, dict) for value in (report, snapshot, native)):
        return False
    coverage = report.get("coverage", {})
    details = coverage.get("details", {}) if isinstance(coverage, dict) else {}
    if (
        not isinstance(coverage, dict)
        or not isinstance(details, dict)
        or summary.get("contractVersion") != 1
        or type(summary["contractVersion"]) is not int
        or summary.get("source") != "usage-v2"
        or report.get("schemaVersion") != 1
        or type(report["schemaVersion"]) is not int
        or report.get("kind") != "usageSummary"
        or report.get("databaseSchemaVersion") != 3
        or type(report["databaseSchemaVersion"]) is not int
        or report.get("projection") != "token_headline"
        or native.get("projection") != "token_headline"
        or report.get("scope") != {"type": "all", "id": None}
        or "timeRange" not in report
        or report["timeRange"] is not None
        or "counts" not in report
        or report["counts"] is not None
        or "counts" not in native
        or native["counts"] is not None
        or any(
            coverage.get(key) != "deferred"
            for key in (
                "counts",
                "cost",
                "timing",
                "lifecycle",
                "contextSize",
                "workBindings",
                "activity",
            )
        )
        or details.get("basis") != "published_snapshot"
        or details.get("exactAtPublishedWatermark") is not True
        or any(
            not integer(details.get(key))
            for key in (
                "tokenObservations",
                "providerTotalUnknowns",
                "cacheWriteUnknowns",
                "missingTokenObservations",
                "latestJournalWatermark",
                "retiredObservations",
                "unappliedRetentionRecords",
                "unappliedRetentionCorrections",
            )
        )
        or details.get("sourceFreshness") not in {"unknown", "fresh", "stale"}
        or not isinstance(details.get("sourceSnapshotId"), str)
        or not 1 <= len(details["sourceSnapshotId"]) <= 128
        or re.fullmatch(r"[A-Za-z0-9_.:-]+", details["sourceSnapshotId"]) is None
        or not integer(native.get("tokenObservations"))
        or native["tokenObservations"] != details["tokenObservations"]
        or any(
            key not in summary or summary[key] is not None
            for key in (
                "review",
                "observations",
                "operations",
                "nextRecordsCursor",
                "nextOperationsCursor",
                "contextSize",
                "costProvenance",
                "lifecycle",
                "timing",
            )
        )
        or summary.get("workContexts") != []
        or summary.get("operationBindings") != []
        or any(
            key not in report or report[key] is not None
            for key in (
                "cost",
                "timing",
                "lifecycle",
                "contextSize",
                "workBindings",
                "providerTokensByActivity",
            )
        )
        or any(
            not integer(snapshot.get(key))
            for key in (
                "generation",
                "watermark",
                "journalWatermark",
                "generatedAt",
                "watermarkAtMs",
                "updatedAtMs",
                "pendingEntries",
                "pendingCorrections",
            )
        )
        or not integer(summary.get("generatedAt"))
        or snapshot["generatedAt"] > summary["generatedAt"]
        or snapshot["watermark"] != snapshot["journalWatermark"]
        or details["latestJournalWatermark"]
        != snapshot["watermark"] + snapshot["pendingEntries"]
        or snapshot.get("freshness") not in {"unknown", "fresh", "stale"}
        or not isinstance(snapshot.get("sourceWatermark"), str)
        or not 1 <= len(snapshot["sourceWatermark"]) <= 256
        or re.fullmatch(
            r"usage-v2:headline:[A-Za-z0-9_.:-]+:g\d+:w\d+", snapshot["sourceWatermark"]
        )
        is None
        or not snapshot["sourceWatermark"].endswith(
            f":g{snapshot['generation']}:w{snapshot['watermark']}"
        )
        or not snapshot["sourceWatermark"].startswith(
            f"usage-v2:headline:{details['sourceSnapshotId']}-"
        )
    ):
        return False
    observations = native["tokenObservations"]
    state = (
        "partial"
        if details["providerTotalUnknowns"] or details["missingTokenObservations"]
        else "complete"
        if observations
        else "unobserved"
    )
    if (
        coverage.get("state") != state
        or coverage.get("hasGaps") is not (state != "complete")
        or coverage.get("providerTotals")
        != ("partial" if details["providerTotalUnknowns"] else "recorded")
    ):
        return False
    categories = [
        (
            "total_tokens",
            "providerTotalTokens",
            False,
            details["providerTotalUnknowns"],
        ),
        ("input_tokens", "inputTokens", True, 0),
        ("input_tokens_details.cached_tokens", "cachedInputTokens", True, 0),
        ("output_tokens", "outputTokens", True, 0),
        ("output_tokens_details.reasoning_tokens", "reasoningOutputTokens", True, 0),
        (
            "cache_write_input_tokens",
            "cacheWriteInputTokens",
            False,
            details["cacheWriteUnknowns"],
        ),
    ]
    rows = report.get("providerTokens")
    if not isinstance(rows, list) or len(rows) != len(categories):
        return False
    for row, (category, key, signed, unknown) in zip(rows, categories):
        if (
            not isinstance(row, dict)
            or row.get("category") != category
            or row.get("measurementProvenance") != "provider_reported"
            or row.get("repositoryBucket") != "all"
            or not integer(row.get("measuredTokens"), signed=signed)
            or not integer(row.get("observationCount"))
            or row["observationCount"] != observations
            or not integer(row.get("unknownObservations"))
            or row["unknownObservations"] != unknown
            or unknown > observations
            or "exactTokens" not in row
            or row["exactTokens"] is not None
            and not integer(row["exactTokens"], signed=signed)
            or row["exactTokens"]
            != (row["measuredTokens"] if observations and unknown == 0 else None)
            or key not in native
            or native[key] is not None
            and not integer(native[key], signed=signed)
            or native[key]
            != (
                row["measuredTokens"]
                if signed or observations and unknown == 0
                else None
            )
        ):
            return False
    return True


def valid_cost(cost, model_requests=None, source=False):
    if (
        not isinstance(cost, dict)
        or cost.get("status") not in {"complete", "partial", "unavailable"}
        or cost.get("basis") != "api_equivalent"
        or cost.get("currency") != "USD"
        or any(
            key not in cost or cost[key] is not None and not integer(cost[key])
            for key in (
                "model_requests",
                "priced_requests",
                "unknown_requests",
                "priced_observations",
                "unknown_observations",
            )
        )
        or source
        and (
            cost["model_requests"] != model_requests
            or any(
                not integer(cost[key])
                for key in ("priced_observations", "unknown_observations")
            )
        )
        or "estimated_usd_micros" not in cost
        or cost["estimated_usd_micros"] is not None
        and not integer(cost["estimated_usd_micros"])
        or any(
            cost.get(key) is not None and not integer(cost[key], signed=True)
            for key in (
                "input_tokens",
                "cached_input_tokens",
                "uncached_input_tokens",
                "output_tokens",
                "reasoning_tokens",
            )
        )
        or not isinstance(cost.get("unavailable_reasons"), dict)
        or any(not integer(count) for count in cost["unavailable_reasons"].values())
    ):
        return False
    if source and bool(cost["priced_observations"]) != (
        cost["estimated_usd_micros"] is not None
    ):
        return False
    return cost["estimated_usd_micros"] is None or cost.get(
        "priced_observations", 0
    ) not in (None, 0)


def report_results(output):
    """Inspect bounded tool output in memory; retain only report-shape evidence."""
    found = set()
    pending = [(output, 0)]
    decoder = json.JSONDecoder()
    while pending:
        value, depth = pending.pop()
        if depth > 12:
            continue
        if isinstance(value, str):
            # Code-mode text includes a completion prefix before JSON output.
            for line in value.splitlines():
                start = line.find("{")
                if start >= 0:
                    try:
                        parsed, _ = decoder.raw_decode(line[start:])
                    except ValueError:
                        continue
                    pending.append((parsed, depth + 1))
        elif isinstance(value, list):
            pending.extend((item, depth + 1) for item in value)
        elif isinstance(value, dict):
            if value.get("isError") is True:
                continue
            if (
                type(value.get("generation")) is int
                and isinstance(value.get("accounts"), list)
                and type(value.get("autoSelectionEnabled")) is bool
                and isinstance(value.get("priorityOrder"), str)
            ):
                found.add("account_management")
            if (
                value.get("schemaVersion") == 1
                and value.get("kind") == "usageSummary"
                and type(value.get("snapshotGeneration")) is int
                and type(value.get("pendingCorrections")) is int
                and value.get("freshness") in {"unknown", "fresh", "stale"}
                and "watermarkAtMs" in value
                and isinstance(value.get("counts"), dict)
            ):
                found.add("usage_stats")
            pending.extend((item, depth + 1) for item in value.values())
    return found


class Rpc:
    def __init__(self, endpoint, expected_peer=None):
        self.connection = socket.socket(socket.AF_UNIX)
        self.connection.settimeout(30)
        try:
            self.connection.connect(str(endpoint))
            if (
                expected_peer is not None
                and connected_peer(self.connection) != expected_peer
            ):
                raise RuntimeError("rpc-endpoint-identity-mismatch")
        except Exception:
            self.connection.close()
            raise
        self.buffer = b""
        key = base64.b64encode(os.urandom(16)).decode()
        self.connection.sendall(
            (
                "GET / HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\n"
                "Connection: Upgrade\r\nSec-WebSocket-Version: 13\r\n"
                f"Sec-WebSocket-Key: {key}\r\n\r\n"
            ).encode()
        )
        while b"\r\n\r\n" not in self.buffer:
            chunk = self.connection.recv(4096)
            if not chunk:
                raise RuntimeError("websocket-handshake-eof")
            self.buffer += chunk
            if len(self.buffer) > 8192:
                raise RuntimeError("websocket-header-too-large")
        header, self.buffer = self.buffer.split(b"\r\n\r\n", 1)
        accept = base64.b64encode(
            hashlib.sha1(
                (key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode()
            ).digest()
        )
        if (
            not header.startswith(b"HTTP/1.1 101 ")
            or accept.lower() not in header.lower()
        ):
            raise RuntimeError("websocket-upgrade-failed")
        self.sequence = 0
        self.calls = {}
        self.arguments = {}
        self.outputs = {}
        self.marker = False
        self.marker_count = 0
        self.completed = None

    def read(self, length):
        while len(self.buffer) < length:
            chunk = self.connection.recv(max(4096, length - len(self.buffer)))
            if not chunk:
                raise RuntimeError("websocket-closed")
            self.buffer += chunk
        result, self.buffer = self.buffer[:length], self.buffer[length:]
        return result

    def send(self, value, opcode=1):
        payload = json.dumps(value).encode() if opcode == 1 else value
        length = len(payload)
        marker = (
            bytes([length]) if length < 126 else b"\x7e" + struct.pack("!H", length)
        )
        mask = os.urandom(4)
        self.connection.sendall(
            bytes([0x80 | opcode, marker[0] | 0x80])
            + marker[1:]
            + mask
            + bytes(byte ^ mask[index % 4] for index, byte in enumerate(payload))
        )

    def receive(self):
        parts = []
        while True:
            first, second = self.read(2)
            length = second & 127
            if length == 126:
                length = struct.unpack("!H", self.read(2))[0]
            elif length == 127:
                length = struct.unpack("!Q", self.read(8))[0]
            if second & 128 or length > 1_048_576:
                raise RuntimeError("unexpected-websocket-frame")
            payload = self.read(length)
            opcode = first & 15
            if opcode == 8:
                raise RuntimeError("websocket-close-frame")
            if opcode == 9:
                self.send(payload, opcode=10)
                continue
            if opcode == 10:
                continue
            if opcode not in (0, 1):
                raise RuntimeError("unexpected-websocket-opcode")
            parts.append(payload)
            if sum(map(len, parts)) > 1_048_576:
                raise RuntimeError("rpc-message-too-large")
            if first & 128:
                value = json.loads(b"".join(parts))
                if "LOCAL_DEPLOY_VERIFIED" in json.dumps(value, separators=(",", ":")):
                    self.marker = True
                    self.marker_count += 1
                if value.get("method") == "rawResponseItem/completed":
                    item = value.get("params", {}).get("item", {})
                    if item.get("type") in ("function_call", "custom_tool_call"):
                        call_id = item.get("call_id") or item.get("id")
                        self.calls[call_id] = item.get("name")
                        self.arguments[call_id] = item.get("arguments")
                    elif item.get("type") in (
                        "function_call_output",
                        "custom_tool_call_output",
                    ):
                        call_id = item.get("call_id") or item.get("id")
                        output = item.get("output")
                        self.outputs[call_id] = {
                            "name": self.calls.get(call_id),
                            "raw": output,
                            "reports": report_results(output),
                        }
                if value.get("method") == "turn/completed":
                    self.completed = value["params"]["turn"]["status"]
                return value

    def call(self, method, params):
        self.sequence += 1
        request_id = self.sequence
        self.send({"id": request_id, "method": method, "params": params})
        while True:
            value = self.receive()
            if value.get("id") == request_id:
                if "error" in value:
                    raise RpcError(method, value["error"])
                return value["result"]


def account_pool_size(config):
    routing = config.get("account_routing")
    return routing.get("max_accounts") if isinstance(routing, dict) else None


def account_pool_layers(response):
    layers = response.get("layers")
    if not isinstance(layers, list):
        raise RuntimeError("account-routing-config-layers-unavailable")
    return [layer for layer in layers if layer.get("disabledReason") is None]


def account_pool_user_layer(layers, user_file):
    for layer in layers:
        name = layer["name"]
        if name["type"] == "user":
            if (
                name.get("profile") is not None
                or Path(name["file"]).resolve() != user_file.resolve()
            ):
                raise RuntimeError("account-routing-user-config-path-mismatch")
            return layer
    return None


def effective_account_pool_size(layers):
    # Config layers arrive highest precedence first. An older daemon can report
    # the merged TOML layers even when its typed config omits the new key.
    for layer in layers:
        config = layer["config"]
        if "account_routing" not in config:
            continue
        routing = config["account_routing"]
        if not isinstance(routing, dict):
            return None
        if "max_accounts" in routing:
            return routing["max_accounts"]
    return None


def initialize_routing_rpc(rpc, home, client, version=None):
    info = rpc.call(
        "initialize",
        {
            "clientInfo": {"name": client, "version": "1"},
            "capabilities": {"experimentalApi": True},
        },
    )
    rpc.send({"method": "initialized", "params": {}})
    if Path(info["codexHome"]).resolve() != home.resolve() or (
        version is not None and version not in info["userAgent"]
    ):
        raise RuntimeError("account-routing-rpc-identity-mismatch")


def account_health_settings(rpc):
    """Only these settings affect diagnostics and overload penalties."""
    config = rpc.call("config/read", {"includeLayers": False})["config"]
    routing = config.get("account_routing") or {}
    if not isinstance(routing, dict):
        raise RuntimeError("invalid-account-routing-settings")
    settings = {}
    for key, default in (
        ("wav_diagnostic", True),
        ("overload_retry_threshold_seconds", 100),
        ("overload_penalty_seconds", 3600),
    ):
        value = routing.get(key)
        if value is None:
            value = default
        if type(value) is not type(default) or (
            type(value) is int and value < int(key == "overload_penalty_seconds")
        ):
            raise RuntimeError("invalid-account-routing-setting")
        settings[key] = value
    return settings


def read_account_health_settings(endpoint, home, expected_peer, version=None):
    rpc = Rpc(endpoint, expected_peer=expected_peer)
    try:
        initialize_routing_rpc(rpc, home, "local_routing_verification", version)
        return account_health_settings(rpc)
    finally:
        rpc.connection.close()


def planned_account_pool(endpoint, home, expected_peer):
    """Pin the operator's saved and effective pool size without changing settings."""
    rpc = Rpc(endpoint, expected_peer=expected_peer)
    try:
        initialize_routing_rpc(rpc, home, "local_deploy_owner")
        response = rpc.call("config/read", {"includeLayers": True})
        layers = account_pool_layers(response)
        user = account_pool_user_layer(layers, home / "config.toml")
        saved = account_pool_size(user["config"]) if user else None
        effective = account_pool_size(response["config"])
        if effective is None:
            effective = effective_account_pool_size(layers)
        if (
            not integer(saved)
            or not saved
            or not integer(effective)
            or saved != effective
        ):
            raise RuntimeError("account-routing-config-readback-mismatch")
        return saved
    finally:
        rpc.connection.close()


def configure_account_routing(endpoint, home, expected_peer, max_accounts):
    if not integer(max_accounts) or max_accounts == 0:
        raise RuntimeError("account-routing-plan-limit-invalid")
    user_file = home / "config.toml"
    rpc = Rpc(endpoint, expected_peer=expected_peer)
    try:
        initialize_routing_rpc(rpc, home, "local_deploy_owner")
        for attempt in range(3):
            response = rpc.call("config/read", {"includeLayers": True})
            layers = account_pool_layers(response)
            user_layer = account_pool_user_layer(layers, user_file)
            if user_layer and account_pool_size(user_layer["config"]) == max_accounts:
                break
            params = {
                "keyPath": ACCOUNT_POOL_KEY,
                "value": max_accounts,
                "mergeStrategy": "replace",
                "filePath": str(user_file),
            }
            if user_layer is not None:
                version = user_layer.get("version")
                if not isinstance(version, str) or not version:
                    raise RuntimeError(
                        "account-routing-user-config-version-unavailable"
                    )
                params["expectedVersion"] = version
            try:
                result = rpc.call("config/value/write", params)
            except RpcError as error:
                if (
                    attempt < 2
                    and isinstance(error.data, dict)
                    and error.data.get("config_write_error_code")
                    == "configVersionConflict"
                ):
                    continue
                raise
            if (
                result["status"] != "ok"
                or Path(result["filePath"]).resolve() != user_file.resolve()
            ):
                raise RuntimeError("account-routing-config-write-not-effective")
            response = rpc.call("config/read", {"includeLayers": True})
            layers = account_pool_layers(response)
            user_layer = account_pool_user_layer(layers, user_file)
            break
        saved = account_pool_size(user_layer["config"]) if user_layer else None
        effective = account_pool_size(response["config"])
        if effective is None:
            effective = effective_account_pool_size(layers)
        if any(
            type(value) is not int or value != max_accounts
            for value in (saved, effective)
        ):
            raise RuntimeError("account-routing-config-readback-mismatch")
    finally:
        rpc.connection.close()


def verify_account_routing(rpc, max_accounts, *, usage_threshold_percent=None):
    config = rpc.call("config/read", {"includeLayers": False})["config"]
    effective = account_pool_size(config)
    if type(effective) is not int or effective != max_accounts:
        raise RuntimeError("serving-account-routing-limit-mismatch")
    if usage_threshold_percent is not None:
        threshold = config["account_routing"].get("usage_threshold_percent")
        if threshold is None:
            # config/read returns merged TOML. The runtime applies this
            # default when the optional setting is absent.
            threshold = DEFAULT_ACCOUNT_ROUTING_USAGE_THRESHOLD_PERCENT
        if type(threshold) is not int or threshold != usage_threshold_percent:
            raise RuntimeError("serving-account-routing-threshold-mismatch")
    return effective


def read_installed_account_routing(
    endpoint,
    home,
    expected_peer,
    version,
    max_accounts,
    *,
    usage_threshold_percent=None,
):
    rpc = Rpc(endpoint, expected_peer=expected_peer)
    try:
        initialize_routing_rpc(rpc, home, "local_routing_verification", version)
        return verify_account_routing(
            rpc, max_accounts, usage_threshold_percent=usage_threshold_percent
        )
    finally:
        rpc.connection.close()


def verify(plan):
    endpoint = Path(plan["codexHome"]) / "app-server-control/app-server-control.sock"
    expected_peer = None
    if "accountRoutingMaxAccounts" in plan or "accountHealthSettings" in plan:
        receipt = json.loads((Path(plan["state"]) / "receipt.json").read_text())
        expected_peer = receipt["serving"]
        if expected_peer["executableSha256"] != plan["executableSha256"]:
            raise RuntimeError("serving-account-routing-identity-mismatch")
    rpc = Rpc(endpoint, expected_peer=expected_peer)
    try:
        verify_connection(rpc, plan)
    finally:
        rpc.connection.close()


def verify_connection(rpc, plan):
    endpoint = Path(plan["codexHome"]) / "app-server-control/app-server-control.sock"
    initialized = rpc.call(
        "initialize",
        {
            "clientInfo": {"name": "local_deploy_verification", "version": "1"},
            "capabilities": {"experimentalApi": True},
        },
    )
    rpc.send({"method": "initialized", "params": {}})
    if plan["version"] not in initialized["userAgent"] or Path(
        initialized["codexHome"]
    ) != Path(plan["codexHome"]):
        raise RuntimeError("initialize-identity-mismatch")
    if "accountHealthSettings" in plan:
        if account_health_settings(rpc) != plan["accountHealthSettings"]:
            raise RuntimeError("serving-account-health-settings-mismatch")
    max_accounts = None
    if "accountRoutingMaxAccounts" in plan:
        max_accounts = verify_account_routing(rpc, plan["accountRoutingMaxAccounts"])
    capability = initialized.get("multiAccount")
    if (
        not isinstance(capability, dict)
        or capability.get("supportsCreditUsage") is not True
    ):
        raise RuntimeError("account-credit-capability-missing")
    usage = initialized.get("localUsageAccounting")
    read_methods = ["localUsage/repositoryIdentity", "localUsage/summary"]
    sparse_methods = [
        "localUsage/bindingStatus",
        "localUsage/bindingTransition",
        *read_methods,
    ]
    if (
        not isinstance(usage, dict)
        or type(usage.get("version")) is not int
        or usage["version"] != 1
        or usage.get("storage") != "usage-v2"
        or not isinstance(usage.get("supportedVersions"), list)
        or usage["supportedVersions"] != [1]
        or any(type(version) is not int for version in usage["supportedVersions"])
        or not isinstance(usage.get("methods"), list)
        or any(not isinstance(method, str) for method in usage["methods"])
        or sorted(usage["methods"]) not in (read_methods, sparse_methods)
        or usage.get("supportsWorkContextBindings") is not True
        or usage.get("supportsWorkstreamOutcomes") is not True
        or usage.get("supportsTokenHeadlines") is not True
        or type(usage.get("snapshotRetentionMs")) is not int
        or usage["snapshotRetentionMs"] <= 0
    ):
        raise RuntimeError("usage-v2-capability-invalid")
    sparse_controls = sorted(usage["methods"]) == sparse_methods
    require_sparse = plan.get("requireSparseBindings", False)
    if type(require_sparse) is not bool:
        raise RuntimeError("usage-sparse-control-requirement-invalid")
    if require_sparse and not sparse_controls:
        raise RuntimeError("usage-sparse-control-capability-missing")
    sparse_plan = plan.get("sparseBindings")
    if require_sparse and plan.get("verification") == "model-tools":
        required_sparse_ids = (
            "nativeProjectId",
            "workstreamAId",
            "outcomeAId",
            "workstreamBId",
            "outcomeBId",
        )
        if not isinstance(sparse_plan, dict) or set(sparse_plan) != set(
            required_sparse_ids
        ):
            raise RuntimeError("usage-sparse-plan-invalid")
        for name in required_sparse_ids:
            value = sparse_plan[name]
            if (
                not isinstance(value, str)
                or not 1 <= len(value) <= 128
                or re.fullmatch(r"[A-Za-z0-9_.:-]+", value) is None
            ):
                raise RuntimeError("usage-sparse-plan-invalid")
    identity = rpc.call(
        "localUsage/repositoryIdentity",
        {
            "contractVersion": 1,
            "path": plan["verificationCwd"],
        },
    )
    if (
        not isinstance(identity, dict)
        or type(identity.get("contractVersion")) is not int
        or identity["contractVersion"] != 1
        or identity.get("source") != "usage-v2"
        or type(identity.get("formatVersion")) is not int
        or identity["formatVersion"] != 3
        or "repositoryId" not in identity
        or identity["repositoryId"] is not None
        and (
            not isinstance(identity["repositoryId"], str)
            or not identity["repositoryId"]
            or len(identity["repositoryId"]) > 256
            or any(ord(character) < 32 for character in identity["repositoryId"])
        )
    ):
        raise RuntimeError("usage-v2-repository-identity-invalid")
    summary = headline_ready(rpc)
    if not valid_headline(summary):
        raise RuntimeError("usage-v2-summary-invalid")
    snapshot = summary["snapshot"]
    # An unmatched, content-free declaration proves request acceptance without
    # manufacturing live operation or outcome evidence. Real binding joins are
    # covered by the isolated app-server fixture journey.
    captured_at = int(time.time() * 1000)
    review_params = {
        "contractVersion": 1,
        "fromAtMs": max(0, captured_at - 60_000),
        "toAtMs": captured_at + 1,
        "includeReview": True,
        "workstreamId": "local-deploy-verification",
        "workContextBindings": [
            {
                "schemaVersion": 1,
                "operationId": "local-deploy-unobserved-operation",
                "capturedAtMs": captured_at,
                "workContext": {
                    "schemaVersion": 1,
                    "id": "local-deploy-unobserved-context",
                    "workstreamId": "local-deploy-verification",
                    "outcomeId": "local-deploy-unobserved-outcome",
                },
            }
        ],
    }
    if identity["repositoryId"] is not None:
        review_params["repositoryId"] = identity["repositoryId"]
    scoped = rpc.call("localUsage/summary", review_params)
    if (
        not isinstance(scoped, dict)
        or type(scoped.get("contractVersion")) is not int
        or scoped["contractVersion"] != 1
        or scoped.get("source") != "usage-v2"
        or not isinstance(scoped.get("report"), dict)
        or scoped["report"].get("scope")
        != {
            "type": "repository" if identity["repositoryId"] is not None else "all",
            "id": identity["repositoryId"],
        }
        or scoped["report"].get("timeRange")
        != {
            "startMs": review_params["fromAtMs"],
            "endMs": review_params["toAtMs"],
        }
        or not isinstance(scoped.get("review"), dict)
        or not isinstance(scoped.get("workContexts"), list)
        or not isinstance(scoped.get("operationBindings"), list)
    ):
        raise RuntimeError("usage-v2-review-invalid")
    bindings = scoped["report"].get("workBindings")
    outcomes = scoped["review"].get("outcomes")
    if (
        not isinstance(bindings, dict)
        or type(bindings.get("schemaVersion")) is not int
        or bindings["schemaVersion"] != 1
        or bindings.get("basis")
        not in {
            "request_declarations",
            "request_and_compatibility_declarations",
            "explicit_sparse_transitions",
            "sparse_transitions_and_exceptional_declarations",
        }
        or type(bindings.get("declaredOperations", 0)) is not int
        or not 0 <= bindings.get("declaredOperations", 0) <= 256
        or not isinstance(outcomes, dict)
        or type(outcomes.get("schemaVersion")) is not int
        or outcomes["schemaVersion"] != 1
        or outcomes.get("coverage") not in {"unattributed", "partial", "complete"}
        or not isinstance(outcomes.get("rows"), list)
        or any(not isinstance(row, dict) for row in outcomes["rows"])
    ):
        raise RuntimeError("usage-v2-outcome-contract-invalid")
    review_totals = scoped["review"].get("totals", {})
    source_cost = scoped["report"].get("cost", {})
    if (
        not isinstance(review_totals, dict)
        or not integer(review_totals.get("model_requests"))
        or not valid_cost(
            review_totals.get("cost"), review_totals["model_requests"], source=True
        )
        or not isinstance(source_cost, dict)
        or not measurement(source_cost.get("estimatedApiEquivalentCostMicros"))
        or not measurement(source_cost.get("actualBillingMicros"))
    ):
        raise RuntimeError("usage-v2-cost-contract-invalid")
    efforts = [outcomes.get(key) for key in ("totals", "attributed", "unattributed")]
    efforts.extend(row.get("effort") for row in outcomes["rows"])
    for effort in efforts:
        if not isinstance(effort, dict):
            raise RuntimeError("usage-v2-outcome-effort-invalid")
        for key in ("activeAgentMs", "elapsedExecutionMs", "recordedWaitMs"):
            if not measurement(effort.get(key)):
                raise RuntimeError("usage-v2-outcome-timing-invalid")
        # Elapsed union is contained in this requested window. Active effort can
        # overlap across agents, and duration sums are diagnostic, so neither
        # supplies a general upper bound for the other measurement.
        if (
            effort["elapsedExecutionMs"]["measured"]
            > review_params["toAtMs"] - review_params["fromAtMs"]
        ):
            raise RuntimeError("usage-v2-outcome-timing-invalid")
        if not valid_cost(effort.get("cost")):
            raise RuntimeError("usage-v2-cost-contract-invalid")
    models = rpc.call("model/list", {"limit": 1})
    rpc.call("skills/list", {"cwds": [plan["verificationCwd"]]})
    profiles = rpc.call("accountProfile/list", {"limit": 25})
    account = rpc.call("account/read", {"refreshToken": False})
    auth = rpc.call("getAuthStatus", {"includeToken": False, "refreshToken": False})
    if bool(account.get("account")) != bool(auth.get("authMethod")):
        raise RuntimeError("account-auth-status-disagrees")
    if auth.get("authToken"):
        raise RuntimeError("auth-status-returned-unrequested-token")
    if not isinstance(models.get("data"), list) or not isinstance(
        profiles.get("data"), list
    ):
        raise RuntimeError("catalog-response-invalid")
    if any(
        type(profile.get("creditUsageEnabled")) is not bool
        for profile in profiles["data"]
    ):
        raise RuntimeError("account-credit-profile-field-missing")
    proof = {
        "result": "passed",
        "initialize": True,
        "modelList": True,
        "skillsList": True,
        "accountProfileList": True,
        "creditCapability": True,
        "creditProfileFields": True,
        "localUsageCapability": True,
        "usageTokenHeadlineCapability": True,
        "usageTokenHeadlineProjection": True,
        "usageSparseControlCapability": sparse_controls,
        "localUsageRepositoryIdentity": True,
        "localUsageSummary": True,
        "usageWorkContextBindingRequest": True,
        "usageOutcomeSchema": True,
        "usageOutcomeEvidence": "contract-only",
        "usageContractVersion": 1,
        "usageStorageFormatVersion": 3,
        "usageFreshness": snapshot["freshness"],
        "usagePendingEntries": snapshot["pendingEntries"],
        "usagePendingCorrections": snapshot["pendingCorrections"],
        "accountAuthStatusAgrees": True,
        "realModelTurn": False,
        "usageToolRequested": False,
        "checkedAtMs": int(time.time() * 1000),
    }
    if "accountHealthSettings" in plan:
        proof["accountHealthSettings"] = plan["accountHealthSettings"]
    if max_accounts is not None:
        proof["accountRoutingMaxAccounts"] = max_accounts
    if plan.get("verification") == "model-tools":
        if account.get("account") is None:
            raise RuntimeError("preserved-account-login-unavailable")
        journey_started_at = int(time.time() * 1000)
        thread = rpc.call(
            "thread/start",
            {
                "cwd": plan["verificationCwd"],
                "approvalPolicy": "never",
                "sandbox": "read-only",
                "experimentalRawEvents": True,
                "baseInstructions": "Perform only the requested verification. Do not edit files.",
            },
        )["thread"]
        if require_sparse:
            phase_specs = [
                (
                    "set job A",
                    f"Call usage_work directly (or through code mode) with action set, native_project_id={sparse_plan['nativeProjectId']}, workstream_id={sparse_plan['workstreamAId']}, outcome_id={sparse_plan['outcomeAId']}, expected_revision=0.",
                    1,
                    sparse_plan["workstreamAId"],
                    sparse_plan["outcomeAId"],
                ),
                (
                    "set job B",
                    f"Call usage_work directly (or through code mode) with action set, native_project_id={sparse_plan['nativeProjectId']}, workstream_id={sparse_plan['workstreamBId']}, outcome_id={sparse_plan['outcomeBId']}, expected_revision=1.",
                    2,
                    sparse_plan["workstreamBId"],
                    sparse_plan["outcomeBId"],
                ),
                (
                    "clear job",
                    "Call usage_work directly (or through code mode) with action clear and expected_revision=2.",
                    3,
                    None,
                    None,
                ),
            ]
        else:
            phase_specs = [("legacy tools", "", None, None, None)]
        for phase_index, (
            phase_name,
            declaration,
            expected_revision,
            expected_workstream,
            expected_outcome,
        ) in enumerate(phase_specs, 1):
            rpc.completed = None
            phase_output_start = len(rpc.outputs)
            prompt = (
                f"This is phase {phase_name}. {declaration} "
                "Call account_management with action list and limit 1 and usage_stats with action summary and scope current_chat. "
                "If using code mode, print the actual return values, including the usage_work receipt, with text(...); do not replace them with booleans. "
                "Do not print credentials or file contents. Do not add IDs to prompts, headers, or request metadata. "
                "Reply exactly LOCAL_DEPLOY_VERIFIED after the requested calls succeed."
            )
            rpc.call(
                "turn/start",
                {
                    "threadId": thread["id"],
                    "input": [{"type": "text", "text": prompt}],
                },
            )
            deadline = time.monotonic() + 180
            while not rpc.completed and time.monotonic() < deadline:
                rpc.receive()
            if rpc.completed != "completed" or rpc.marker_count < phase_index:
                raise RuntimeError("real-model-tools-not-completed")
            if require_sparse:
                status = rpc.call(
                    "localUsage/bindingStatus",
                    {"version": 1, "threadId": thread["id"]},
                )
                transition = status.get("transition")
                if expected_revision < 3:
                    if (
                        status.get("revision") != expected_revision
                        or not isinstance(transition, dict)
                        or transition.get("threadId") != thread["id"]
                        or transition.get("nativeProjectId")
                        != sparse_plan["nativeProjectId"]
                        or transition.get("workstreamId") != expected_workstream
                        or transition.get("outcomeId") != expected_outcome
                    ):
                        raise RuntimeError("real-sparse-status-invalid")
                elif (
                    status.get("revision") != 3
                    or not isinstance(transition, dict)
                    or transition.get("nativeProjectId") is not None
                    or transition.get("workstreamId") is not None
                    or transition.get("outcomeId") is not None
                ):
                    raise RuntimeError("real-sparse-status-invalid")
                phase_outputs = list(rpc.outputs.values())[phase_output_start:]
                if not any(
                    "revision" in str(output.get("raw")) for output in phase_outputs
                ):
                    raise RuntimeError("real-sparse-receipt-missing")
        required = {"account_management", "usage_stats"}
        direct = set()
        wrapped = set()
        for output in rpc.outputs.values():
            name = (output["name"] or "").rsplit(".", 1)[-1]
            if name in required and name in output["reports"]:
                direct.add(name)
            elif name == "exec":
                wrapped.update(output["reports"])
        if (
            rpc.completed != "completed"
            or not rpc.marker
            or not required <= direct | wrapped
        ):
            raise RuntimeError("real-model-tools-not-completed")
        if require_sparse:
            sparse_report = rpc.call(
                "localUsage/summary",
                {
                    "contractVersion": 1,
                    "fromAtMs": max(0, journey_started_at - 1_000),
                    "toAtMs": int(time.time() * 1000) + 1_000,
                    "includeReview": True,
                    "threadId": thread["id"],
                },
            )
            report = sparse_report.get("report")
            review = sparse_report.get("review")
            outcomes = review.get("outcomes") if isinstance(review, dict) else None
            bindings = report.get("workBindings") if isinstance(report, dict) else None
            rows = outcomes.get("rows") if isinstance(outcomes, dict) else None
            if (
                not isinstance(report, dict)
                or report.get("scope") != {"type": "thread", "id": thread["id"]}
                or not isinstance(bindings, dict)
                or bindings.get("basis")
                not in {
                    "explicit_sparse_transitions",
                    "sparse_transitions_and_exceptional_declarations",
                }
                or not isinstance(bindings.get("boundOperations"), int)
                or bindings["boundOperations"] < 1
                or not isinstance(bindings.get("unknownOperations"), int)
                or bindings["unknownOperations"] < 1
                or not isinstance(outcomes, dict)
                or outcomes.get("coverage") not in {"partial", "complete"}
                or not isinstance(rows, list)
                or not isinstance(outcomes.get("attributed"), dict)
                or not isinstance(outcomes.get("unattributed"), dict)
                or outcomes["attributed"].get("operations", 0) < 1
                or outcomes["unattributed"].get("operations", 0) < 1
            ):
                raise RuntimeError("real-sparse-report-invalid")
            row_by_outcome = {
                row.get("outcomeId"): row for row in rows if isinstance(row, dict)
            }
            for outcome_id, workstream_id in (
                (sparse_plan["outcomeAId"], sparse_plan["workstreamAId"]),
                (sparse_plan["outcomeBId"], sparse_plan["workstreamBId"]),
            ):
                row = row_by_outcome.get(outcome_id)
                effort = row.get("effort") if isinstance(row, dict) else None
                if (
                    not isinstance(row, dict)
                    or row.get("workstreamId") != workstream_id
                    or row.get("nativeProjectId") != sparse_plan["nativeProjectId"]
                    or not isinstance(effort, dict)
                    or not isinstance(effort.get("operations"), int)
                    or effort["operations"] < 1
                    or not isinstance(effort.get("providerTotalTokens"), dict)
                    or effort["providerTotalTokens"].get("measured", 0) <= 0
                ):
                    raise RuntimeError("real-sparse-outcome-row-invalid")
            proof.update(
                usageOutcomeEvidence="real_model_sparse",
                sparseJourney=True,
                sparseDeclarationsObserved=3,
                sparseReportVerified=True,
                sparseThreadId=thread["id"],
                sparseBoundOperations=bindings["boundOperations"],
                sparseUnattributedOperations=bindings["unknownOperations"],
                sparseOutcomeRows=sorted(row_by_outcome),
            )
        proof.update(
            realModelTurn=True,
            usageToolRequested=True,
            accountToolRequested=True,
            toolExecutionMode="direct" if required <= direct else "code-mode-wrapper",
            nestedToolResultsObserved=True,
            markerObserved=rpc.marker,
            threadId=thread["id"],
        )
        original_id = plan.get("originalThreadId")
        if original_id:
            resumed = rpc.call(
                "thread/resume", {"threadId": original_id, "excludeTurns": True}
            )
            if resumed.get("thread", {}).get("id") != original_id:
                raise RuntimeError("original-chat-resume-mismatch")
            second = Rpc(endpoint)
            try:
                second.call(
                    "initialize",
                    {
                        "clientInfo": {
                            "name": "local_reconnect_verification",
                            "version": "1",
                        },
                        "capabilities": {"experimentalApi": True},
                    },
                )
                second.send({"method": "initialized", "params": {}})
                reattached = second.call(
                    "thread/resume", {"threadId": original_id, "excludeTurns": True}
                )
                if reattached.get("thread", {}).get("id") != original_id:
                    raise RuntimeError("second-client-chat-resume-mismatch")
            finally:
                second.connection.close()
            proof["originalChatResumed"] = True
            proof["secondClientReattached"] = True
    # Bind freshness to completion of every required check, rather than the
    # timestamp captured before the three-turn sparse journey began.
    proof["checkedAtMs"] = int(time.time() * 1000)
    save(Path(plan["state"]) / "rpc.json", proof)


if __name__ == "__main__":
    verify(json.loads(Path(sys.argv[1]).read_text()))
