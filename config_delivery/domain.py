"""Domain rules for version-aware, capability-aware configuration delivery."""
from __future__ import annotations

from typing import Any

MAJORITY_THRESHOLD = 0.5

POLICY: dict[str, Any] = {
    # Strict majority means acked / fleet > 0.5, not >= 0.5.
    "majorityThreshold": MAJORITY_THRESHOLD,
    "majorityOperator": ">",
    "requireAllCriticalMembers": True,
    "requireAllCompatibleClients": True,
    "capabilityAckRatio": 1.0,
    "note": "Count alone never authorizes full publication; capability ownership also matters.",
}

GROUPS: dict[str, dict[str, Any]] = {
    "canary": {"label": "金丝雀", "critical": True, "order": 1},
    "control": {"label": "控制面", "critical": True, "order": 2},
    "payment": {"label": "支付关键组", "critical": True, "order": 3},
    "data": {"label": "数据关键组", "critical": True, "order": 4},
    "edge": {"label": "接入边缘", "critical": False, "order": 5},
    "reporting": {"label": "报表长尾", "critical": False, "order": 6},
}

ALL_CAPABILITIES = ["routing-v2", "atomic-quota"]
KNOWN_CAPABILITIES = ["routing-v1", *ALL_CAPABILITIES]

CAPABILITY_POLICY: dict[str, dict[str, Any]] = {
    "routing-v2": {
        "label": "v2 路由表达式",
        "ownerGroups": ["canary", "control", "edge"],
        "minAckRatio": 1.0,
    },
    "atomic-quota": {
        "label": "原子配额计数",
        "ownerGroups": ["payment", "data"],
        "minAckRatio": 1.0,
    },
}


def default_configs() -> list[dict[str, Any]]:
    """Return a fresh copy of the demo configuration registry."""
    return [
        {
            "version": "v1",
            "schemaVersion": 1,
            "state": "archived",
            "knownGood": False,
            "requiredCapabilities": [],
            "checksum": "sha256:v1-demo",
            "payload": {"routingLanguage": "regex-v1"},
        },
        {
            "version": "v2",
            "schemaVersion": 2,
            "state": "stable",
            "knownGood": True,
            "requiredCapabilities": ["routing-v1"],
            "checksum": "sha256:v2-known-good",
            "payload": {"routingLanguage": "regex-v1", "quota": "eventual-counter"},
        },
        {
            "version": "v3",
            "schemaVersion": 3,
            "state": "available",
            "knownGood": False,
            "requiredCapabilities": ALL_CAPABILITIES.copy(),
            "checksum": "sha256:v3-capability-aware",
            "payload": {
                "routingLanguage": "cel-v2",
                "quota": "atomic-reservation",
                "rollout": "batch-confirmation",
            },
        },
    ]


def default_clients() -> list[dict[str, Any]]:
    """Sixteen instances: eight critical and eight in two non-critical groups."""
    specs: list[tuple[str, str]] = [
        ("canary-1", "canary"),
        ("canary-2", "canary"),
        ("control-1", "control"),
        ("control-2", "control"),
        ("payment-1", "payment"),
        ("payment-2", "payment"),
        ("data-1", "data"),
        ("data-2", "data"),
        ("edge-1", "edge"),
        ("edge-2", "edge"),
        ("edge-3", "edge"),
        ("edge-4", "edge"),
        ("reporting-1", "reporting"),
        ("reporting-2", "reporting"),
        ("reporting-3", "reporting"),
        ("reporting-4", "reporting"),
    ]
    clients: list[dict[str, Any]] = []
    for index, (client_id, group) in enumerate(specs, start=1):
        clients.append(
            {
                "id": client_id,
                "name": client_id,
                "group": group,
                "critical": GROUPS[group]["critical"],
                "online": True,
                "declaredSchemaVersion": 3,
                "declaredVersion": "v3",
                "declaredCapabilities": ALL_CAPABILITIES.copy(),
                "installedConfigVersion": "v2",
                "lastSeenAt": None,
                "demoIndex": index,
            }
        )
    return clients


def compatibility(client: dict[str, Any], config: dict[str, Any]) -> dict[str, Any]:
    """Check both the declared schema version and required capabilities."""
    required = set(config.get("requiredCapabilities", []))
    declared = set(client.get("declaredCapabilities", []))
    missing_caps = sorted(required - declared)
    version_compatible = int(client.get("declaredSchemaVersion", 0)) >= int(
        config.get("schemaVersion", 0)
    )
    reasons: list[str] = []
    if not version_compatible:
        reasons.append("schema_version_too_old")
    if missing_caps:
        reasons.append("missing_required_capability")
    return {
        "compatible": version_compatible and not missing_caps,
        "versionCompatible": version_compatible,
        "missingCapabilities": missing_caps,
        "reasons": reasons,
        "declaredSchemaVersion": client.get("declaredSchemaVersion"),
        "requiredSchemaVersion": config.get("schemaVersion"),
    }


def _latest_acks(acks: list[dict[str, Any]], target_version: str) -> dict[str, dict[str, Any]]:
    latest: dict[str, dict[str, Any]] = {}
    for ack in acks:
        if ack.get("configVersion") != target_version:
            continue
        # A reported apply failure is an audit record, not a confirmation.
        if ack.get("result") not in {"applied", "success", "ok"}:
            continue
        client_id = ack["clientId"]
        old = latest.get(client_id)
        if old is None or ack.get("seq", 0) >= old.get("seq", 0):
            latest[client_id] = ack
    return latest


def evaluate_gate(
    clients: list[dict[str, Any]],
    acks: list[dict[str, Any]],
    target_config: dict[str, Any] | None,
    rollout: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Compute naive policies and the capability-aware safe gate."""
    total = len(clients)
    target_version = target_config["version"] if target_config else None
    scoped_acks = acks
    if rollout and rollout.get("id"):
        rollout_id = rollout["id"]
        scoped_acks = [ack for ack in acks if ack.get("rolloutId") == rollout_id]
    latest = _latest_acks(scoped_acks, target_version or "")
    acked_ids = set(latest)

    compatible: dict[str, dict[str, Any]] = {}
    incompatible_clients: list[dict[str, Any]] = []
    if target_config:
        for client in clients:
            result = compatibility(client, target_config)
            compatible[client["id"]] = result
            if not result["compatible"]:
                incompatible_clients.append(
                    {
                        "id": client["id"],
                        "name": client["name"],
                        "group": client["group"],
                        "critical": client["critical"],
                        **result,
                    }
                )

    acked = len(acked_ids)
    ack_ratio = acked / total if total else 0.0
    majority_pass = ack_ratio > POLICY["majorityThreshold"]

    group_reports: list[dict[str, Any]] = []
    for group_id, group in sorted(GROUPS.items(), key=lambda item: item[1]["order"]):
        members = [c for c in clients if c["group"] == group_id]
        member_ids = {c["id"] for c in members}
        acked_members = sorted(member_ids & acked_ids)
        unacked_members = sorted(member_ids - acked_ids)
        group_reports.append(
            {
                "group": group_id,
                "label": group["label"],
                "critical": group["critical"],
                "total": len(members),
                "acked": len(acked_members),
                "ackedMembers": acked_members,
                "unackedMembers": unacked_members,
                "represented": len(acked_members) > 0,
                "fullyAcked": bool(members) and len(acked_members) == len(members),
            }
        )

    critical_reports = [g for g in group_reports if g["critical"]]
    critical_represented_pass = all(g["represented"] for g in critical_reports)
    critical_full_pass = all(g["fullyAcked"] for g in critical_reports)

    capability_reports: list[dict[str, Any]] = []
    required_caps = target_config.get("requiredCapabilities", []) if target_config else []
    for cap in required_caps:
        supporting = [c for c in clients if cap in c.get("declaredCapabilities", [])]
        supporting_ids = {c["id"] for c in supporting}
        acked_supporting_ids = supporting_ids & acked_ids
        ack_ratio_cap = (
            len(acked_supporting_ids) / len(supporting_ids) if supporting_ids else 0.0
        )

        owner_groups = CAPABILITY_POLICY.get(cap, {}).get("ownerGroups", [])
        owner_group_reports = []
        for group_id in owner_groups:
            group_ack = any(
                ack.get("group") == group_id
                and cap in ack.get("declaration", {}).get("capabilities", [])
                for ack in latest.values()
            )
            group_members = [c for c in supporting if c["group"] == group_id]
            owner_group_reports.append(
                {
                    "group": group_id,
                    "label": GROUPS[group_id]["label"],
                    "hasAck": group_ack,
                    "supportingMembers": len(group_members),
                }
            )

        missing_owner_groups = [g["label"] for g in owner_group_reports if not g["hasAck"]]
        threshold = CAPABILITY_POLICY.get(cap, {}).get("minAckRatio", 1.0)
        ratio_pass = ack_ratio_cap >= threshold
        owners_pass = not missing_owner_groups
        capability_reports.append(
            {
                "capability": cap,
                "label": CAPABILITY_POLICY.get(cap, {}).get("label", cap),
                "supporting": len(supporting_ids),
                "total": total,
                "supportRatio": len(supporting_ids) / total if total else 0.0,
                "ackedSupporting": len(acked_supporting_ids),
                "ackRatio": ack_ratio_cap,
                "threshold": threshold,
                "ratioPassed": ratio_pass,
                "ownerGroups": owner_group_reports,
                "missingOwnerGroups": missing_owner_groups,
                "passed": ratio_pass and owners_pass,
            }
        )

    revoked_or_frozen = bool(
        rollout
        and (
            rollout.get("status") == "frozen"
            or target_config is not None
            and target_config.get("state") == "revoked"
        )
    )
    offline_unacked = [
        {"id": c["id"], "name": c["name"], "group": c["group"]}
        for c in clients
        if not c.get("online", True) and c["id"] not in acked_ids
    ]

    safe_checks = {
        "majorityFloor": ack_ratio > POLICY["majorityThreshold"],
        "criticalGroupsFullyAcked": critical_full_pass,
        "allClientsCompatible": not incompatible_clients,
        "capabilityCoverage": all(item["passed"] for item in capability_reports),
        "notFrozenOrRevoked": not revoked_or_frozen,
    }
    safe_allowed = all(safe_checks.values())

    misses: dict[str, list[str]] = {
        "majority": [],
        "criticalRepresented": [],
        "criticalFull": [],
    }

    unacked_critical_groups = [
        f"{g['label']}({g['group']})"
        for g in critical_reports
        if not g["fullyAcked"]
    ]
    if majority_pass and not safe_allowed:
        if unacked_critical_groups:
            misses["majority"].append("关键组未全员确认：" + "、".join(unacked_critical_groups))
        if incompatible_clients:
            names = "、".join(c["name"] for c in incompatible_clients[:4])
            more = f" 等 {len(incompatible_clients)} 个" if len(incompatible_clients) > 4 else ""
            misses["majority"].append(f"不兼容实例被总数掩盖：{names}{more}")
        failed_caps = [
            f"{cap['label']} 缺少来源组 {('、'.join(cap['missingOwnerGroups'])) or '确认覆盖'}"
            for cap in capability_reports
            if not cap["passed"]
        ]
        misses["majority"].extend(failed_caps)
        if offline_unacked:
            misses["majority"].append(f"{len(offline_unacked)} 个离线/沉默实例未确认")

    if critical_represented_pass and not safe_allowed:
        partial_groups = [
            f"{g['label']} {g['acked']}/{g['total']}"
            for g in critical_reports
            if not g["fullyAcked"]
        ]
        if partial_groups:
            misses["criticalRepresented"].append(
                "代表制把“组内只有一个 ACK”当成整组确认：" + "、".join(partial_groups)
            )
        failed_caps = [
            f"{cap['label']} 覆盖率 {cap['ackRatio']:.0%}，缺少 "
            + ("、".join(cap["missingOwnerGroups"]) or "能力持有方确认")
            for cap in capability_reports
            if not cap["passed"]
        ]
        misses["criticalRepresented"].extend(failed_caps)
        noncritical_unacked = [
            g["label"] for g in group_reports if not g["critical"] and not g["fullyAcked"]
        ]
        if noncritical_unacked:
            misses["criticalRepresented"].append(
                "非关键分组未确认：" + "、".join(noncritical_unacked)
            )

    if critical_full_pass and not safe_allowed:
        noncritical_groups = [
            f"{g['label']}({g['group']} {g['acked']}/{g['total']})"
            for g in group_reports
            if not g["critical"] and not g["fullyAcked"]
        ]
        if noncritical_groups:
            misses["criticalFull"].append(
                "关键组之外的长尾未确认：" + "、".join(noncritical_groups)
            )
        failed_caps = [
            f"{cap['label']} 缺少 "
            + ("、".join(cap["missingOwnerGroups"]) or f"覆盖，当前 {cap['ackRatio']:.0%}")
            for cap in capability_reports
            if not cap["passed"]
        ]
        misses["criticalFull"].extend(failed_caps)
        if incompatible_clients:
            misses["criticalFull"].append("仍有当前声明不兼容的实例")
        if offline_unacked:
            misses["criticalFull"].append(f"{len(offline_unacked)} 个离线客户端尚未回归确认")

    return {
        "targetVersion": target_version,
        "total": total,
        "acked": acked,
        "unacked": total - acked,
        "ackRatio": ack_ratio,
        "majority": {
            "passed": majority_pass,
            "rule": f"{acked}/{total} > {POLICY['majorityThreshold']:.0%}",
            "wouldMisrelease": majority_pass and not safe_allowed,
            "misses": misses["majority"],
        },
        "criticalRepresented": {
            "passed": critical_represented_pass,
            "wouldMisrelease": critical_represented_pass and not safe_allowed,
            "groups": critical_reports,
            "misses": misses["criticalRepresented"],
        },
        "criticalFull": {
            "passed": critical_full_pass,
            "wouldMisrelease": critical_full_pass and not safe_allowed,
            "groups": critical_reports,
            "misses": misses["criticalFull"],
        },
        "groups": group_reports,
        "capabilities": capability_reports,
        "incompatibleClients": incompatible_clients,
        "offlineUnacked": offline_unacked,
        "checks": safe_checks,
        "safe": {
            "allowed": safe_allowed,
            "decision": "allow" if safe_allowed else "block",
            "reason": "全部安全门禁通过" if safe_allowed else "至少一项能力/关键组/兼容性门禁未通过",
        },
    }
