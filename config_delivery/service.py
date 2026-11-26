"""Thread-safe in-memory delivery service and rollout state machine."""
from __future__ import annotations

import copy
import queue
import threading
from datetime import datetime, timezone
from typing import Any

from .domain import (
    ALL_CAPABILITIES,
    CAPABILITY_POLICY,
    GROUPS,
    KNOWN_CAPABILITIES,
    POLICY,
    compatibility,
    default_clients,
    default_configs,
    evaluate_gate,
)


class ServiceError(Exception):
    status = 400

    def __init__(self, message: str, *, details: dict[str, Any] | None = None):
        super().__init__(message)
        self.message = message
        self.details = details or {}


class NotFoundError(ServiceError):
    status = 404


class ConflictError(ServiceError):
    status = 409


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


class DeliveryService:
    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._seq = 0
        self._subscribers: set[queue.Queue[dict[str, str]]] = set()
        self.state: dict[str, Any] = self._fresh_state("happy")

    # ------------------------------------------------------------------
    # State / events
    # ------------------------------------------------------------------
    def _next_seq_locked(self) -> int:
        self._seq += 1
        return self._seq

    def _fresh_state(self, scenario: str) -> dict[str, Any]:
        return {
            "service": "batch-config-delivery",
            "scenario": scenario,
            "policy": copy.deepcopy(POLICY),
            "groups": copy.deepcopy(GROUPS),
            "knownCapabilities": KNOWN_CAPABILITIES.copy(),
            "capabilityPolicy": copy.deepcopy(CAPABILITY_POLICY),
            "configs": default_configs(),
            "activeSafeVersion": "v2",
            "revokedVersions": [],
            "clients": default_clients(),
            "rollout": None,
            "acks": [],
            "pulls": [],
            "events": [
                {
                    "seq": 0,
                    "at": _now(),
                    "type": "service.ready",
                    "message": "服务已启动；v2 是当前 known-good 配置",
                    "data": {},
                }
            ],
        }

    def _add_event_locked(self, event_type: str, message: str, **data: Any) -> dict[str, Any]:
        event = {
            "seq": self._next_seq_locked(),
            "at": _now(),
            "type": event_type,
            "message": message,
            "data": data,
        }
        self.state["events"].insert(0, event)
        del self.state["events"][120:]
        return event

    def subscribe(self) -> queue.Queue[dict[str, str]]:
        q: queue.Queue[dict[str, str]] = queue.Queue(maxsize=200)
        with self._lock:
            self._subscribers.add(q)
        return q

    def unsubscribe(self, q: queue.Queue[dict[str, str]]) -> None:
        with self._lock:
            self._subscribers.discard(q)

    def _notify(self) -> None:
        with self._lock:
            subscribers = list(self._subscribers)
        for q in subscribers:
            try:
                q.put_nowait({"type": "update"})
            except queue.Full:
                try:
                    q.get_nowait()
                    q.put_nowait({"type": "update"})
                except queue.Empty:
                    pass

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            state = copy.deepcopy(self.state)
            # Preview v3's capability requirements before a rollout exists.
            target = self._target_config_locked() or self._config_locked("v3")
            state["gate"] = evaluate_gate(
                state["clients"], state["acks"], target, state.get("rollout")
            )
            state["serverTime"] = _now()
            return state

    def reset(self, scenario: str = "happy") -> dict[str, Any]:
        allowed = {"happy", "mid-incident", "majority-trap", "critical-trap"}
        if scenario not in allowed:
            raise NotFoundError(f"未知场景：{scenario}")
        with self._lock:
            self.state = self._fresh_state(scenario)
            if scenario == "mid-incident":
                self._seed_mid_incident_locked()
            elif scenario in {"majority-trap", "critical-trap"}:
                self._seed_policy_trap_locked(scenario)
            self._add_event_locked("scenario.loaded", f"已载入场景：{scenario}", scenario=scenario)
        self._notify()
        return self.snapshot()

    # ------------------------------------------------------------------
    # Lookup helpers
    # ------------------------------------------------------------------
    def _client_locked(self, client_id: str) -> dict[str, Any]:
        for client in self.state["clients"]:
            if client["id"] == client_id:
                return client
        raise NotFoundError(f"客户端不存在：{client_id}")

    def _config_locked(self, version: str) -> dict[str, Any]:
        for config in self.state["configs"]:
            if config["version"] == version:
                return config
        raise NotFoundError(f"配置版本不存在：{version}")

    def _target_config_locked(self) -> dict[str, Any] | None:
        rollout = self.state.get("rollout")
        if not rollout:
            return None
        return self._config_locked(rollout["targetVersion"])

    def _find_delivery_locked(
        self, client_id: str
    ) -> tuple[dict[str, Any], dict[str, Any]] | None:
        rollout = self.state.get("rollout")
        if not rollout:
            return None
        for batch in rollout["batches"]:
            delivery = batch["deliveries"].get(client_id)
            if delivery:
                return batch, delivery
        return None

    def _determine_rollback_target_locked(self, target_version: str) -> str:
        preferred = self.state.get("activeSafeVersion")
        if preferred and preferred != target_version:
            config = self._config_locked(preferred)
            if config.get("state") != "revoked":
                return preferred

        candidates = [
            config
            for config in self.state["configs"]
            if config["version"] != target_version
            and config.get("state") != "revoked"
            and (config.get("knownGood") or config.get("state") in {"stable", "active"})
        ]
        if not candidates:
            raise ConflictError("没有可用于回滚的 known-good 配置")
        candidates.sort(key=lambda item: item["schemaVersion"], reverse=True)
        return candidates[0]["version"]

    # ------------------------------------------------------------------
    # Client declarations / connectivity
    # ------------------------------------------------------------------
    def update_declaration(
        self,
        client_id: str,
        schema_version: int,
        capabilities: list[str] | None = None,
    ) -> dict[str, Any]:
        if (
            not isinstance(schema_version, int)
            or isinstance(schema_version, bool)
            or not 1 <= schema_version <= 3
        ):
            raise ServiceError("schemaVersion 必须是 1 到 3 的整数")
        if capabilities is None:
            capabilities = []
        invalid_caps = sorted(set(capabilities) - set(KNOWN_CAPABILITIES))
        if invalid_caps:
            raise ServiceError(f"未知能力：{', '.join(invalid_caps)}")

        with self._lock:
            client = self._client_locked(client_id)
            old_version = client["declaredVersion"]
            client["declaredSchemaVersion"] = schema_version
            client["declaredVersion"] = f"v{schema_version}"
            client["declaredCapabilities"] = sorted(set(capabilities))
            client["lastDeclarationChangedAt"] = _now()

            self._add_event_locked(
                "client.declaration_changed",
                f"{client['name']} 实时改报为 {client['declaredVersion']}，能力 {','.join(capabilities) or '无'}",
                clientId=client_id,
                oldVersion=old_version,
                newVersion=client["declaredVersion"],
                capabilities=client["declaredCapabilities"],
            )

            rollout = self.state.get("rollout")
            if rollout and rollout.get("status") in {"running", "awaiting_publish"}:
                target = self._target_config_locked()
                if target:
                    result = compatibility(client, target)
                    if not result["compatible"]:
                        self._mark_delivery_after_declaration_locked(client_id, result)
                        self._freeze_locked(
                            [client_id],
                            f"{client['name']} 改报后与 {target['version']} 不兼容："
                            + ", ".join(result["reasons"]),
                        )
        self._notify()
        return self.snapshot()

    def _mark_delivery_after_declaration_locked(
        self, client_id: str, compatibility_result: dict[str, Any]
    ) -> None:
        found = self._find_delivery_locked(client_id)
        if not found:
            return
        _batch, delivery = found
        delivery["currentCompatibility"] = "incompatible"
        delivery["compatibilityReasons"] = compatibility_result["reasons"]
        delivery["checkedAt"] = _now()
        if delivery.get("status") in {"pending", "queued_offline", "delivered"}:
            delivery["status"] = "incompatible"
        # If already acked, preserve the historical ack/source but mark it invalid now.
        if delivery.get("status") == "acked":
            delivery["declarationChangedAfterAck"] = True

    def set_online(self, client_id: str, online: bool) -> dict[str, Any]:
        with self._lock:
            client = self._client_locked(client_id)
            client["online"] = online
            client["lastSeenAt"] = _now() if online else client.get("lastSeenAt")
            self._add_event_locked(
                "client.online" if online else "client.offline",
                f"{client['name']} {'已连接' if online else '已断线'}",
                clientId=client_id,
                online=online,
            )
        self._notify()
        return self.snapshot()

    def reconnect(self, client_id: str) -> dict[str, Any]:
        with self._lock:
            client = self._client_locked(client_id)
            client["online"] = True
            client["lastSeenAt"] = _now()
            self._add_event_locked(
                "client.reconnect",
                f"{client['name']} 断线重连，请求下一份配置",
                clientId=client_id,
            )
            decision = self._next_config_locked(client_id, is_reconnect=True)
        self._notify()
        return decision

    def next_config(self, client_id: str) -> dict[str, Any]:
        with self._lock:
            decision = self._next_config_locked(client_id, is_reconnect=False)
        self._notify()
        return decision

    def _next_config_locked(self, client_id: str, *, is_reconnect: bool) -> dict[str, Any]:
        client = self._client_locked(client_id)
        rollout = self.state.get("rollout")
        target_version = rollout["targetVersion"] if rollout else None

        # Revocation is the first invariant: a revoked version is never served again.
        if target_version and target_version in self.state["revokedVersions"]:
            safe_version = self._determine_rollback_target_locked(target_version)
            decision = {
                "clientId": client_id,
                "configVersion": safe_version,
                "action": "rollback",
                "notServedVersion": target_version,
                "reason": "target_version_revoked",
                "at": _now(),
            }
            self._record_pull_locked(decision, source="reconnect" if is_reconnect else "poll")
            self._mark_rollback_delivery_locked(client_id, safe_version)
            self._add_event_locked(
                "config.rollback_served",
                f"{client['name']} 未拿到已撤销的 {target_version}，改为拉取回滚目标 {safe_version}",
                **decision,
            )
            return decision

        # During an active/awaiting rollout, an existing assignment is idempotently re-served.
        if rollout and target_version and rollout.get("status") in {"running", "awaiting_publish"}:
            found = self._find_delivery_locked(client_id)
            if found:
                batch, delivery = found
                target = self._target_config_locked()
                assert target is not None

                if delivery.get("status") == "acked":
                    decision = {
                        "clientId": client_id,
                        "configVersion": target["version"],
                        "action": "already_confirmed",
                        "batchId": batch["id"],
                        "checksum": target["checksum"],
                        "at": _now(),
                    }
                    self._record_pull_locked(
                        decision, source="reconnect" if is_reconnect else "poll"
                    )
                    return decision

                # A plain poll cannot make an offline client reachable. The reconnect
                # use-case flips online=true before calling this method.
                if not client.get("online", True):
                    return {
                        "clientId": client_id,
                        "configVersion": target["version"],
                        "action": "queued_offline",
                        "batchId": batch["id"],
                        "reason": "client_marked_offline",
                        "at": _now(),
                    }

                is_current_batch = (
                    rollout.get("status") == "running"
                    and batch is rollout["batches"][rollout["currentBatchIndex"]]
                )
                if is_current_batch and delivery.get("status") in {
                    "pending",
                    "queued_offline",
                    "delivered",
                    "apply_failed",
                }:
                    result = compatibility(client, target)
                    if not result["compatible"]:
                        delivery["status"] = "incompatible"
                        delivery["compatibilityReasons"] = result["reasons"]
                        self._freeze_locked(
                            [client_id],
                            f"{client['name']} 拉取配置时声明与 {target['version']} 不兼容",
                        )
                        safe_version = self._determine_rollback_target_locked(target["version"])
                        decision = {
                            "clientId": client_id,
                            "configVersion": safe_version,
                            "action": "rollback",
                            "notServedVersion": target["version"],
                            "reason": "incompatible_on_pull",
                            "at": _now(),
                        }
                        self._record_pull_locked(
                            decision, source="reconnect" if is_reconnect else "poll"
                        )
                        return decision

                    delivery["status"] = "delivered"
                    delivery["configVersion"] = target["version"]
                    delivery["checksum"] = target["checksum"]
                    delivery["deliveredAt"] = _now()
                    delivery["attempts"] = int(delivery.get("attempts", 0)) + 1
                    decision = {
                        "clientId": client_id,
                        "configVersion": target["version"],
                        "action": "deliver",
                        "batchId": batch["id"],
                        "checksum": target["checksum"],
                        "at": _now(),
                    }
                    self._record_pull_locked(
                        decision, source="reconnect" if is_reconnect else "poll"
                    )
                    return decision

        safe_version = self.state["activeSafeVersion"]
        decision = {
            "clientId": client_id,
            "configVersion": safe_version,
            "action": "current_safe",
            "at": _now(),
        }
        if is_reconnect:
            self._record_pull_locked(decision, source="reconnect")
        return decision

    def _record_pull_locked(self, decision: dict[str, Any], *, source: str) -> None:
        record = {"seq": self._next_seq_locked(), "source": source, **decision}
        self.state["pulls"].insert(0, record)
        del self.state["pulls"][80:]

    def _mark_rollback_delivery_locked(self, client_id: str, safe_version: str) -> None:
        found = self._find_delivery_locked(client_id)
        if not found:
            return
        _batch, delivery = found
        delivery["rollbackVersion"] = safe_version
        delivery["rollbackStatus"] = "delivered_on_reconnect"
        delivery["rollbackServedAt"] = _now()

    # ------------------------------------------------------------------
    # Rollout state machine
    # ------------------------------------------------------------------
    def start_rollout(self, target_version: str = "v3") -> dict[str, Any]:
        with self._lock:
            existing = self.state.get("rollout")
            if existing and existing.get("status") in {
                "running",
                "frozen",
                "rolling_back",
                "awaiting_publish",
            }:
                raise ConflictError("已有未结束的发布；请先回滚、完成或重置场景")
            target = self._config_locked(target_version)
            if target.get("state") == "revoked":
                raise ConflictError(f"{target_version} 已撤销，不能重新发布")

            rollback_version = self._determine_rollback_target_locked(target_version)
            batches: list[dict[str, Any]] = []
            for group_id, group in sorted(GROUPS.items(), key=lambda item: item[1]["order"]):
                members = [c for c in self.state["clients"] if c["group"] == group_id]
                deliveries = {
                    client["id"]: {
                        "clientId": client["id"],
                        "status": "pending",
                        "attempts": 0,
                    }
                    for client in members
                }
                batches.append(
                    {
                        "id": f"b{len(batches) + 1}-{group_id}",
                        "group": group_id,
                        "label": group["label"],
                        "critical": group["critical"],
                        "clientIds": [c["id"] for c in members],
                        "status": "pending",
                        "deliveries": deliveries,
                    }
                )

            self.state["rollout"] = {
                "id": f"ro-{self._next_seq_locked()}",
                "targetVersion": target_version,
                "rollbackVersion": rollback_version,
                "status": "running",
                "currentBatchIndex": 0,
                "batches": batches,
                "createdAt": _now(),
                "updatedAt": _now(),
                "incompatibleClientIds": [],
            }
            self._add_event_locked(
                "rollout.started",
                f"开始分批下发 {target_version}；预设回滚目标 {rollback_version}",
                targetVersion=target_version,
                rollbackVersion=rollback_version,
            )
            self._dispatch_current_batch_locked()
        self._notify()
        return self.snapshot()

    def _dispatch_current_batch_locked(self) -> None:
        rollout = self.state["rollout"]
        if not rollout or rollout["status"] != "running":
            return
        index = rollout["currentBatchIndex"]
        batch = rollout["batches"][index]
        target = self._target_config_locked()
        assert target is not None
        batch["status"] = "active"
        batch["startedAt"] = _now()
        rollout["updatedAt"] = _now()

        incompatible: list[str] = []
        for client_id in batch["clientIds"]:
            client = self._client_locked(client_id)
            delivery = batch["deliveries"][client_id]
            result = compatibility(client, target)
            if not result["compatible"]:
                delivery["status"] = "incompatible"
                delivery["compatibility"] = result
                delivery["checkedAt"] = _now()
                incompatible.append(client_id)
                continue
            if not client.get("online", True):
                delivery["status"] = "queued_offline"
                delivery["checkedAt"] = _now()
                continue
            delivery["status"] = "delivered"
            delivery["configVersion"] = target["version"]
            delivery["checksum"] = target["checksum"]
            delivery["deliveredAt"] = _now()
            delivery["attempts"] = int(delivery.get("attempts", 0)) + 1

        self._add_event_locked(
            "batch.dispatched",
            f"批次 {batch['id']}（{batch['label']}）已检查并下发",
            batchId=batch["id"],
        )
        if incompatible:
            self._freeze_locked(
                incompatible,
                f"批次 {batch['id']} 发现不兼容实例：{', '.join(incompatible)}",
            )

    def acknowledge(
        self,
        client_id: str,
        source: dict[str, Any],
        *,
        result: str = "applied",
    ) -> dict[str, Any]:
        with self._lock:
            client = self._client_locked(client_id)
            rollout = self.state.get("rollout")
            if not rollout:
                raise ConflictError("当前没有发布批次")
            target = self._target_config_locked()
            assert target is not None
            if rollout["status"] == "frozen" or target.get("state") == "revoked":
                raise ConflictError(
                    f"{target['version']} 已冻结/撤销，ACK 不再接受；应确认回滚目标 "
                    f"{rollout.get('rollbackVersion')}"
                )
            if rollout["status"] != "running":
                raise ConflictError(f"发布状态 {rollout['status']} 不接受 ACK")
            if not client.get("online", True):
                raise ConflictError("客户端离线，不能产生确认；应在重连后重新拉取配置")

            found = self._find_delivery_locked(client_id)
            if not found:
                raise NotFoundError(f"{client_id} 不在任何批次中")
            batch, delivery = found
            if batch is not rollout["batches"][rollout["currentBatchIndex"]]:
                raise ConflictError("只能确认当前活动批次")
            if delivery.get("status") not in {"delivered", "apply_failed"}:
                raise ConflictError(
                    f"交付状态为 {delivery.get('status')}，不能确认",
                    details={"deliveryStatus": delivery.get("status")},
                )

            if result in {"applied", "success", "ok"}:
                normalized_result = "applied"
            elif result == "failed":
                normalized_result = "failed"
            else:
                raise ServiceError("result 必须是 applied 或 failed")

            compat_result = compatibility(client, target)
            if not compat_result["compatible"]:
                delivery["status"] = "incompatible"
                delivery["compatibility"] = compat_result
                self._freeze_locked(
                    [client_id],
                    f"ACK 时发现 {client['name']} 与 {target['version']} 不兼容",
                )
                raise ConflictError("客户端与目标配置不兼容，已冻结后续批次")

            ack = self._append_ack_locked(client, batch, target, source, normalized_result)
            if normalized_result == "failed":
                delivery["status"] = "apply_failed"
                delivery["failureAckId"] = ack["id"]
                delivery["failedAt"] = ack["receivedAt"]
                self._add_event_locked(
                    "client.apply_failed",
                    f"{client['name']} 报告 {target['version']} 应用失败；批次不会被计为确认",
                    clientId=client_id,
                    ackId=ack["id"],
                )
            else:
                delivery["status"] = "acked"
                delivery["ackId"] = ack["id"]
                delivery["ackedAt"] = ack["receivedAt"]
                client["installedConfigVersion"] = target["version"]
                self._add_event_locked(
                    "client.acked",
                    f"{client['name']} 确认 {target['version']}（来源 {ack['source']['channel']} / {ack['source']['ip']}）",
                    clientId=client_id,
                    ackId=ack["id"],
                )
        self._notify()
        return ack

    def _append_ack_locked(
        self,
        client: dict[str, Any],
        batch: dict[str, Any],
        target: dict[str, Any],
        source: dict[str, Any],
        result: str,
    ) -> dict[str, Any]:
        ack_seq = self._next_seq_locked()
        ack = {
            "id": f"ack-{ack_seq}",
            "seq": ack_seq,
            "rolloutId": self.state["rollout"]["id"],
            "batchId": batch["id"],
            "batchLabel": batch["label"],
            "clientId": client["id"],
            "clientName": client["name"],
            "group": client["group"],
            "critical": client["critical"],
            "configVersion": target["version"],
            "schemaVersion": target["schemaVersion"],
            "checksum": target["checksum"],
            "result": result,
            "receivedAt": _now(),
            "declaration": {
                "schemaVersion": client["declaredSchemaVersion"],
                "version": client["declaredVersion"],
                "capabilities": client["declaredCapabilities"].copy(),
            },
            "source": {
                "channel": source.get("channel", "agent-api"),
                "ip": source.get("ip", "unknown"),
                "userAgent": source.get("userAgent", "unknown"),
                "requestId": source.get("requestId") or f"req-{ack_seq}",
                "triggeredBy": source.get("triggeredBy"),
            },
        }
        self.state["acks"].insert(0, ack)
        return ack

    def acknowledge_current_batch(self, source: dict[str, Any]) -> dict[str, Any]:
        created: list[dict[str, Any]] = []
        skipped: list[dict[str, str]] = []
        with self._lock:
            rollout = self.state.get("rollout")
            if not rollout or rollout.get("status") != "running":
                raise ConflictError("没有运行中的活动批次")
            batch = rollout["batches"][rollout["currentBatchIndex"]]
            for client_id in list(batch["clientIds"]):
                delivery = batch["deliveries"][client_id]
                client = self._client_locked(client_id)
                if delivery.get("status") != "delivered":
                    skipped.append(
                        {"clientId": client_id, "reason": f"delivery_{delivery.get('status')}"}
                    )
                    continue
                if not client.get("online", True):
                    skipped.append({"clientId": client_id, "reason": "client_offline"})
                    continue
                client_source = dict(source)
                client_source["channel"] = "batch-simulator"
                client_source["triggeredBy"] = {
                    "ip": source.get("ip"),
                    "userAgent": source.get("userAgent"),
                }
                created.append(self.acknowledge(client_id, client_source))
        self._notify()
        return {"created": len(created), "skipped": skipped, "acks": created}

    def advance_batch(self) -> dict[str, Any]:
        with self._lock:
            rollout = self.state.get("rollout")
            if not rollout:
                raise ConflictError("当前没有发布")
            if rollout["status"] != "running":
                raise ConflictError(f"发布状态为 {rollout['status']}，不能推进批次")
            index = rollout["currentBatchIndex"]
            batch = rollout["batches"][index]
            missing = [
                {"clientId": client_id, "status": delivery.get("status")}
                for client_id, delivery in batch["deliveries"].items()
                if delivery.get("status") != "acked"
            ]
            if missing:
                raise ConflictError(
                    f"批次 {batch['id']} 尚有 {len(missing)} 个实例未确认，不能进入下一批",
                    details={"missing": missing},
                )

            batch["status"] = "confirmed"
            batch["confirmedAt"] = _now()
            self._add_event_locked("batch.confirmed", f"批次 {batch['id']} 全部确认", batchId=batch["id"])

            if index + 1 >= len(rollout["batches"]):
                rollout["status"] = "awaiting_publish"
                rollout["updatedAt"] = _now()
                self._add_event_locked(
                    "rollout.awaiting_publish",
                    "所有批次已确认；仍须通过总确认数、关键组和能力覆盖门禁才能发布",
                )
            else:
                rollout["currentBatchIndex"] = index + 1
                self._dispatch_current_batch_locked()
        self._notify()
        return self.snapshot()

    def publish(self) -> dict[str, Any]:
        with self._lock:
            rollout = self.state.get("rollout")
            if not rollout:
                raise ConflictError("当前没有发布")
            target = self._target_config_locked()
            assert target is not None
            gate = evaluate_gate(
                self.state["clients"], self.state["acks"], target, rollout
            )
            if rollout["status"] != "awaiting_publish":
                raise ConflictError(
                    f"只有 awaiting_publish 状态可执行最终发布，当前为 {rollout['status']}",
                    details={"gate": gate},
                )
            if not gate["safe"]["allowed"]:
                raise ConflictError("安全门禁未通过，不能全量发布", details={"gate": gate})

            rollout["status"] = "completed"
            rollout["completedAt"] = _now()
            self.state["activeSafeVersion"] = target["version"]
            target["state"] = "active"
            target["knownGood"] = True
            self._add_event_locked(
                "rollout.completed",
                f"{target['version']} 已通过能力覆盖与关键组门禁，成为新的 active safe version",
            )
        self._notify()
        return self.snapshot()

    def freeze(self, client_ids: list[str], reason: str) -> dict[str, Any]:
        with self._lock:
            if not self.state.get("rollout"):
                raise ConflictError("当前没有发布")
            self._freeze_locked(client_ids, reason)
        self._notify()
        return self.snapshot()

    def _freeze_locked(self, client_ids: list[str], reason: str) -> None:
        rollout = self.state["rollout"]
        if rollout["status"] == "frozen":
            for client_id in client_ids:
                if client_id not in rollout["incompatibleClientIds"]:
                    rollout["incompatibleClientIds"].append(client_id)
            return

        target_version = rollout["targetVersion"]
        # Resolve the rollback target before mutating state so a missing known-good
        # release cannot leave a half-frozen rollout without a chosen target.
        rollback_version = self._determine_rollback_target_locked(target_version)

        rollout["status"] = "frozen"
        rollout["frozenAt"] = _now()
        rollout["freezeReason"] = reason
        rollout["rollbackVersion"] = rollback_version
        existing = set(rollout.get("incompatibleClientIds", []))
        existing.update(client_ids)
        rollout["incompatibleClientIds"] = sorted(existing)
        rollout["updatedAt"] = _now()

        target = self._config_locked(target_version)
        target["state"] = "revoked"
        if target_version not in self.state["revokedVersions"]:
            self.state["revokedVersions"].append(target_version)

        index = rollout["currentBatchIndex"]
        for batch_index, batch in enumerate(rollout["batches"]):
            if batch_index > index and batch["status"] == "pending":
                batch["status"] = "frozen"
            elif batch_index == index and batch["status"] == "active":
                batch["status"] = "blocked"

        self._add_event_locked(
            "rollout.frozen",
            f"已冻结后续批次并撤销 {target_version}；回滚目标确定为 {rollout['rollbackVersion']}。{reason}",
            reason=reason,
            rollbackVersion=rollout["rollbackVersion"],
            incompatibleClientIds=rollout["incompatibleClientIds"],
        )

    def execute_rollback(self) -> dict[str, Any]:
        with self._lock:
            rollout = self.state.get("rollout")
            if not rollout:
                raise ConflictError("当前没有发布")
            if rollout["status"] not in {"frozen", "rolling_back"}:
                raise ConflictError("只有冻结中的发布可以执行回滚")
            safe_version = self._determine_rollback_target_locked(rollout["targetVersion"])
            rollout["status"] = "rolled_back"
            rollout["rollbackVersion"] = safe_version
            rollout["rollbackArmedAt"] = _now()
            rollout["updatedAt"] = _now()
            self.state["activeSafeVersion"] = safe_version
            for batch in rollout["batches"]:
                for delivery in batch["deliveries"].values():
                    if delivery.get("status") in {"delivered", "acked", "incompatible"}:
                        delivery["rollbackVersion"] = safe_version
                        delivery["rollbackStatus"] = "desired"
            self._add_event_locked(
                "rollout.executed",
                f"回滚目标 {safe_version} 已成为期望版本；断线实例重连后只会拉取该版本",
                rollbackVersion=safe_version,
            )
        self._notify()
        return self.snapshot()

    # ------------------------------------------------------------------
    # Deterministic explanatory scenarios
    # ------------------------------------------------------------------
    def _seed_mid_incident_locked(self) -> None:
        # Reuse the real state machine so the incident is structurally valid.
        self.start_rollout("v3")
        # A deterministic local source is used only for the built-in demo.
        self.acknowledge_current_batch(
            {"ip": "127.0.0.1", "userAgent": "scenario-seed", "channel": "scenario"}
        )
        self.advance_batch()
        self.acknowledge(
            "control-1",
            {
                "ip": "10.20.0.11",
                "userAgent": "config-agent/1.4.2",
                "channel": "agent-api",
            },
        )
        # Keep one long-tail instance disconnected so the UI can demonstrate the
        # reconnect/revocation invariant with a single click.
        offline_client = self._client_locked("reporting-1")
        offline_client["online"] = False

        # This is the "page switched a live client to an incompatible version" event.
        self.update_declaration("control-2", 1, [])

    def _seed_policy_trap_locked(self, scenario: str) -> None:
        target = self._config_locked("v3")
        now = _now()
        self.state["rollout"] = {
            "id": f"ro-{scenario}",
            "targetVersion": "v3",
            "rollbackVersion": "v2",
            "status": "policy_snapshot",
            "currentBatchIndex": None,
            "batches": [],
            "createdAt": now,
            "updatedAt": now,
            "incompatibleClientIds": [],
            "policySnapshot": True,
            "note": (
                "策略反例：用于比较聚合确认规则的误放行；不是可推进的正常批次状态。"
            ),
        }

        acked_ids: set[str]
        if scenario == "majority-trap":
            acked_ids = {
                "canary-1",
                "canary-2",
                "control-1",
                "control-2",
                "data-1",
                "data-2",
                "edge-1",
                "edge-2",
                "edge-3",
                "edge-4",
            }
            payment_2 = self._client_locked("payment-2")
            payment_2["declaredSchemaVersion"] = 2
            payment_2["declaredVersion"] = "v2"
            payment_2["declaredCapabilities"] = ["routing-v1"]
            self.state["rollout"]["incompatibleClientIds"] = ["payment-2"]
        else:
            acked_ids = {
                "canary-1",
                "canary-2",
                "control-1",
                "control-2",
                "payment-1",
                "payment-2",
                "data-1",
                "data-2",
            }

        for client_id in sorted(acked_ids):
            client = self._client_locked(client_id)
            seq = self._next_seq_locked()
            self.state["acks"].append(
                {
                    "id": f"ack-scenario-{seq}",
                    "seq": seq,
                    "rolloutId": self.state["rollout"]["id"],
                    "batchId": "historical-aggregate",
                    "batchLabel": "策略反例快照",
                    "clientId": client["id"],
                    "clientName": client["name"],
                    "group": client["group"],
                    "critical": client["critical"],
                    "configVersion": target["version"],
                    "schemaVersion": target["schemaVersion"],
                    "checksum": target["checksum"],
                    "result": "applied",
                    "receivedAt": now,
                    "declaration": {
                        "schemaVersion": client["declaredSchemaVersion"],
                        "version": client["declaredVersion"],
                        "capabilities": client["declaredCapabilities"].copy(),
                    },
                    "source": {
                        "channel": "historical-agent",
                        "ip": f"10.20.{client.get('demoIndex', 0) // 2}.{10 + client.get('demoIndex', 0)}",
                        "userAgent": "config-agent/1.4.2",
                        "requestId": f"req-scenario-{seq}",
                    },
                }
            )
        self.state["acks"].sort(key=lambda ack: ack["seq"], reverse=True)
