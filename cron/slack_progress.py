"""Best-effort, editable Slack progress for cron executions.

The final cron delivery remains authoritative.  This module only owns a delayed,
non-sensitive status bubble and never resolves or logs credentials itself.
"""

from __future__ import annotations

import logging
import threading
from dataclasses import dataclass
from typing import Any, Optional

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class _SlackRoute:
    adapter: Any
    chat_id: str
    metadata: dict[str, Any]
    status_key: str


class CronSlackProgress:
    """Post one delayed Slack status and edit it to the terminal state."""

    def __init__(
        self, job: dict, *, adapters: Any, loop: Any, enabled: bool,
        delay_seconds: float = 3.0,
    ) -> None:
        self.job = job
        self.adapters = adapters
        self.loop = loop
        self.enabled = bool(enabled and adapters is not None and loop is not None)
        self.delay_seconds = max(0.0, float(delay_seconds))
        self._lock = threading.Lock()
        self._finished = False
        self._routes: list[_SlackRoute] = []
        self._timer: Optional[threading.Timer] = None

    @property
    def label(self) -> str:
        return str(self.job.get("name") or self.job.get("id") or "Scheduled job")

    def start(self) -> CronSlackProgress:
        if not self.enabled or not getattr(self.loop, "is_running", lambda: False)():
            return self
        self._timer = threading.Timer(self.delay_seconds, self._post_started)
        self._timer.daemon = True
        self._timer.start()
        return self

    def _resolve_routes(self) -> list[_SlackRoute]:
        from cron import scheduler_delivery as delivery
        from gateway.config import Platform, load_gateway_config

        config = load_gateway_config()
        routes: list[_SlackRoute] = []
        for target in delivery._resolve_delivery_targets(self.job):
            if str(target.get("platform") or "").lower() != "slack":
                continue
            resolved, error = delivery._resolve_target_transport(
                self.job, Platform.SLACK, "slack", target, self.adapters, config)
            if resolved is None:
                logger.debug("Cron Slack progress route unavailable: %s", error)
                continue
            _transport, _pconfig, adapter, _target_adapters = resolved
            if adapter is None or not hasattr(adapter, "send_or_update_status"):
                continue
            metadata: dict[str, Any] = {
                "job_id": str(self.job.get("id") or ""), "notify": False}
            thread_id = target.get("thread_id")
            if thread_id:
                metadata["thread_id"] = str(thread_id)
            routes.append(_SlackRoute(
                adapter=adapter,
                chat_id=str(target["chat_id"]),
                metadata=metadata,
                status_key=f"cron:{self.job.get('execution_id') or self.job.get('id')}",
            ))
        return routes

    def _send_status(self, route: _SlackRoute, text: str) -> bool:
        from agent.async_utils import safe_schedule_threadsafe

        future = safe_schedule_threadsafe(
            route.adapter.send_or_update_status(
                route.chat_id, route.status_key, text, metadata=route.metadata),
            self.loop,
        )
        if future is None:
            return False
        try:
            result = future.result(timeout=15)
            return bool(getattr(result, "success", False))
        except Exception as exc:
            logger.debug("Cron Slack progress update failed: %s", exc)
            return False

    def _post_started(self) -> None:
        # Hold the lock across the send: finish() then cannot race past a late start
        # and leave an orphaned "running" message after the execution is terminal.
        with self._lock:
            if self._finished:
                return
            text = f"⏳ *{self.label}* is running…"
            for route in self._resolve_routes():
                if self._send_status(route, text):
                    self._routes.append(route)

    def finish(self, *, status: str, error: Optional[str] = None) -> None:
        with self._lock:
            if self._finished:
                return
            self._finished = True
            if self._timer is not None:
                self._timer.cancel()
            if not self._routes:
                return
            if status == "completed" and not error:
                text = f"✅ *{self.label}* finished."
            elif status in {"cancelled", "interrupted", "unknown"}:
                text = f"⏹ *{self.label}* stopped."
            else:
                # Deliberately exclude raw errors: cron's normal failure lane owns diagnostics.
                text = f"❌ *{self.label}* failed. See the job notice for details."
            for route in self._routes:
                self._send_status(route, text)

    def finish_from_execution(self) -> None:
        from cron.executions import get_execution

        record = get_execution(str(self.job.get("execution_id") or "")) or {}
        self.finish(
            status=str(record.get("status") or "unknown"),
            error=str(record.get("error")) if record.get("error") else None,
        )


def start_cron_slack_progress(
    job: dict, *, adapters: Any, loop: Any, enabled: bool, delay_seconds: float = 3.0,
) -> CronSlackProgress:
    return CronSlackProgress(
        job, adapters=adapters, loop=loop, enabled=enabled,
        delay_seconds=delay_seconds,
    ).start()
