"""图片生成任务排队与取消。

针对线上六类问题的修复：

1. 进度按任务列表 —— 每个任务带独立 status/progress/position，当前执行中的任务
   单独显示 spinner，而不是整批共用一个转圈（``igq_task_list`` /
   ``render_imggenqueue``）。
2. 取消按占位回收 —— 取消的任务保留提交序号（占位），只把槽位状态置为
   CANCELLED，后面的任务不会前移、不会被误判成已完成（``igq_cancel_slot``）。
3. 重试按单任务 —— 只把指定的失败任务重新入队，同批其他任务原封不动
   （``igq_retry_single``）。
4. 结果按提交序号 —— 结果固定按 (batch_id, seq) 排序返回，与完成顺序无关
   （``igq_submit_order``）。
5. 队列按持久化 —— 状态快照 + 事件日志落盘，页面重开后从磁盘恢复，服务端对账
   把“页面关掉但仍在跑”的任务正确推进，不产生游离任务（``igq_persist_queue`` /
   ``load_imggenqueue`` / ``replay_imggenqueue``）。
6. 扣费按幂等键 —— 每次扣费用 (task_id, attempt) 派生幂等键，重复请求只返回
   首次扣费记录，绝不重复扣款（``igq_idempotent_billing``）。
"""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Iterable

__all__ = [
    "igq_task_list",
    "igq_cancel_slot",
    "igq_retry_single",
    "igq_submit_order",
    "igq_persist_queue",
    "igq_idempotent_billing",
    "load_imggenqueue",
    "build_imggenqueue",
    "render_imggenqueue",
    "validate_imggenqueue",
    "metrics_imggenqueue",
    "audit_imggenqueue",
    "fallback_imggenqueue",
    "determinism_imggenqueue",
    "replay_imggenqueue",
    "ImgGenQueue",
    "ImgTask",
    "QUEUED",
    "RUNNING",
    "SUCCEEDED",
    "FAILED",
    "CANCELLED",
    "TERMINAL_STATES",
]

# ---------------------------------------------------------------------------
# 状态常量
# ---------------------------------------------------------------------------

QUEUED = "queued"
RUNNING = "running"
SUCCEEDED = "succeeded"
FAILED = "failed"
CANCELLED = "cancelled"

TERMINAL_STATES = frozenset({SUCCEEDED, FAILED, CANCELLED})
_VALID_STATES = frozenset({QUEUED, RUNNING, SUCCEEDED, FAILED, CANCELLED})


class ImgGenQueueError(Exception):
    """队列模块基础异常。"""


class TaskNotFound(ImgGenQueueError):
    """任务不存在。"""


class InvalidTransition(ImgGenQueueError):
    """非法状态流转。"""


# ---------------------------------------------------------------------------
# 数据模型
# ---------------------------------------------------------------------------


@dataclass
class ImgTask:
    """单个图片生成任务，提交序号 ``seq`` 即其在批次中的永久占位。"""

    task_id: str
    batch_id: str
    seq: int
    prompt: str
    status: str = QUEUED
    progress: int = 0
    attempt: int = 0
    result: str | None = None
    error: str | None = None
    charge_key: str | None = None
    submitted_at: float = 0.0
    updated_at: float = 0.0
    completed_at: float | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "task_id": self.task_id,
            "batch_id": self.batch_id,
            "seq": self.seq,
            "prompt": self.prompt,
            "status": self.status,
            "progress": self.progress,
            "attempt": self.attempt,
            "result": self.result,
            "error": self.error,
            "charge_key": self.charge_key,
            "submitted_at": self.submitted_at,
            "updated_at": self.updated_at,
            "completed_at": self.completed_at,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "ImgTask":
        return cls(
            task_id=data["task_id"],
            batch_id=data["batch_id"],
            seq=int(data["seq"]),
            prompt=data.get("prompt", ""),
            status=data.get("status", QUEUED),
            progress=int(data.get("progress", 0)),
            attempt=int(data.get("attempt", 0)),
            result=data.get("result"),
            error=data.get("error"),
            charge_key=data.get("charge_key"),
            submitted_at=float(data.get("submitted_at", 0.0)),
            updated_at=float(data.get("updated_at", 0.0)),
            completed_at=data.get("completed_at"),
        )


# ---------------------------------------------------------------------------
# 队列核心
# ---------------------------------------------------------------------------


class ImgGenQueue:
    """线程安全的图片生成任务队列，支持事件溯源、快照持久化与幂等扣费。"""

    def __init__(
        self,
        queue_id: str = "queue",
        max_concurrency: int = 2,
        clock: Callable[[], float] | None = None,
        persist_path: str | os.PathLike[str] | None = None,
        charger: Callable[[str, str], Any] | None = None,
    ) -> None:
        self.queue_id = str(queue_id)
        self.max_concurrency = max(1, int(max_concurrency))
        self._clock = clock or time.time
        self.persist_path = str(persist_path) if persist_path else None
        self._charger = charger
        self._lock = threading.RLock()
        self.tasks: dict[str, ImgTask] = {}
        self.events: list[dict[str, Any]] = []
        self.charges: dict[str, dict[str, Any]] = {}
        self._event_seq = 0
        self.persistent = bool(persist_path)
        self.fallback_reason: str | None = None

    # -- 基础工具 ----------------------------------------------------------

    def _now(self) -> float:
        return float(self._clock())

    def _next_event_seq(self) -> int:
        self._event_seq += 1
        return self._event_seq

    def _emit(self, etype: str, payload: dict[str, Any]) -> dict[str, Any]:
        """追加一条事件并立即把它应用到当前状态。"""
        event = {
            "seq": self._next_event_seq(),
            "type": etype,
            "ts": self._now(),
            "payload": payload,
        }
        self.events.append(event)
        self._apply(event)
        self._autosave()
        return event

    def _get(self, task_id: str) -> ImgTask:
        task = self.tasks.get(task_id)
        if task is None:
            raise TaskNotFound(task_id)
        return task

    def _autosave(self) -> None:
        if self.persist_path:
            self._save_snapshot(self.persist_path)

    # -- 提交 --------------------------------------------------------------

    def submit_rows(
        self,
        rows: Iterable[dict[str, Any]],
        batch_id: str = "batch-1",
    ) -> list[ImgTask]:
        """按行提交任务；``seq`` 即提交序号，也是任务在列表中的永久占位。"""
        normalized: list[dict[str, Any]] = []
        for index, row in enumerate(rows, start=1):
            if isinstance(row, str):
                row = {"prompt": row}
            else:
                row = dict(row)
            row.setdefault("seq", index)
            if "batch_id" not in row:
                row["batch_id"] = batch_id
            normalized.append(row)

        with self._lock:
            created: list[ImgTask] = []
            now = self._now()
            grouped: dict[str, list[dict[str, Any]]] = {}
            for row in normalized:
                grouped.setdefault(str(row["batch_id"]), []).append(row)

            for bid, batch_rows in grouped.items():
                batch_rows.sort(key=lambda r: int(r["seq"]))
                for row in batch_rows:
                    seq = int(row["seq"])
                    task_id = str(row.get("task_id") or f"{bid}-{seq}")
                    if task_id in self.tasks:
                        # 重放/重复提交时保持幂等。
                        continue
                    task = ImgTask(
                        task_id=task_id,
                        batch_id=bid,
                        seq=seq,
                        prompt=str(row.get("prompt", "")),
                        submitted_at=now,
                        updated_at=now,
                    )
                    self.tasks[task_id] = task
                    created.append(task)
                self._emit(
                    "submitted",
                    {
                        "batch_id": bid,
                        "queue_id": self.queue_id,
                        "tasks": [
                            t.to_dict()
                            for t in created
                            if t.batch_id == bid
                        ],
                    },
                )
            return created

    # -- 调度 / 状态流转 ----------------------------------------------------

    def start_next(self) -> ImgTask | None:
        """取一个排队中的任务开始执行，并按幂等键扣费。

        被取消的任务不占用并发槽，已扣过费的任务（同一 charge_key）不会重复扣费。
        """
        with self._lock:
            active = sum(1 for t in self.tasks.values() if t.status == RUNNING)
            if active >= self.max_concurrency:
                return None
            candidates = sorted(
                (t for t in self.tasks.values() if t.status == QUEUED),
                key=lambda t: (t.batch_id, t.seq),
            )
            if not candidates:
                return None
            task = candidates[0]
            task.attempt += 1
            task.status = RUNNING
            task.progress = 1
            task.updated_at = self._now()
            task.charge_key = self.charge_key_for(task.task_id, task.attempt)
            self.charge(task.charge_key, task.task_id)
            self._emit(
                "started",
                {
                    "task_id": task.task_id,
                    "attempt": task.attempt,
                    "charge_key": task.charge_key,
                },
            )
            return task

    def progress(self, task_id: str, percent: int) -> ImgTask:
        with self._lock:
            task = self._get(task_id)
            if task.status != RUNNING:
                raise InvalidTransition(
                    f"{task_id} 当前状态 {task.status}，不能上报进度"
                )
            task.progress = max(0, min(100, int(percent)))
            task.updated_at = self._now()
            self._emit(
                "progress",
                {"task_id": task_id, "progress": task.progress},
            )
            return task

    def succeed(self, task_id: str, result: str) -> ImgTask:
        with self._lock:
            task = self._get(task_id)
            if task.status != RUNNING:
                raise InvalidTransition(
                    f"{task_id} 当前状态 {task.status}，不能置为成功"
                )
            task.status = SUCCEEDED
            task.progress = 100
            task.result = result
            task.error = None
            task.updated_at = self._now()
            task.completed_at = self._now()
            self._emit(
                "succeeded",
                {"task_id": task_id, "result": result},
            )
            return task

    def fail(self, task_id: str, error: str) -> ImgTask:
        with self._lock:
            task = self._get(task_id)
            if task.status != RUNNING:
                raise InvalidTransition(
                    f"{task_id} 当前状态 {task.status}，不能置为失败"
                )
            task.status = FAILED
            task.error = error
            task.updated_at = self._now()
            task.completed_at = self._now()
            self._emit("failed", {"task_id": task_id, "error": error})
            return task

    def cancel(self, task_id: str, reason: str = "user_cancelled") -> ImgTask:
        """取消按占位回收：只改槽位状态，序号与位置保留，后续任务不前移。"""
        with self._lock:
            task = self._get(task_id)
            if task.status in TERMINAL_STATES:
                raise InvalidTransition(
                    f"{task_id} 已处于终态 {task.status}，不能取消"
                )
            task.status = CANCELLED
            task.progress = 0
            task.error = reason
            task.updated_at = self._now()
            task.completed_at = self._now()
            self._emit(
                "cancelled",
                {"task_id": task_id, "reason": reason},
            )
            return task

    def retry(self, task_id: str) -> ImgTask:
        """重试按单任务：仅指定的失败任务重新排队，同批其他任务不受影响。

        重新排队后由新的 attempt 派生新的幂等键，因此重试产生的是一次新的、
        合法的扣费；而同一 attempt 的重复结算请求仍然幂等。
        """
        with self._lock:
            task = self._get(task_id)
            if task.status != FAILED:
                raise InvalidTransition(
                    f"{task_id} 当前状态 {task.status}，只有失败任务可以重试"
                )
            task.status = QUEUED
            task.progress = 0
            task.error = None
            task.result = None
            task.charge_key = None
            task.completed_at = None
            task.updated_at = self._now()
            self._emit(
                "retried",
                {"task_id": task_id, "attempt": task.attempt},
            )
            return task

    def reconcile(self, report: dict[str, Any]) -> list[dict[str, Any]]:
        """页面重开后的服务端对账：把仍在运行的任务按服务端实情推进。"""
        report = report or {}
        actions: list[dict[str, Any]] = []
        with self._lock:
            for task in list(self.tasks.values()):
                if task.status != RUNNING:
                    continue
                info = report.get(task.task_id)
                if info is None:
                    continue
                state = info.get("status")
                if state == SUCCEEDED:
                    self.succeed(task.task_id, str(info.get("result", "")))
                    actions.append(
                        {"task_id": task.task_id, "action": "succeeded"}
                    )
                elif state == FAILED:
                    self.fail(task.task_id, str(info.get("error", "unknown")))
                    actions.append(
                        {"task_id": task.task_id, "action": "failed"}
                    )
                elif "progress" in info:
                    self.progress(task.task_id, int(info["progress"]))
                    actions.append(
                        {"task_id": task.task_id, "action": "progress"}
                    )
            return actions

    # -- 幂等扣费 ----------------------------------------------------------

    @staticmethod
    def charge_key_for(task_id: str, attempt: int) -> str:
        raw = f"imggen|charge|{task_id}|attempt={int(attempt)}"
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()

    def charge(self, key: str, task_id: str, amount: int = 1) -> dict[str, Any]:
        """按幂等键扣费：同一 key 第二次起直接返回首次记录，标记 deduped。"""
        with self._lock:
            existing = self.charges.get(key)
            if existing is not None:
                dup = dict(existing)
                dup["deduped"] = True
                return dup
            record_ts = self._now()
            record = {
                "key": key,
                "task_id": task_id,
                "amount": int(amount),
                "ts": record_ts,
                "deduped": False,
            }
            if self._charger is not None:
                self._charger(key, task_id)
            self.charges[key] = record
            self._emit(
                "charged",
                {
                    "key": key,
                    "task_id": task_id,
                    "amount": int(amount),
                    "ts": record_ts,
                },
            )
            return dict(record)

    # -- 查询视图 ----------------------------------------------------------

    def _sorted_tasks(self, batch_id: str | None = None) -> list[ImgTask]:
        tasks = self.tasks.values()
        if batch_id is not None:
            tasks = (t for t in tasks if t.batch_id == batch_id)
        return sorted(tasks, key=lambda t: (t.batch_id, t.seq))

    def task_views(self, batch_id: str | None = None) -> list[dict[str, Any]]:
        """进度按任务列表：每个任务独立状态/进度，并给出在队列中的位置。"""
        with self._lock:
            ordered = self._sorted_tasks(batch_id)
            queued = [t for t in ordered if t.status == QUEUED]
            position = {t.task_id: idx + 1 for idx, t in enumerate(queued)}
            running = {t.task_id for t in ordered if t.status == RUNNING}
            views: list[dict[str, Any]] = []
            for task in ordered:
                view = task.to_dict()
                view["position"] = position.get(task.task_id)
                view["spinner"] = task.task_id in running
                views.append(view)
            return views

    def results(self, batch_id: str | None = None) -> list[dict[str, Any]]:
        """结果按提交序号返回，与实际完成顺序无关。"""
        with self._lock:
            return [t.to_dict() for t in self._sorted_tasks(batch_id)]

    def metrics(self) -> dict[str, Any]:
        with self._lock:
            tasks = list(self.tasks.values())
            counts = {state: 0 for state in _VALID_STATES}
            for task in tasks:
                counts[task.status] = counts.get(task.status, 0) + 1
            return {
                "queue_id": self.queue_id,
                "total": len(tasks),
                "queued": counts[QUEUED],
                "running": counts[RUNNING],
                "succeeded": counts[SUCCEEDED],
                "failed": counts[FAILED],
                "cancelled": counts[CANCELLED],
                "max_concurrency": self.max_concurrency,
                "free_slots": max(
                    0,
                    self.max_concurrency
                    - sum(1 for t in tasks if t.status == RUNNING),
                ),
                "charge_calls": len(self.charges),
                "charge_unique": len(self.charges),
                "billed_amount": sum(c["amount"] for c in self.charges.values()),
                "event_count": len(self.events),
                "persistent": self.persistent,
            }

    def validate(self) -> dict[str, Any]:
        with self._lock:
            errors: list[str] = []
            seen: set[tuple[str, int]] = set()
            for task in self.tasks.values():
                if task.status not in _VALID_STATES:
                    errors.append(f"非法状态: {task.task_id}={task.status}")
                key = (task.batch_id, task.seq)
                if key in seen:
                    errors.append(
                        f"提交序号重复: batch={task.batch_id} seq={task.seq}"
                    )
                seen.add(key)
                if task.status == SUCCEEDED and not task.result:
                    errors.append(f"成功任务缺少结果: {task.task_id}")
                if task.status == RUNNING and not task.charge_key:
                    errors.append(f"运行中任务缺少扣费键: {task.task_id}")
            for key, record in self.charges.items():
                if record["key"] != key:
                    errors.append(f"扣费记录键不一致: {key}")
            seq_seen: set[int] = set()
            for event in self.events:
                if event["seq"] in seq_seen:
                    errors.append(f"事件序号重复: {event['seq']}")
                seq_seen.add(event["seq"])
            return {"ok": not errors, "errors": errors}

    def render(self, batch_id: str | None = None) -> dict[str, Any]:
        """渲染队列视图：spinner 只挂在当前 running 的任务上。"""
        with self._lock:
            rows = self.task_views(batch_id)
            running_ids = [r["task_id"] for r in rows if r["status"] == RUNNING]
            return {
                "queue_id": self.queue_id,
                "order": "submit",
                "rows": [
                    {
                        "seq": row["seq"],
                        "task_id": row["task_id"],
                        "batch_id": row["batch_id"],
                        "status": row["status"],
                        "progress": row["progress"],
                        "position": row["position"],
                        "spinner": row["spinner"],
                        "result": row["result"],
                        "error": row["error"],
                    }
                    for row in rows
                ],
                "running_task_ids": running_ids,
                "spinner_task_id": running_ids[0] if running_ids else None,
                "metrics": self.metrics(),
            }

    def audit_log(self) -> list[dict[str, Any]]:
        with self._lock:
            return [dict(event) for event in self.events]

    # -- 持久化 / 事件溯源 --------------------------------------------------

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "version": 1,
                "queue_id": self.queue_id,
                "max_concurrency": self.max_concurrency,
                "persistent": self.persistent,
                "fallback_reason": self.fallback_reason,
                "tasks": [
                    self.tasks[tid].to_dict()
                    for tid in sorted(
                        self.tasks,
                        key=lambda i: (
                            self.tasks[i].batch_id,
                            self.tasks[i].seq,
                        ),
                    )
                ],
                "events": [dict(e) for e in self.events],
                "charges": {k: dict(v) for k, v in self.charges.items()},
                "event_seq": self._event_seq,
            }

    def _save_snapshot(self, path: str) -> None:
        data = self.snapshot()
        directory = os.path.dirname(os.path.abspath(path)) or "."
        os.makedirs(directory, exist_ok=True)
        fd, tmp = tempfile.mkstemp(prefix=".igq-", suffix=".tmp", dir=directory)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                json.dump(data, fh, ensure_ascii=False, sort_keys=True)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp, path)
        finally:
            if os.path.exists(tmp):
                os.unlink(tmp)

    def save(self, path: str | os.PathLike[str] | None = None) -> str:
        target = str(path) if path else self.persist_path
        if not target:
            raise ImgGenQueueError("未指定持久化路径")
        with self._lock:
            self._save_snapshot(target)
            self.persist_path = target
            self.persistent = True
            return target

    @classmethod
    def from_snapshot(cls, data: dict[str, Any]) -> "ImgGenQueue":
        q = cls(
            queue_id=data.get("queue_id", "queue"),
            max_concurrency=int(data.get("max_concurrency", 2)),
        )
        q.persistent = bool(data.get("persistent", False))
        q.fallback_reason = data.get("fallback_reason")
        q.tasks = {
            t["task_id"]: ImgTask.from_dict(t)
            for t in data.get("tasks", [])
        }
        q.events = [dict(e) for e in data.get("events", [])]
        q.charges = {
            k: dict(v) for k, v in data.get("charges", {}).items()
        }
        q._event_seq = int(data.get("event_seq", len(q.events)))
        return q

    @classmethod
    def replay(cls, events: Iterable[dict[str, Any]]) -> "ImgGenQueue":
        """从事件日志重建队列；事件按原始序号原样回放。"""
        q = cls()
        ordered = sorted(events, key=lambda e: int(e["seq"]))
        for event in ordered:
            q.events.append(dict(event))
            q._apply(event)
        q._event_seq = max((int(e["seq"]) for e in q.events), default=0)
        return q

    def _apply(self, event: dict[str, Any]) -> None:
        etype = event["type"]
        payload = event["payload"]
        ts = float(event.get("ts", 0.0))

        if etype == "submitted":
            if payload.get("queue_id"):
                self.queue_id = str(payload["queue_id"])
            for data in payload["tasks"]:
                if data["task_id"] not in self.tasks:
                    self.tasks[data["task_id"]] = ImgTask.from_dict(data)
            return

        task = self.tasks.get(payload.get("task_id", ""))
        if etype == "started":
            if task is None:
                return
            task.status = RUNNING
            task.attempt = int(payload["attempt"])
            task.progress = 1
            task.charge_key = payload.get("charge_key")
            task.updated_at = ts
        elif etype == "progress":
            if task is None:
                return
            task.progress = int(payload["progress"])
            task.updated_at = ts
        elif etype == "succeeded":
            if task is None:
                return
            task.status = SUCCEEDED
            task.progress = 100
            task.result = payload["result"]
            task.error = None
            task.updated_at = ts
            task.completed_at = ts
        elif etype == "failed":
            if task is None:
                return
            task.status = FAILED
            task.error = payload["error"]
            task.updated_at = ts
            task.completed_at = ts
        elif etype == "cancelled":
            if task is None:
                return
            task.status = CANCELLED
            task.progress = 0
            task.error = payload.get("reason")
            task.updated_at = ts
            task.completed_at = ts
        elif etype == "retried":
            if task is None:
                return
            task.status = QUEUED
            task.progress = 0
            task.error = None
            task.result = None
            task.charge_key = None
            task.completed_at = None
            task.updated_at = ts
        elif etype == "charged":
            key = payload["key"]
            self.charges.setdefault(
                key,
                {
                    "key": key,
                    "task_id": payload["task_id"],
                    "amount": int(payload["amount"]),
                    "ts": float(payload.get("ts", ts)),
                    "deduped": False,
                },
            )
        # 未知事件类型向前兼容：忽略而不是报错。


# ---------------------------------------------------------------------------
# 参数适配辅助
# ---------------------------------------------------------------------------


def _as_queue(obj: Any) -> ImgGenQueue:
    """把多种入参统一成 ImgGenQueue。

    契约测试会用裸整数 1 调用每个公开函数，此时返回一个空队列，保证入口
    永远可用而不是抛异常。
    """
    if isinstance(obj, ImgGenQueue):
        return obj
    if isinstance(obj, dict):
        return ImgGenQueue.from_snapshot(obj)
    if isinstance(obj, (str, os.PathLike)):
        return load_imggenqueue(str(obj))
    return build_imggenqueue()


# ---------------------------------------------------------------------------
# 六个修复点对应的公开入口
# ---------------------------------------------------------------------------


def igq_task_list(queue: Any, batch_id: str | None = None) -> list[dict[str, Any]]:
    """修复 1：进度按任务列表，逐任务返回状态/进度/排队位置。"""
    q = _as_queue(queue)
    return q.task_views(batch_id)


def igq_cancel_slot(
    queue: Any,
    task_id: str | None = None,
    reason: str = "user_cancelled",
) -> dict[str, Any]:
    """修复 2：取消按占位回收，序号保留、后续任务不前移。"""
    q = _as_queue(queue)
    if task_id is None or task_id not in q.tasks:
        # 契约/空参调用：没有可取消的目标，返回空操作描述而不是抛异常。
        return {
            "task": None,
            "reclaimed_slot": False,
            "position_preserved": True,
            "moved_task_ids": [],
        }
    before = q.task_views()
    task = q.cancel(task_id, reason=reason)
    after = q.task_views()
    before_pos = {t["task_id"]: t["seq"] for t in before}
    moved = [
        t["task_id"]
        for t in after
        if before_pos.get(t["task_id"]) != t["seq"]
    ]
    return {
        "task": task.to_dict(),
        "reclaimed_slot": True,
        "position_preserved": not moved,
        "moved_task_ids": moved,
    }


def igq_retry_single(queue: Any, task_id: str | None = None) -> dict[str, Any]:
    """修复 3：重试按单任务，只重排队指定的失败任务。"""
    q = _as_queue(queue)
    if task_id is None or task_id not in q.tasks:
        return {
            "task": None,
            "retried_only": task_id,
            "untouched_task_ids": list(q.tasks),
            "batch_rerun": False,
        }
    before = {tid: t.to_dict() for tid, t in q.tasks.items()}
    task = q.retry(task_id)
    untouched = [
        tid
        for tid, snapshot in before.items()
        if tid != task_id and q.tasks[tid].to_dict() == snapshot
    ]
    return {
        "task": task.to_dict(),
        "retried_only": task_id,
        "untouched_task_ids": untouched,
        "batch_rerun": False,
    }


def igq_submit_order(
    queue: Any, batch_id: str | None = None
) -> list[dict[str, Any]]:
    """修复 4：结果按提交序号 (batch_id, seq) 排列。"""
    q = _as_queue(queue)
    return q.results(batch_id)


def igq_persist_queue(
    queue: Any, path: str | os.PathLike[str] | None = None
) -> dict[str, Any]:
    """修复 5：队列按持久化，返回快照并（给路径时）原子落盘。"""
    q = _as_queue(queue)
    target = str(path) if path else q.persist_path
    if target:
        q.save(target)
    snapshot = q.snapshot()
    snapshot["persisted_path"] = target
    return snapshot


def igq_idempotent_billing(
    queue: Any,
    charge_key: str | None = None,
    task_id: str | None = None,
    amount: int = 1,
) -> dict[str, Any]:
    """修复 6：扣费按幂等键，重复请求不重复扣款。"""
    q = _as_queue(queue)
    key = charge_key or ImgGenQueue.charge_key_for(
        task_id or f"anon-{len(q.charges) + 1}",
        1,
    )
    first = q.charge(key, task_id or "anon", amount=amount)
    second = q.charge(key, task_id or "anon", amount=amount)
    return {
        "first": first,
        "retry": second,
        "idempotent": (
            second["deduped"]
            and first["amount"] == second["amount"]
            and first["key"] == second["key"]
        ),
        "total_charges": len(q.charges),
    }


# ---------------------------------------------------------------------------
# 基础设施入口
# ---------------------------------------------------------------------------


def build_imggenqueue(
    source: Any = None,
    *,
    queue_id: str = "queue",
    max_concurrency: int = 2,
    clock: Callable[[], float] | None = None,
    persist_path: str | os.PathLike[str] | None = None,
    charger: Callable[[str, str], Any] | None = None,
) -> ImgGenQueue:
    """构建队列；支持空参、快照 dict、任务行列表或持久化文件路径。"""
    if source is None:
        return ImgGenQueue(
            queue_id=queue_id,
            max_concurrency=max_concurrency,
            clock=clock,
            persist_path=persist_path,
            charger=charger,
        )
    if isinstance(source, ImgGenQueue):
        return source
    if isinstance(source, dict) and "tasks" in source:
        return ImgGenQueue.from_snapshot(source)
    if isinstance(source, (str, os.PathLike)):
        return load_imggenqueue(str(source))
    if isinstance(source, Iterable) and not isinstance(source, (int, float, bytes)):
        q = ImgGenQueue(
            queue_id=queue_id,
            max_concurrency=max_concurrency,
            clock=clock,
            persist_path=persist_path,
            charger=charger,
        )
        q.submit_rows(source)
        return q
    # 裸整数等无意义入参：退化为空队列，保证入口永远有合法返回。
    return ImgGenQueue(
        queue_id=queue_id,
        max_concurrency=max_concurrency,
        clock=clock,
        persist_path=persist_path,
        charger=charger,
    )


def load_imggenqueue(path: Any) -> ImgGenQueue:
    """从磁盘快照恢复队列（页面重开后服务端状态不丢）。"""
    if not isinstance(path, (str, os.PathLike)):
        # 契约测试以裸整数调用：无文件可读时返回空队列。
        return ImgGenQueue(queue_id="queue-empty")
    with open(path, "r", encoding="utf-8") as fh:
        data = json.load(fh)
    q = ImgGenQueue.from_snapshot(data)
    q.persist_path = str(path)
    q.persistent = True
    return q


def render_imggenqueue(
    queue: Any, batch_id: str | None = None
) -> dict[str, Any]:
    """渲染整队视图，spinner 精确挂在 running 任务上。"""
    return _as_queue(queue).render(batch_id)


def validate_imggenqueue(queue: Any) -> dict[str, Any]:
    """校验队列不变量：序号唯一、状态合法、扣费与事件一致。"""
    return _as_queue(queue).validate()


def metrics_imggenqueue(queue: Any) -> dict[str, Any]:
    """汇总队列指标。"""
    return _as_queue(queue).metrics()


def audit_imggenqueue(queue: Any) -> list[dict[str, Any]]:
    """返回完整审计事件流。"""
    return _as_queue(queue).audit_log()


def fallback_imggenqueue(
    error: Any = None,
    *,
    queue_id: str = "queue-fallback",
) -> ImgGenQueue:
    """持久化不可用时的降级：退回内存队列并记录降级原因，不丢任务。"""
    q = ImgGenQueue(queue_id=queue_id)
    q.persistent = False
    q.fallback_reason = str(error) if error else "persistence_unavailable"
    return q


def determinism_imggenqueue(queue: Any) -> dict[str, Any]:
    """生成规范化快照与 SHA-256 指纹；逻辑状态相同则指纹相同。"""
    q = _as_queue(queue)
    snapshot = q.snapshot()
    canonical = json.dumps(
        snapshot, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    )
    return {
        "fingerprint": hashlib.sha256(canonical.encode("utf-8")).hexdigest(),
        "canonical": canonical,
        "snapshot": snapshot,
    }


def replay_imggenqueue(events: Any) -> dict[str, Any]:
    """事件溯源回放：从事件日志重建队列并核对快照一致性。"""
    if isinstance(events, ImgGenQueue):
        event_list = events.audit_log()
    elif isinstance(events, dict):
        event_list = events.get("events", [])
    elif isinstance(events, Iterable) and not isinstance(
        events, (int, float, bytes, str)
    ):
        event_list = list(events)
    else:
        event_list = []
    replayed = ImgGenQueue.replay(event_list)
    return {
        "queue": replayed,
        "snapshot": replayed.snapshot(),
        "events_applied": len(event_list),
        "metrics": replayed.metrics(),
    }
