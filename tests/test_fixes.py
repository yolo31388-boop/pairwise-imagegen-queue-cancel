"""六个线上问题修复点的行为测试。"""

import json

import pytest

import ai.imggenqueue as mod
from ai.imggenqueue import (
    CANCELLED,
    FAILED,
    QUEUED,
    RUNNING,
    SUCCEEDED,
    ImgGenQueue,
    build_imggenqueue,
)


class FakeClock:
    """可注入时钟，保证时间相关断言确定。"""

    def __init__(self, start: float = 1000.0) -> None:
        self.t = start

    def __call__(self) -> float:
        self.t += 1
        return self.t


def make_queue(tmp_path, n: int = 12, *, persistent: bool = False) -> ImgGenQueue:
    path = str(tmp_path / "queue.json") if persistent else None
    q = build_imggenqueue(
        [{"prompt": f"p{i}"} for i in range(1, n + 1)],
        queue_id="q1",
        max_concurrency=2,
        clock=FakeClock(),
        persist_path=path,
    )
    return q


def test_progress_is_per_task_not_one_global_spinner(tmp_path):
    """修复 1：12 个任务排队，界面能逐任务看到进度，spinner 只挂在跑的那个。"""
    q = make_queue(tmp_path, 12)
    running = q.start_next()  # 第 1 个开始跑

    views = mod.igq_task_list(q)
    assert [v["seq"] for v in views] == list(range(1, 13))
    spinner_rows = [v["seq"] for v in views if v["spinner"]]
    assert spinner_rows == [running.seq]
    assert views[0]["status"] == RUNNING
    assert views[1]["status"] == QUEUED and views[1]["position"] == 1

    q.progress(running.task_id, 40)
    views = mod.igq_task_list(q)
    assert views[0]["progress"] == 40
    assert views[1]["progress"] == 0

    rendered = mod.render_imggenqueue(q)
    assert rendered["spinner_task_id"] == running.task_id
    assert rendered["rows"][0]["spinner"] is True
    assert rendered["rows"][1]["spinner"] is False


def test_cancel_keeps_placeholder_and_does_not_reorder(tmp_path):
    """修复 2：取消第 5 个任务，占位保留；后面的任务不会跳到已完成。"""
    q = make_queue(tmp_path, 12)
    # 先让 1、2 跑完。
    for _ in range(2):
        t = q.start_next()
        q.succeed(t.task_id, f"img-{t.task_id}")

    result = mod.igq_cancel_slot(q, "batch-1-5")
    assert result["reclaimed_slot"] is True
    assert result["position_preserved"] is True
    assert result["moved_task_ids"] == []

    views = mod.igq_task_list(q)
    seq_order = [v["seq"] for v in views]
    assert seq_order == list(range(1, 13))
    assert next(v for v in views if v["seq"] == 5)["status"] == CANCELLED
    # 后面两个仍是排队，没有被错误推进到已完成。
    assert next(v for v in views if v["seq"] == 6)["status"] == QUEUED
    assert next(v for v in views if v["seq"] == 7)["status"] == QUEUED

    # 取消释放了并发槽：先把 3、4 跑完，再取下一个时应跳过 5 号占位。
    t3 = q.start_next()
    assert t3.seq == 3
    t4 = q.start_next()
    assert t4.seq == 4
    q.succeed(t3.task_id, "img-3")
    q.succeed(t4.task_id, "img-4")
    t6 = q.start_next()  # 跳过 5 号占位而不是顶上来
    assert t6.seq == 6


def test_retry_only_reenqueues_the_single_failed_task(tmp_path):
    """修复 3：批次中有失败任务，重试只重跑那一个，不整批重跑。"""
    q = make_queue(tmp_path, 4)
    outcomes = {}
    for _ in range(4):
        t = q.start_next()
        if t.seq == 2:
            q.fail(t.task_id, "upstream timeout")
            outcomes[t.task_id] = FAILED
        else:
            q.succeed(t.task_id, f"img-{t.seq}")
            outcomes[t.task_id] = SUCCEEDED

    before = {tid: t.to_dict() for tid, t in q.tasks.items()}
    result = mod.igq_retry_single(q, "batch-1-2")

    assert result["batch_rerun"] is False
    assert result["retried_only"] == "batch-1-2"
    assert set(result["untouched_task_ids"]) == {
        "batch-1-1",
        "batch-1-3",
        "batch-1-4",
    }
    assert q.tasks["batch-1-2"].status == QUEUED
    for tid in ("batch-1-1", "batch-1-3", "batch-1-4"):
        assert q.tasks[tid].to_dict() == before[tid]

    # 重试任务重新调度，成功后整批只有它跑了第二回。
    again = q.start_next()
    assert again.task_id == "batch-1-2"
    assert again.attempt == 2
    q.succeed(again.task_id, "img-2-retry")
    assert all(t.status == SUCCEEDED for t in q.tasks.values())


def test_results_are_returned_in_submission_order(tmp_path):
    """修复 4：结果按提交序号返回，和完成先后无关。"""
    q = make_queue(tmp_path, 5)
    # 故意让任务乱序完成。
    started = []
    for _ in range(2):
        started.append(q.start_next())
    # 第二个先完成。
    q.succeed(started[1].task_id, "img-2")
    q.succeed(started[0].task_id, "img-1")
    for _ in range(3):
        t = q.start_next()
        q.succeed(t.task_id, f"img-{t.seq}")

    rows = mod.igq_submit_order(q)
    assert [r["seq"] for r in rows] == [1, 2, 3, 4, 5]
    assert [r["result"] for r in rows] == [
        "img-1",
        "img-2",
        "img-3",
        "img-4",
        "img-5",
    ]


def test_queue_survives_page_reload_and_reconciles_running_task(tmp_path):
    """修复 5：页面关掉重开，队列从磁盘恢复，服务端对账推进运行中任务。"""
    q = make_queue(tmp_path, 3, persistent=True)
    t1 = q.start_next()
    q.progress(t1.task_id, 30)
    t2 = q.start_next()
    path = q.persist_path

    # 模拟页面关闭：进程内队列丢弃，重新从磁盘加载。
    reloaded = mod.load_imggenqueue(path)
    assert [t["seq"] for t in mod.igq_task_list(reloaded)] == [1, 2, 3]
    assert reloaded.tasks[t1.task_id].status == RUNNING
    assert reloaded.tasks[t2.task_id].status == RUNNING
    assert reloaded.tasks["batch-1-3"].status == QUEUED

    # 服务端实情：t1 已完成，t2 失败。
    actions = reloaded.reconcile(
        {
            t1.task_id: {"status": SUCCEEDED, "result": "img-1"},
            t2.task_id: {"status": FAILED, "error": "boom"},
        }
    )
    assert {a["action"] for a in actions} == {"succeeded", "failed"}
    assert reloaded.tasks[t1.task_id].status == SUCCEEDED
    assert reloaded.tasks[t2.task_id].status == FAILED

    # 落盘内容是合法 JSON 快照。
    with open(path, encoding="utf-8") as fh:
        data = json.load(fh)
    assert len(data["tasks"]) == 3


def test_billing_is_idempotent_across_duplicate_requests(tmp_path):
    """修复 6：同一幂等键的重复扣费请求只扣一次。"""
    q = make_queue(tmp_path, 3)
    t = q.start_next()  # 调度时已按 (task, attempt) 扣过一次
    key = t.charge_key
    assert len(q.charges) == 1

    # 已存在的键：再来请求全部命中去重，不会产生第二条扣费。
    billed = mod.igq_idempotent_billing(q, charge_key=key, task_id=t.task_id)
    assert billed["idempotent"] is True
    assert billed["retry"]["deduped"] is True
    assert billed["total_charges"] == 1

    # 全新键：首次真实扣费、第二次去重。
    fresh = "fresh-key-xyz"
    billed2 = mod.igq_idempotent_billing(
        q, charge_key=fresh, task_id=t.task_id, amount=5
    )
    assert billed2["idempotent"] is True
    assert billed2["first"]["deduped"] is False
    assert billed2["first"]["amount"] == 5
    assert billed2["retry"]["deduped"] is True

    # 再来 N 次重复请求，扣费记录不增加，总额不变。
    for _ in range(5):
        q.charge(key, t.task_id)
    metrics = mod.metrics_imggenqueue(q)
    assert metrics["charge_calls"] == 2
    assert metrics["billed_amount"] == 6  # 1（调度）+ 5（新键）

    # 重试产生新 attempt -> 新幂等键，允许且仅允许再扣一次。
    q.fail(t.task_id, "boom")
    q.retry(t.task_id)
    t2 = q.start_next()
    assert t2.charge_key != key
    assert mod.metrics_imggenqueue(q)["charge_calls"] == 3


def test_replay_rebuilds_identical_state(tmp_path):
    """事件溯源：回放事件日志得到的快照与原队列指纹一致。"""
    q = make_queue(tmp_path, 4)
    t1 = q.start_next()
    q.succeed(t1.task_id, "img-1")
    t2 = q.start_next()
    q.fail(t2.task_id, "timeout")
    q.retry(t2.task_id)
    q.cancel("batch-1-4")

    result = mod.replay_imggenqueue(q.audit_log())
    assert result["events_applied"] == len(q.audit_log())
    replayed = result["queue"]
    assert mod.determinism_imggenqueue(replayed)["fingerprint"] == (
        mod.determinism_imggenqueue(q)["fingerprint"]
    )


def test_validate_detects_broken_invariant(tmp_path):
    q = make_queue(tmp_path, 2)
    assert mod.validate_imggenqueue(q)["ok"] is True
    # 人为破坏：成功任务没有结果。
    t = q.start_next()
    t.status = SUCCEEDED
    t.result = None
    report = mod.validate_imggenqueue(q)
    assert report["ok"] is False
    assert any("成功任务缺少结果" in e for e in report["errors"])


def test_fallback_queue_keeps_working_in_memory(tmp_path):
    q = mod.fallback_imggenqueue(RuntimeError("disk full"))
    assert q.persistent is False
    assert q.fallback_reason == "disk full"
    q.submit_rows([{"prompt": "x"}])
    t = q.start_next()
    q.succeed(t.task_id, "img")
    assert mod.metrics_imggenqueue(q)["succeeded"] == 1
