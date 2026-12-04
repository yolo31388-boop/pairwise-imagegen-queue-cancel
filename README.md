# pairwise-imagegen-queue-cancel

## 领域

应用开发

## 主题

生成任务排队与取消

## 说明

取消按占位回收、重试按单任务、扣费按幂等键。

## 线上问题与修复对照

| # | 线上现象 | 修复方案 | 入口 |
|---|----------|----------|------|
| 1 | 12 张图全部排队，界面只有一个转圈，不知道第几个在跑 | 进度按任务列表：每个任务独立 `status/progress/position`，spinner 只挂在当前 `running` 的任务上 | `igq_task_list` / `render_imggenqueue` |
| 2 | 取消第 5 个任务后队列错乱，后面两个跳到已完成 | 取消按占位回收：槽位置 `CANCELLED` 但保留 `seq`，后续任务不前移、状态不被误推进；调度器跳过取消位 | `igq_cancel_slot` |
| 3 | 批次中有失败，重试把整批重跑 | 重试按单任务：只把指定失败任务重新排队，同批其他任务快照不变；新 attempt 派生新扣费键 | `igq_retry_single` |
| 4 | 结果按完成顺序排列，与提交顺序不一致 | 结果固定按 `(batch_id, seq)` 提交序号返回，与完成先后无关 | `igq_submit_order` |
| 5 | 关掉页面队列清空但服务端还在跑，额度重复扣 | 队列按持久化：快照（任务/事件/扣费）原子落盘，重开从磁盘恢复，`reconcile` 按服务端实情对账推进运行中任务 | `igq_persist_queue` / `load_imggenqueue` / `replay_imggenqueue` |
| 6 | 额度被重复扣 | 扣费按幂等键：键由 `(task_id, attempt)` 派生，重复请求返回首次记录并标记 `deduped`，绝不二次扣款 | `igq_idempotent_billing` |

## 模块结构

- `ai/imggenqueue.py`
  - `ImgTask`：任务实体，`seq` 为批次内永久占位序号
  - `ImgGenQueue`：线程安全队列，含事件溯源（`submitted/started/progress/succeeded/failed/cancelled/retried/charged`）、快照持久化（临时文件 + `os.replace` 原子写）、幂等扣费账本
  - 15 个公开入口（6 个修复点 + 9 个基础设施：构建/加载/渲染/校验/指标/审计/降级/确定性指纹/事件回放）
- `tests/test_imggenqueue.py`：15 个参数化契约用例
- `tests/test_fixes.py`：六个修复点的行为用例 + 回放/校验/降级用例
- `conftest.py`：把仓库根目录加入 `sys.path`

## 运行

```bash
python -m pytest -q
```

初始状态：15 个用例全部失败。实现后：24 个用例全部通过。
