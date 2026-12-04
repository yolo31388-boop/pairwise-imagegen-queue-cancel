# pairwise-imagegen-queue-cancel

## 领域

应用开发

## 主题

生成任务排队与取消

## 说明

取消按占位回收、重试按单任务、扣费按幂等键。

## 目录

- `ai/__init__.py`
- `ai/imggenqueue.py`：15 个待实现函数，当前全部抛出 `NotImplementedError`
- `tests/test_imggenqueue.py`：15 个参数化用例
- `conftest.py`：把仓库根目录加入 `sys.path`

## 运行

```bash
python -m pytest -q
```

初始状态：15 个用例全部失败。
