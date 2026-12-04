import pytest
import ai.imggenqueue as mod

CASES = [
    ("igq_task_list", (1,)),
    ("igq_cancel_slot", (1,)),
    ("igq_retry_single", (1,)),
    ("igq_submit_order", (1,)),
    ("igq_persist_queue", (1,)),
    ("igq_idempotent_billing", (1,)),
    ("load_imggenqueue", (1,)),
    ("build_imggenqueue", (1,)),
    ("render_imggenqueue", (1,)),
    ("validate_imggenqueue", (1,)),
    ("metrics_imggenqueue", (1,)),
    ("audit_imggenqueue", (1,)),
    ("fallback_imggenqueue", (1,)),
    ("determinism_imggenqueue", (1,)),
    ("replay_imggenqueue", (1,)),
]

@pytest.mark.parametrize("fn_name,args", CASES)
def test_contract(fn_name, args):
    fn = getattr(mod, fn_name)
    assert fn(*args) is not None
