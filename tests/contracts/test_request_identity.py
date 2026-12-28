"""第三阶段留样。字面值独立于当前实现，保护零轮、重排与旧事件收据。"""

import pytest

from strider.core.events import compute_deterministic_event_id, compute_deterministic_event_key
from strider.core.serialization import compute_deterministic_child_request_id
from strider.core.task_dispatch import (
    compute_deterministic_dispatch_id,
    compute_deterministic_seed_request_id,
    compute_deterministic_task_request_id,
    compute_scoped_filtered_child_request_id,
    make_bounded_stable_key,
)
from strider.network.request import Request


@pytest.mark.parametrize("epoch,root,seed,dispatch,child,filtered", [
    (0, "req_d1a1387ceca5e8aec1f93e70af82ad03", "seed_4d164abf62d0bdf94f777e0e4115d197",
     "dsp_135880d826ddee5a2fa32e2649750758", "req_8eeadaec8c9460cfc09a5d40c298084b",
     "fp_4b0af17078baf0bae1c81890167aea7b"),
    (1, "req_f3bcda80991f2745d4290c7589606ff9", "seed_325bcbb5fad5d3d9e1add87e8306c568",
     "dsp_148d9bea3909033a337272a35f031e1e", "req_291f84a52e3a62508268a2843d921ec2",
     "fp_d450b93c853be554f4531517131bcf01"),
])
def test_task_and_child_vectors(epoch, root, seed, dispatch, child, filtered):
    req = Request("https://example.invalid/v", auto_request=False, parser_name="P")
    args = ("r", None, "mem:1")
    assert compute_deterministic_task_request_id(*args, "P", req, requeue_epoch=epoch) == root
    assert compute_deterministic_seed_request_id(*args, requeue_epoch=epoch) == seed
    assert compute_deterministic_dispatch_id(*args, f"t{epoch}") == dispatch
    assert compute_scoped_filtered_child_request_id(*args, epoch, "fp") == filtered
    assert compute_deterministic_child_request_id("r", "p", req, parent_generation="g" if epoch else "") == child
    req.request_id = "transport-only"
    assert compute_deterministic_task_request_id(*args, "P", req, requeue_epoch=epoch) == root
    assert compute_deterministic_task_request_id(*args, "P", req, 1, epoch) != root


def test_task_key_and_event_receipt_vectors():
    assert make_bounded_stable_key("mem", "x" * 160) == "mem:h:8a3f1db68d8482c719233aa28df42327"
    fields = dict(run_id="r", request_id="p", scope="items", event_type="custom",
                  handler_name="emit", payload={"x": 1})
    key = compute_deterministic_event_key(**fields, logical_index=1)
    assert key == "ek_81d9473708529858d287e5b23a66c4975769df13"
    assert compute_deterministic_event_id(key) == "evt_a8c0cdde337a7a677c5a409ccafe6247"
    assert compute_deterministic_event_key(**fields, logical_index=2) != key
