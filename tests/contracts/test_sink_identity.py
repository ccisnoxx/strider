"""有歧义的目标和长键不能改变原生写入的重试身份。"""

from strider.pipelines.receipt import _receipt_key, default_item_key, item_operation_key, native_idempotency_key
from strider.pipelines.sink_router import compute_chunk_digest, resolve_pipeline_id


def test_persisted_target_operation_and_receipt_vectors():
    class Target:
        pipeline_id = "a:b"

    assert resolve_pipeline_id(Target(), "c") == (
        "pid2_445efa118530dcab74b22fabf08837d55bc977fbf22ac5adce364852fadc8d89"
    )
    assert compute_chunk_digest("save", "t", (), "1", [{"id": 1}]) == "9db90985616412f5b77dbe96"
    raw = default_item_key("t", {"id": 1})
    assert raw == "8060e1a3a5f21d09f5770fa7e19615a9"
    key = item_operation_key(raw, "save")
    assert native_idempotency_key("r", "p", key) == "dcf3da8570331db0e5a20133d3a18c5ff6991ae2cedd6d79"
    assert native_idempotency_key("r", "p", key, target="c:a") == "f114c710cc839c1c58fa18e8a4840222dbfd83948ea409aa"
    assert _receipt_key("save:" + "z" * 80, "save") == "sav2:93d15bc1b33cec2f79f11f13d42e52db934eb35bca84e85d"
    assert item_operation_key(raw, "update", ("a,b",)) != item_operation_key(raw, "update", ("a", "b"))
