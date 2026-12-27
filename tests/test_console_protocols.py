"""F01 清单约定。能力的真实行为由各自的控制、诊断和提交合同覆盖。"""

import json

from strider import control, diagnostics, pipelines
from strider.pipelines.receipt import MysqlReceiptStore
from strider.protocols import console_protocols


def test_joint_protocol_versions_and_native_capabilities():
    protocols = json.loads(json.dumps(console_protocols()))
    required = protocols.pop("required_capabilities")
    assert protocols == {
        "manifest_api_version": "strider.console/v1",
        "control_protocol_version": "3",
        "evidence_schema_version": "2",
        "storage_schema_version": "3",
        "redis_identity_schema_version": "1",
        "settlement_adapter_version": "2",
    }
    providers = {
        "control.create_run_once": (control.RunService.create_run_once,),
        "control.run_context": (control.RecoveryPlan, control.RunContext),
        "control.cooperation": (
            control.CooperationPlan.from_dict,
            control.RedisCooperation.prepare,
            control.RedisCooperation.settle,
        ),
        "control.admin_run_view": (control.AdminRunView, control.LocalExitProof, control.DockerExitProof),
        "diagnostics.queue_inventory": (diagnostics.queue_inventory,),
        "diagnostics.event_inventory": (diagnostics.event_inventory,),
        "diagnostics.task_inventory": (
            diagnostics.task_inventory,
            diagnostics.run_settlement,
            diagnostics.dispatch_inventory,
        ),
        "diagnostics.batch_settlement": (diagnostics.batch_settlement,),
        "pipelines.commit_evidence": (pipelines.resolve_commit_evidence, MysqlReceiptStore.read_commits),
    }
    assert required == list(providers)
    for name, entries in providers.items():
        for entry in entries:
            assert callable(entry) and entry.__module__.startswith("strider."), name


def test_editing_a_manifest_cannot_change_subsequent_declarations():
    original = json.dumps(console_protocols())
    draft = console_protocols()
    draft["control_protocol_version"] = "1"
    capabilities = draft["required_capabilities"]
    assert isinstance(capabilities, list)
    capabilities.clear()
    assert json.dumps(console_protocols()) == original


def test_docker_receipt_storage_v3_keeps_public_v2_and_reads_legacy_results():
    result = {"missing": [], "counter": 2**60 + 1, "delivery_status": "complete"}
    receipt = {"status": "succeeded", "exit_code": 0, "owner_epoch": 1, "run_result": result}
    record = control.RunRecord(
        run_id="probe", spider_name="sample", request_digest="a" * 64, owner_epoch=1,
        execution_backend="docker", execution_ref="docker:" + "b" * 64, terminal_receipt=receipt,
    )
    raw = control.RedisRunStore._encode_record(record)
    stored = json.loads(raw)
    assert "run_result" not in stored["terminal_receipt"]
    assert json.loads(stored["terminal_receipt"]["run_result_json"]) == result
    assert control.AdminRunView(control.RedisRunStore._decode_record(raw))["terminal_receipt"] == receipt

    # v2 保存嵌套对象，旧记录缺少结果时也不能补造交付事实。
    stored["terminal_receipt"] = dict(receipt)
    for with_result in (True, False):
        if not with_result:
            del stored["terminal_receipt"]["run_result"]
        legacy = control.RedisRunStore._decode_record(json.dumps(stored))
        assert control.AdminRunView(legacy)["terminal_receipt"] == stored["terminal_receipt"]
        assert legacy.exit_proof is None
