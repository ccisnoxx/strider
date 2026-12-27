"""Strider 与 Console 联合清单的原生协议声明。"""


def console_protocols() -> dict[str, str | list[str]]:
    """返回独立的 protocols 段。Redis 身份和结算适配器版本由 Console 满足。

    只声明本包的对接合同，不探测部署状态或替代实际能力检查。
    """
    return {
        "manifest_api_version": "strider.console/v1",
        "control_protocol_version": "2",
        "evidence_schema_version": "2",
        "storage_schema_version": "2",
        "redis_identity_schema_version": "1",
        "settlement_adapter_version": "2",
        "required_capabilities": [
            "control.create_run_once",
            "control.run_context",
            "control.cooperation",
            "control.admin_run_view",
            "diagnostics.queue_inventory",
            "diagnostics.event_inventory",
            "diagnostics.task_inventory",
            "diagnostics.batch_settlement",
            "pipelines.commit_evidence",
        ],
    }
