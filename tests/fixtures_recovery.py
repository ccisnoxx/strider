"""F04 私有 Redis 子进程工厂，仅向指定运行的 Redis 列表记录观测。"""

import json

from strider.control import RecoveryPlan
from strider.core.base_parser import BaseParser
from strider.core.legacy_adapter import LegacySpiderAdapter
from strider.network.request import Request
from strider.queue import RedisLeaseQueue


def recovering(*, run_id, parameters, stop_event, run_context):
    queue = RedisLeaseQueue(f"demo:{run_id}", port=parameters["port"])
    client = queue.get_shared_redis_client()
    client.rpush(f"{run_id}:contexts", json.dumps(run_context.to_dict()))
    first = run_context.previous_control_run_id is None

    class Seeds(BaseParser):
        def start_requests(self):
            for key in ("a", "b")[run_context.resume_from:]:
                client.rpush(f"{run_id}:generated", key)
                yield Request(f"https://example.invalid/{key}", request_id=key, auto_request=False)
                if first and run_context.plan.mode != "consume_only":
                    raise RuntimeError("interrupt after a")

        def parse(self, request, response):
            client.rpush(f"{run_id}:requests", json.dumps([request.request_id, request.url]))

    class Attempt(LegacySpiderAdapter):
        def run_blocking(self, *, seed=True):
            super().run_blocking(seed=seed)
            if first and run_context.plan.mode == "consume_only":
                raise RuntimeError("interrupt after exhaustion")

    return Attempt(
        Seeds(), spider_name="demo", run_id=run_id, run_context=run_context,
        queue=queue, queue_backend="redis", thread_count=1, pipelines=[],
        require_idempotent_sinks=True, keep_alive=False,
    )


recovering.__strider_recovery_plans__ = tuple(
    RecoveryPlan(mode, "binding", "snapshot", 2)
    for mode in ("checkpoint", "consume_only", "deterministic_reseed")
)
