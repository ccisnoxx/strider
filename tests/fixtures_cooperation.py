"""真实本地 Worker 使用同一业务队列，分别记录工厂、投种和消费身份。"""

from strider.core.base_parser import BaseParser
from strider.core.legacy_adapter import LegacySpiderAdapter
from strider.network.request import Request
from strider.queue import RedisLeaseQueue


def cooperating(*, run_id, control_run_id, parameters, stop_event):
    queue = RedisLeaseQueue(f"demo:{run_id}", port=parameters["port"])
    client = queue.get_shared_redis_client()
    client.rpush(f"{run_id}:members", control_run_id)

    class Seeds(BaseParser):
        # seeder 解析首条请求时会等同伴消费，投种线程必须能同时产出下一条请求。
        thread_safe = True

        def start_requests(self):
            client.rpush(f"{run_id}:generators", control_run_id)
            if not client.blpop(f"{run_id}:release", timeout=5):
                raise RuntimeError("等待测试放行超时")
            for key in ("a", "b"):
                yield Request(f"https://example.invalid/{key}", request_id=key, auto_request=False)

        def parse(self, request, response):
            client.rpush(f"{run_id}:requests", request.request_id)
            if control_run_id == "consumer":
                client.rpush(f"{run_id}:consumed", request.request_id)
            elif not client.blpop(f"{run_id}:consumed", timeout=5):
                raise RuntimeError("同伴未参与消费")

    return LegacySpiderAdapter(
        Seeds(), spider_name="demo", run_id=run_id, queue=queue, queue_backend="redis",
        thread_count=1, pipelines=[], require_idempotent_sinks=True, keep_alive=False,
    )


cooperating.__strider_cooperation_binding__ = dict(binding_id="binding", snapshot_id="snapshot", seed_count=2)


def unique_ack(*, run_id, control_run_id, parameters, stop_event):
    queue = RedisLeaseQueue(f"demo:{run_id}", port=parameters["port"])
    client = queue.get_shared_redis_client()
    client.rpush(f"{run_id}:members", control_run_id)

    class RetryOnce(BaseParser):
        def start_requests(self):
            client.rpush(f"{run_id}:generators", control_run_id)
            if parameters["count"]:
                yield Request("https://example.invalid/retry", request_id="retry", auto_request=False)

        def parse(self, request, response):
            if client.rpush(f"{run_id}:attempts", control_run_id) == 1:
                raise RuntimeError("首次处理失败，应按原发布身份重领")

    return LegacySpiderAdapter(
        RetryOnce(), spider_name="demo", run_id=run_id, queue=queue, queue_backend="redis",
        thread_count=1, pipelines=[], require_idempotent_sinks=True, keep_alive=False,
    )


def empty_ack(**kwargs):
    return unique_ack(**kwargs)


unique_ack.__strider_cooperation_binding__ = dict(binding_id="binding", snapshot_id="snapshot", seed_count=1)
empty_ack.__strider_cooperation_binding__ = dict(binding_id="binding", snapshot_id="snapshot", seed_count=0)
