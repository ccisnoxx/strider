"""容器内的真实 HTTP、队列和 MySQL 工厂。仅使用本轮私有服务。"""

import json
import os
import time

from redis import Redis

from strider import Item, RedisEventOutboxStore, Request
from strider.control import RecoveryPlan
from strider.core.base_parser import BaseParser
from strider.core.legacy_adapter import LegacySpiderAdapter
from strider.db.mysqldb import MysqlDB
from strider.pipelines.mysql_pipeline import MysqlPipeline
from strider.pipelines.receipt import MysqlReceiptStore
from strider.queue import RedisLeaseQueue


class Order(Item):
    __table_name__ = "orders"


def orders(*, run_id, parameters, stop_event, control_run_id=None, run_context=None):
    port = parameters.get("shared_port")
    client = Redis(host="127.0.0.1" if port else "biz", port=port or 6379, decode_responses=True)
    namespace = "demo:" + run_id
    queue = RedisLeaseQueue(namespace, redis_client=client)
    member = control_run_id or run_context.control_run_id
    scenario = parameters["scenario"]
    first = run_context is not None and run_context.previous_control_run_id is None
    client.rpush(run_id + ":calls", member)
    if run_context:
        client.rpush(run_id + ":contexts", json.dumps(run_context.to_dict()))

    class Orders(BaseParser):
        def start_requests(self):
            client.rpush(run_id + ":generators", member)
            if control_run_id:
                if not client.blpop(run_id + ":go", timeout=12):
                    raise TimeoutError("协作投种未获放行")
                if scenario == "empty":
                    return
            offset = run_context.resume_from if run_context else 0
            for number in (1, 2)[offset:]:
                client.rpush(run_id + ":generated", number)
                yield Request(f"http://127.0.0.1:{parameters['port']}/orders/{number}", request_id=str(number))
                if first and scenario != "consume_only" and number == 1:
                    # 第一个位置已确认。由测试端观察业务提交后中断真实容器。
                    if not client.blpop(run_id + ":resume", timeout=15):
                        raise TimeoutError("等待中断超时")

        def parse(self, request, response):
            number = int(response.text)
            assert str(number) == request.request_id
            client.rpush(run_id + ":requests", request.request_id)
            if control_run_id:
                client.sadd(run_id + ":participants", member)
                until = time.monotonic() + 8
                while client.scard(run_id + ":participants") != 2:
                    if time.monotonic() > until:
                        raise RuntimeError("同伴没有参与消费")
                    time.sleep(0.02)
                if number == 1 and scenario == "retry" and client.set(run_id + ":retry", member, nx=True):
                    raise RuntimeError("首个请求重试一次")
            yield Order(id=number, amount=number * 100)

    class Attempt(LegacySpiderAdapter):
        def run_blocking(self, *, seed=True):
            super().run_blocking(seed=seed)
            if first and scenario == "consume_only":
                raise RuntimeError("耗尽后中断，仅允许继续消费")

    db = MysqlDB(ip="db", user_name="root", user_pass=os.environ["STRIDER_TEST_G2_PASSWORD"], db=run_id)
    pipe = MysqlPipeline(db=db, target_table="orders", pipeline_id="main", insert_policy="strict")
    return Attempt(
        # 生成器会等待外部中断，独立解析器让消费线程仍可提交已投的第一条。
        Orders, use_parser_factory=True, spider_name="demo", run_id=run_id, run_context=run_context,
        queue=queue, queue_backend="redis",
        thread_count=1, keep_alive=False, require_idempotent_sinks=True,
        event_outbox=RedisEventOutboxStore(namespace, redis_client=client),
        pipelines=[pipe], receipt_store=MysqlReceiptStore(db),
    )


def empty(**kwargs):
    return orders(**kwargs)


orders.__strider_cooperation_binding__ = dict(binding_id="binding", snapshot_id="snapshot", seed_count=2)
empty.__strider_cooperation_binding__ = dict(binding_id="binding", snapshot_id="snapshot", seed_count=0)
orders.__strider_recovery_plans__ = tuple(
    RecoveryPlan(mode, "binding", "snapshot", 2)
    for mode in ("checkpoint", "consume_only", "deterministic_reseed")
)
