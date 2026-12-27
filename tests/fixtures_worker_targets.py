# -*- coding: utf-8 -*-
"""Importable worker targets used by P2-1 isolated subprocess tests."""

import json
import os
from pathlib import Path


def quick_run_target(*, run_id, parameters, stop_event):
    """Writes PID and run metadata into parameters['output_file'] and exits cleanly."""
    output_file = Path(parameters["output_file"])
    payload = {
        "run_id": run_id,
        "pid": os.getpid(),
        "tag": parameters.get("tag"),
    }
    output_file.write_text(json.dumps(payload), encoding="utf-8")
    return None


def counted_run_target(*, run_id, parameters, stop_event):
    """每次真实执行追加一行，使重复激活不会被覆盖。"""
    with Path(parameters["output_file"]).open("a", encoding="utf-8") as output:
        output.write(json.dumps({"run_id": run_id, "pid": os.getpid()}) + "\n")


class _GracefulLongRunner:
    def __init__(self, *, run_id, parameters, stop_event):
        self.run_id = run_id
        self.ready_file = Path(parameters["ready_file"])
        self.cleanup_file = Path(parameters["cleanup_file"])
        self.stop_event = stop_event

    def stop(self):
        self.stop_event.set()

    def run_blocking(self):
        self.ready_file.write_text(str(os.getpid()), encoding="utf-8")
        # Wait until SIGTERM triggers stop_event (bounded to avoid orphan hang)
        self.stop_event.wait(timeout=15.0)

    def close(self):
        self.cleanup_file.write_text(
            json.dumps({"run_id": self.run_id, "pid": os.getpid(), "cleaned": True}),
            encoding="utf-8",
        )


def graceful_sigterm_target(*, run_id, parameters, stop_event):
    return _GracefulLongRunner(
        run_id=run_id, parameters=parameters, stop_event=stop_event
    )


def docker_orders(*, run_id, parameters, stop_event):
    """真实 Docker Worker 用例。两个外部可观测的等待点分别在投种前和回执前。"""
    from redis import Redis

    from strider import Item, RedisEventOutboxStore, Request, Spider
    from strider.db.mysqldb import MysqlDB
    from strider.pipelines.mysql_pipeline import MysqlPipeline
    from strider.pipelines.receipt import MysqlReceiptStore
    from strider.queue import RedisLeaseQueue

    class Order(Item):
        __table_name__ = "orders"

    class Orders(Spider):
        name = "orders"

        def start_requests(self):
            if not client.blpop("resume:" + run_id, timeout=15):
                raise TimeoutError("未收到开始投种指令")
            for number in (1, 2):
                yield Request(f"http://127.0.0.1:{parameters['port']}/orders/{number}")

        def parse(self, request, response):
            number = int(response.text)
            yield Order(id=number, amount=number * 100)

    client = Redis(host="biz", decode_responses=True)
    client.incr("calls:" + run_id)
    assert parameters["frozen"] == [[], 2**60 + 1]
    db = MysqlDB(ip="db", user_name="root", user_pass=os.environ["STRIDER_TEST_G2_PASSWORD"], db=run_id)
    pipeline = MysqlPipeline(db=db, target_table="orders", pipeline_id="main", insert_policy="strict")
    worker = Orders.as_runtime_adapter(
        run_id=run_id, thread_count=1, keep_alive=False, queue=RedisLeaseQueue(run_id, redis_client=client),
        event_outbox=RedisEventOutboxStore(run_id, redis_client=client), pipelines=[pipeline],
        receipt_store=MysqlReceiptStore(db),
    )
    worker.pipeline = pipeline
    if parameters["interrupt"]:
        worker.run_blocking()
        client.set("committed:" + run_id, "1")
        stop_event.wait(15)
        raise TimeoutError("等待外部中断超时")
    return worker


def exit_during_factory(*, run_id, parameters, stop_event):
    """模拟参数解析器在工厂返回前退出。"""
    raise SystemExit(2)
