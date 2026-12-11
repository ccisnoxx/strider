# -*- coding: utf-8 -*-
"""
Created on {DATE}
---------
@summary: 爬虫入口
---------
@author: {USER}
"""

from strider import ArgumentParser

from spiders import *

def crawl_air():
    """
    AirSpider爬虫
    """
    spider = xxx.XXXSpider()
    spider.run_blocking()


def crawl_spider():
    """
    Spider爬虫
    """
    spider = xxx.XXXSpider(redis_key="xxx:xxx")
    spider.run_blocking()


def crawl_batch():
    """
    BatchSpider爬虫（默认统一 Runtime V2 内核）
    """
    spider = xxx_spider.XXXSpider(
        task_table="",  # mysql中的任务表
        batch_record_table="",  # mysql中的批次记录表
        batch_name="xxx(周全)",  # 批次名字
        batch_interval=7,  # 批次时间 天为单位 若为小时 可写 1 / 24
        task_keys=["id", "xxx"],  # 需要获取任务表里的字段名，可添加多个
        redis_key="xxx:xxxx",  # redis中存放request等信息的根key
        task_state="state",  # mysql中任务状态字段
    )
    spider.run_blocking()


if __name__ == "__main__":
    parser = ArgumentParser(description="xxx爬虫")

    parser.add_argument(
        "--crawl_air", action="store_true", help="AirSpider爬虫", function=crawl_air
    )
    parser.add_argument(
        "--crawl_spider", action="store_true", help="Spider爬虫", function=crawl_spider
    )
    parser.add_argument(
        "--crawl_batch", action="store_true", help="BatchSpider爬虫", function=crawl_batch
    )

    parser.start()

    # main.py作为爬虫启动的统一入口，提供命令行的方式启动多个爬虫，若只有一个爬虫，可不编写main.py
    # 将上面的xxx修改为自己实际的爬虫名
    # 查看运行命令 python main.py --help
    # 运行示例：python main.py --crawl_air / --crawl_spider / --crawl_batch

