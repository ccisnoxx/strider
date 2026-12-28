"""复用第六轮与真实服务集成夹具，每例使用独立命名空间或表。"""

from test_mysql8_integration import mysql_test_cfg  # noqa: F401
from test_review3_stage1_queue import queue_redis  # noqa: F401
from test_review4_sink import mysql_sink_tables  # noqa: F401
from test_review6_leases import batch_source  # noqa: F401
from test_review6_results import backend  # noqa: F401
