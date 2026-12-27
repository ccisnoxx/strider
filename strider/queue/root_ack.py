"""队列和分片协调器按发布身份核对父子请求与成功回执。"""

from contextlib import contextmanager
import inspect
import threading
from typing import Any, Callable, Iterator, Tuple


_child_call = threading.local()


@contextmanager
def legacy_child_call(owner: object, arguments: Tuple[object, ...], identity: str) -> Iterator[None]:
    """旧签名同步转调 super 时，只有同一对象和同一组输入可继承本次发布身份。"""
    previous = getattr(_child_call, "current", None)
    _child_call.current = (owner, arguments, identity)
    try:
        yield
    finally:
        _child_call.current = previous


def inherited_child_identity(owner: object, *arguments: object) -> str:
    current = getattr(_child_call, "current", None)
    if current and current[0] is owner and current[1] == arguments:
        return str(current[2])
    return ""


def accepts_queue_option(method: Callable[..., Any], key: str) -> bool:
    try:
        params = inspect.signature(method).parameters
    except (ValueError, TypeError):
        return False
    return key in params or any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())


def enqueue_bound_child(
    queue: Any, parent: str, child: str, payload: str, identity: str, **options: Any,
) -> int:
    """外层队列和物理分片分别按自己的签名传递同一个发布身份。"""
    enqueue: Callable[..., int] = queue.enqueue_child_with_progress
    if identity:
        if not accepts_queue_option(enqueue, "_root_identity"):
            with legacy_child_call(queue, (parent, child, payload, options.get("lease_token")), identity):
                return enqueue(parent, child, payload, **options)
        options["_root_identity"] = identity
    return enqueue(parent, child, payload, **options)


class RootAckChanged(Exception):
    """发布者读树期间已有成功或失败回执被核销，需重新取得发布权。"""


RELEASE_ROOT_ACKS_LUA = """
local n = 0
for i = 1, #ARGV, 2 do
    if redis.call('HGET', KEYS[1], ARGV[i]) == ARGV[i+1] then
        n = n + redis.call('HDEL', KEYS[1], ARGV[i])
    end
end
if n > 0 then redis.call('INCR', KEYS[2]) end
return n
"""
