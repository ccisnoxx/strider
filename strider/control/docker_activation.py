"""Docker 容器内只使用一次的激活通道。exec 从 stdin 传递信封，容器不落盘。"""

import hashlib
import json
import os
import socket
import sys
import time


def _address(launch: str) -> str:
    # 同一容器中，主进程与 exec 使用相同路径。启动标识沿用 Docker 的 strider.launch。
    return f"/tmp/strider-{launch}.sock"


def _remaining(deadline: float) -> float:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("Docker 激活超时")
    return remaining


def receive(launch: str, timeout: float) -> dict:
    address = _address(launch)
    deadline = time.monotonic() + timeout
    with socket.socket(socket.AF_UNIX) as server:
        server.bind(address)
        try:
            server.listen(1)
            server.settimeout(_remaining(deadline))
            conn, _ = server.accept()
            with conn:
                # 每次读使用同一截止时间，分段到达的数据不能延长激活窗口。
                data = bytearray()
                while True:
                    conn.settimeout(_remaining(deadline))
                    chunk = conn.recv(65536)
                    if not chunk:
                        break
                    data.extend(chunk)
                payload = json.loads(data)
        finally:
            os.unlink(address)
    if (
        time.monotonic() >= deadline or not isinstance(payload, dict)
        or not isinstance(payload.get("activation_token"), str)
        or hashlib.sha256(payload["activation_token"].encode()).hexdigest() != launch
    ):
        raise ValueError("Docker 激活信封与本次启动不符")
    return payload


def _deliver(launch: str, timeout: float) -> None:
    deadline = time.monotonic() + timeout
    data = sys.stdin.buffer.read()
    with socket.socket(socket.AF_UNIX) as client:
        # docker run 返回时，容器入口可能尚在导入模块。
        while True:
            try:
                client.settimeout(_remaining(deadline))
                client.connect(_address(launch))
                break
            except (FileNotFoundError, ConnectionRefusedError):
                time.sleep(min(0.02, _remaining(deadline)))
        client.settimeout(_remaining(deadline))
        client.sendall(data)


if __name__ == "__main__":
    _deliver(sys.argv[1], float(sys.argv[2]))
