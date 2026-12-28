"""在专用 Linux Docker Engine 上从检出目录和已验 wheel 重放 F01。

用法：python scripts/replay_docker.py dist/strider-*.whl /新目录/live.xml
需要 BuildKit。仅测试控制端挂载专用 daemon 的 docker CLI 与 socket。
"""

import argparse
from collections import Counter
from contextlib import ExitStack, contextmanager
from pathlib import Path
import os
import secrets
import shutil
import subprocess
import tempfile
import time
import xml.etree.ElementTree as ET


HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
REDIS = "redis:7.4.5-bookworm@sha256:90e7a336d044f1abc9e9dbc05d65566850896d11453bbd1dd0fb7e5059f0e8fb"
MYSQL = "mysql:8.4.6@sha256:869218921e61d6c3c89820955d63cca42971f0e3e6c1e2792247bbd944ebc6e9"


def docker(*args, **kwargs):
    return subprocess.run(["docker", *args], check=True, **kwargs)


def output(*args, env=None):
    return docker(*args, env=env, stdout=subprocess.PIPE, text=True).stdout.strip()


def verify_results(path):
    # 固定原实机 ID，按包含参数的完整名称核对，拒绝同数替换或跳过。
    expected = (HERE / "docker_cases.txt").read_text().splitlines()
    if len(expected) != 41 or len(set(expected)) != 41:
        raise ValueError("实机基准应包含 41 个不同的用例")
    cases = ET.parse(path).findall(".//testcase")
    actual = Counter(f"{case.attrib['classname']}::{case.attrib['name']}" for case in cases)
    missing = Counter(expected) - actual
    unexpected = actual - Counter(expected)
    failed = [case.attrib["name"] for case in cases
              if any(case.find(tag) is not None for tag in ("failure", "error", "skipped"))]
    if missing or unexpected or failed:
        raise RuntimeError(f"缺少 {missing}，多余或重复 {unexpected}，失败、出错或跳过 {failed}")


def build_image(wheel, tag):
    # 不把 .git、本机 dist 或工作目录里的其他制品交给 Docker。
    with tempfile.TemporaryDirectory() as tmp:
        context = Path(tmp)
        (context / "dist").mkdir()
        shutil.copyfile(wheel, context / "dist" / wheel.name)
        (context / "scripts").mkdir()
        for name in ("Dockerfile.replay", "docker_requirements.txt", "verify_distribution.py"):
            shutil.copyfile(HERE / name, context / "scripts" / name)
        for directory in ("tests", "strider"):
            shutil.copytree(ROOT / directory, context / directory,
                            ignore=shutil.ignore_patterns("__pycache__", ".pytest_cache", "*.pyc"))
        docker("build", "--progress=plain", "-t", tag, "-f", context / "scripts/Dockerfile.replay", context)


@contextmanager
def service(network, alias, image, probe, *options, env=None):
    instance = output("create", "--network", network, "--network-alias", alias, *options, image, env=env)
    try:
        with subprocess.Popen(["docker", "start", "-a", instance], stdout=subprocess.DEVNULL) as proc:
            try:
                for _ in range(180):
                    if proc.poll() is not None:
                        raise RuntimeError(f"{alias} 提前退出")
                    if subprocess.run(["docker", "exec", instance, *probe], stdout=subprocess.DEVNULL,
                                      stderr=subprocess.DEVNULL).returncode == 0:
                        break
                    time.sleep(.25)
                else:
                    raise TimeoutError(f"{alias} 未就绪")
                yield
            finally:
                if proc.poll() is None:
                    docker("stop", "--time", "20", instance)
                if proc.wait(timeout=30):
                    raise RuntimeError(f"{alias} 未正常退出")
    finally:
        docker("rm", "-fv", instance)


def remove_orphan_workers(image, runner, runner_id):
    # 测试端被强制终止时，pytest 的清理可能没有执行。镜像相同不足以证明归属。
    modes = {f"container:{runner}", f"container:{runner_id}"}
    workers = []
    for cid in output("ps", "-aq", "--no-trunc", "--filter", "label=strider.run_id").splitlines():
        ref, mode = output("inspect", "--format", "{{.Config.Image}} {{.HostConfig.NetworkMode}}", cid).split()
        if ref == image and mode in modes:
            workers.append(cid)
    if workers:
        docker("rm", "-fv", *workers)
    return workers


def run_tests(image, network, password, report):
    runner = network + "-runner"
    # Worker 与控制端共用回环 Redis 和 HTTP，业务依赖用同一私网中的 db 和 biz。
    container = output(
        "create", "--name", runner, "--network", network,
        "--mount", "type=bind,src=/usr/bin/docker,dst=/usr/bin/docker,readonly",
        "--mount", "type=bind,src=/var/run/docker.sock,dst=/var/run/docker.sock",
        "-e", "STRIDER_TEST_DOCKER_IMAGE=" + image,
        "-e", "STRIDER_TEST_DOCKER_NETWORK=container:" + runner,
        "-e", "STRIDER_TEST_G2_PASSWORD", "-e", "PYTEST_DISABLE_PLUGIN_AUTOLOAD=1",
        image, "python", "-B", "-m", "pytest", "-p", "no:cacheprovider", "--tb=short",
        "-qs", "--junitxml=/tmp/live.xml", "tests/test_docker_seed.py", "tests/test_docker_worker.py",
        "tests/test_control_exit_proof.py", "-k", "docker and not inspect and not local",
        env=dict(os.environ, STRIDER_TEST_G2_PASSWORD=password),
    )
    with ExitStack() as cleanup:
        cleanup.callback(docker, "rm", "-fv", container)
        try:
            result = subprocess.run(["docker", "start", "-a", container])
            docker("cp", container + ":/tmp/live.xml", report)
            result.check_returncode()
            verify_results(report)
        finally:
            docker("stop", container)
            orphans = remove_orphan_workers(image, runner, container)
        if orphans:
            raise RuntimeError(f"测试结束后残留 Worker，已回收 {orphans}")


def replay(wheel, report):
    if report.exists():
        raise FileExistsError(report)
    report.parent.mkdir(exist_ok=True, parents=True)
    network = "strider-replay-" + secrets.token_hex(8)
    password = secrets.token_urlsafe(32)
    with ExitStack() as stack:
        build_image(wheel, network)
        stack.callback(docker, "image", "rm", network)
        image = output("image", "inspect", "--format", "{{.Id}}", network)
        print("Docker replay", image, wheel.name, flush=True)
        docker("network", "create", "--internal", network)
        stack.callback(docker, "network", "rm", network)
        stack.enter_context(service(network, "biz", REDIS, ["redis-cli", "ping"]))
        stack.enter_context(service(
            network, "db", MYSQL, ["mysqladmin", "--protocol=tcp", "ping"],
            "--tmpfs", "/var/lib/mysql:rw", "-e", "MYSQL_ROOT_PASSWORD", "-e", "MYSQL_ROOT_HOST=%",
            env=dict(os.environ, MYSQL_ROOT_PASSWORD=password),
        ))
        run_tests(image, network, password, report)
    print("Docker 41/41 passed", report)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("report", type=Path)
    args = parser.parse_args()
    replay(args.wheel.resolve(strict=True), args.report.resolve())
