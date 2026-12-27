"""从仓外用刚安装制品的 python -IB 执行，比较检出源码、归档和实装。"""

from hashlib import sha256
from importlib.metadata import distribution
from inspect import signature
import json
from pathlib import Path
import runpy
import subprocess
import sys
import sysconfig
import tarfile
import zipfile


ROOT = Path(__file__).resolve().parents[1]


def tree(package):
    return {
        path.relative_to(package.parent).as_posix(): path.read_bytes()
        for path in package.rglob("*")
        if path.is_file() and "__pycache__" not in path.relative_to(package).parts
    }


def archive_tree(artifact, version):
    if artifact.name == f"strider-{version}-py3-none-any.whl":
        with zipfile.ZipFile(artifact) as wheel:
            files = [(p.filename, wheel.read(p)) for p in wheel.infolist()
                     if p.filename.startswith("strider/") and not p.is_dir()]
    elif artifact.name == f"strider-{version}.tar.gz":
        with tarfile.open(artifact, "r:gz") as sdist:
            files = [(p.name.split("/", 1)[1], sdist.extractfile(p).read()) for p in sdist
                     if p.isfile() and p.name.startswith(f"strider-{version}/strider/")]
    else:
        raise ValueError(f"制品名与源码版本不符 {artifact.name}")
    if len(files) != len(dict(files)):
        raise ValueError("制品含重复框架路径")
    return dict(files)


def round_trip(control, **fields):
    record = control.RunRecord(run_id="run", spider_name="sample", **fields)
    return control.RunRecord.from_dict(json.loads(json.dumps(record.to_internal_dict())))


def check_native():
    # 复用独立于运行包的协议预期和九项原生入口清单，再按实际调用形状绑定。
    tests = runpy.run_path(str(ROOT / "tests/test_console_protocols.py"))
    tests["test_joint_protocol_versions_and_native_capabilities"]()
    tests["test_editing_a_manifest_cannot_change_subsequent_declarations"]()
    tests["test_docker_receipt_storage_v3_keeps_public_v2_and_reads_legacy_results"]()
    from strider import control, diagnostics, pipelines
    from strider.pipelines.receipt import MysqlReceiptStore
    from strider.protocols import console_protocols

    signature(control.RunService.create_run_once).bind(
        None, "run", "sample", {}, "a" * 64, recovery_plan=None,
        previous_control_run_id=None, cooperation=None,
    )
    for name in ("RunIdentityConflictError", "RunCreationUnconfirmedError",
                 "RecoveryRejectedError", "QuotaExceededError"):
        assert issubclass(getattr(control, name), Exception), name
    plan = control.RecoveryPlan(mode="checkpoint", binding_id="binding", snapshot_id="snapshot", seed_count=2)
    context = control.RunContext("run", "run", plan)
    group = control.CooperationPlan.from_dict({
        "runtime_run_id": "group", "seeder_id": "run", "consumer_ids": ["peer"],
        "binding_id": "binding", "snapshot_id": "snapshot", "seed_count": 1,
    })
    assert round_trip(control, request_digest="a" * 64).request_digest == "a" * 64
    restored = round_trip(control, run_context=context, seed_cursor=1, seed_complete=False)
    assert restored.run_context == context and restored.seed_cursor == 1 and restored.seed_complete is False
    assert round_trip(control, cooperation=group).cooperation == group
    owner = dict(owner_epoch=1, supervisor_id="sup", host_id="host", exit_code=0)
    for backend, proof_type, execution, observation in (
        ("local_process", control.LocalExitProof, dict(pid=1, process_birth_time=1.0, execution_ref="pid:1"),
         dict(source="local_process.poll", observed_at=2.0)),
        ("docker", control.DockerExitProof, dict(execution_ref="docker:" + "b" * 64),
         dict(source="docker.inspect", finished_at="2026-12-27T08:00:10.432Z", observed_at=1798444911.0)),
    ):
        fields = dict(run_id="run", **owner, **execution, **observation)
        proof = proof_type(**fields)
        record = round_trip(control, execution_backend=backend, exit_proof=proof, **owner, **execution)
        assert record.exit_proof == proof and control.AdminRunView(record)["exit_proof"] == fields
    signature(control.RedisCooperation).bind(None, None, group, {})
    signature(control.RedisCooperation.prepare).bind(None)
    signature(control.RedisCooperation.settle).bind(None, [])
    signature(diagnostics.queue_inventory).bind(None)
    signature(diagnostics.event_inventory).bind(None)
    signature(diagnostics.task_inventory).bind(None)
    signature(diagnostics.run_settlement).bind(None, "run")
    signature(diagnostics.dispatch_inventory).bind(None, "run")
    signature(diagnostics.batch_settlement).bind(None, batch_id="1", batch_epoch=1)
    signature(pipelines.resolve_commit_evidence).bind(None, None)
    signature(MysqlReceiptStore.read_commits).bind(None, "run", "sink")
    return console_protocols()


def verify(artifact):
    if not __debug__ or not sys.flags.isolated:
        raise RuntimeError("验包需要隔离解释器并启用断言，请使用 python -IB")
    source = tree(ROOT / "strider")
    version = source["strider/VERSION"].decode().strip()
    dist = distribution("strider")
    package = Path(sysconfig.get_path("purelib")).resolve() / "strider"
    assert dist.version == version, (dist.version, version)
    assert Path(dist.locate_file("strider")).resolve() == package, "未安装到当前环境"
    # pip 的本地文件安装记录须绑定入参整包，不能以同版号的其他文件替代。
    receipt = json.loads(dist.read_text("direct_url.json"))
    digest = sha256(artifact.read_bytes()).hexdigest()
    assert receipt["archive_info"]["hashes"]["sha256"] == digest, "实装来源与制品摘要不同"
    for kind, actual in (("归档", archive_tree(artifact, version)), ("实装", tree(package))):
        mismatch = sorted(n for n in source.keys() | actual.keys() if source.get(n) != actual.get(n))
        assert not mismatch, f"{kind}与源码不一致 {mismatch}"
    cli = Path(sysconfig.get_path("scripts")) / "strider"
    output = subprocess.check_output([sys.executable, "-IB", cli], text=True, cwd=package.parent)
    assert [s for s in output.splitlines() if s.startswith("Version:")] == [f"Version: {version}"]
    protocols = check_native()
    for name, module in sys.modules.copy().items():
        if name == "strider" or name.startswith("strider."):
            if origin := getattr(module, "__file__", None):
                assert Path(origin).resolve().is_relative_to(package), (name, origin)
    content = sha256()
    for path, data in sorted(source.items()):
        content.update(path.encode() + b"\0" + str(len(data)).encode() + b"\0" + data)
    print(json.dumps(dict(artifact=artifact.name, sha256=digest, version=version,
                          content_sha256="sha256:" + content.hexdigest(), file_count=len(source),
                          protocols=protocols, capabilities_verified=len(protocols["required_capabilities"]))))


if __name__ == "__main__":
    _, filename = sys.argv
    verify(Path(filename).resolve(strict=True))
