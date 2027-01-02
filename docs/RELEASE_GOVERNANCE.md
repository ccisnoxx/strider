# Strider Release & Repository Governance Guide

本文档记录 `ccisnoxx/strider` 的 CI 质量门禁、受保护分支规则、Required Status Checks 与签名 Release Tag 规范。远端 GitHub 仓库配置变更需由仓库管理员显式执行（CI 自动化与本地脚本不会擅自修改远端保护策略）。

---

## 1. CI 质量门禁清单（`.github/workflows/workflow.yml`）

所有以 `master` 为目标的 PR 均执行以下 6 组门禁，共 9 项必需检查。PR 不按路径过滤。`master` 的 `push` 按 `strider/VERSION` 和 `.github/workflows/**` 过滤，匹配任一路径即触发完整 CI。大型变更可能受 [GitHub 差异计算限制](https://docs.github.com/en/actions/reference/workflows-and-actions/workflow-syntax#git-diff-comparisons)影响，须核对实际运行记录。`workflow_dispatch` 保留完整手动运行入口。

| Job 名称 | 覆盖范围 | 失败条件 |
|---|---|---|
| `test` (Python 3.10–3.13) | 自动化单元测试、Queue V2、Control Plane 与全部 FI-01 至 FI-25 故障注入套件 | 任一用例失败，或核心包语句覆盖率低于 `--cov-fail-under` 基线 |
| `mysql8-integration` | 真实 MySQL 8.0 事务、租约、批次行锁、旧派发与收据表身份迁移、进程强制中断后接管、`direct_takeover` 与 Redis 单机冷切换 | 任一集成用例失败 |
| `redis-cluster-integration` | 真实 3 节点 Redis Cluster（`FI-25` 跨槽分区、单槽 Lua、Control Plane，以及跨版本冷切换、回滚和再次升级） | 任一 Cluster 集成断言失败或出现 `CROSSSLOT` |
| `lint-and-wheel-clean-install` | Ruff 规则基线（`E9,F63,F7,F82,F401,F841`）、wheel/sdist 隔离安装及 Docker Worker 41 项重放 | Ruff 报错、安装校验失败、Lua 文件数量不是 19 个或文件名、内容与源码不符、模板或 LICENSE 缺失或重放失败 |
| `typecheck` | `mypy` 核心 V2 协议与分布式模块类型检查（`pyproject.toml` `[tool.mypy]`） | 任一核心 V2 类型错误 |
| `security-audit` | `pip-audit` 扫描核心运行依赖已知 CVE | 发现未缓解的高危依赖漏洞 |

### 普通合并如何复用 PR 结果

- 合并前保持第 2 节的严格分支保护。核对当前 PR 头提交和最新 `master` 基线，确认本工作流的 `pull_request` 运行由 GitHub Actions 提供，9 项必需检查均为 `success`。
- 合并后由维护者核对 PR 运行实际检出的临时合并提交（见 Checkout 日志）与 `master` 最终合并提交。两者的 Git tree 和有序父提交（基线、PR 头）须一致，且工作流、环境、依赖和断言等验证条件等效。不能只比较运行记录中的 `head_sha`。满足条件时记录 PR 运行链接与合并提交，普通合并无需再跑一轮。
- 版本冻结和工作流变更必须核对 `master` 自身的完整 CI。其他合并如证据缺失、条件不符或已有 `master` 运行，也须核对该提交自身的 9 项成功结果。没有自动运行时，在 `master` 上用 `workflow_dispatch` 补跑同一工作流，核实实际分支、提交 ID 和源码树。分支移动导致目标不符时不得沿用。失败须先排查，不得以 PR 结果或另一次手动运行掩盖。

---

## 2. 推荐 Required Status Checks（`master` 分支保护）

建议在 GitHub 仓库为 `master` 分支开启保护并勾选以下必选检查：

- `test (3.10)`
- `test (3.11)`
- `test (3.12)`
- `test (3.13)`
- `mysql8-integration`
- `redis-cluster-integration`
- `lint-and-wheel-clean-install`
- `typecheck`
- `security-audit`

### 管理员可执行 `gh` 命令模板

> 请在确认具备仓库管理员权限后手动执行，不要在自动化流程中静默运行。

```bash
# 1. 为 master 开启分支保护与 Required Status Checks（单人维护可将 required_approving_review_count 设为 0；团队协作建议设为 1）
gh api \
  --method PUT \
  -H "Accept: application/vnd.github+json" \
  /repos/ccisnoxx/strider/branches/master/protection \
  --input - <<'EOF'
{
  "required_status_checks": {
    "strict": true,
    "checks": [
      {"context": "test (3.10)", "app_id": 15368},
      {"context": "test (3.11)", "app_id": 15368},
      {"context": "test (3.12)", "app_id": 15368},
      {"context": "test (3.13)", "app_id": 15368},
      {"context": "mysql8-integration", "app_id": 15368},
      {"context": "redis-cluster-integration", "app_id": 15368},
      {"context": "lint-and-wheel-clean-install", "app_id": 15368},
      {"context": "typecheck", "app_id": 15368},
      {"context": "security-audit", "app_id": 15368}
    ]
  },
  "enforce_admins": true,
  "required_pull_request_reviews": {
    "required_approving_review_count": 0,
    "dismiss_stale_reviews": true
  },
  "restrictions": null,
  "allow_force_pushes": false,
  "allow_deletions": false
}
EOF

# 可选（启用本地 GPG/SSH 提交签名后开启强制签名校验）：
# gh api --method POST -H "Accept: application/vnd.github+json" \
#   /repos/ccisnoxx/strider/branches/master/protection/required_signatures

# 2. 验证分支保护状态
gh api /repos/ccisnoxx/strider/branches/master/protection \
  --jq '{required_checks: [.required_status_checks.checks[].context], strict: .required_status_checks.strict, enforce_admins: .enforce_admins.enabled, pr_approvals: .required_pull_request_reviews.required_approving_review_count, force_push: .allow_force_pushes.enabled, deletions: .allow_deletions.enabled}'
```

---

## 3. 签名 Release Tag 与发布流程

发布构件与部署切换分开执行。部署遵循 [F01 冷切换合同](api-reference.md#f01-版本与冷切换)和[既有检查表](review3-preflight.md#计划升级与回滚)。
同一队列或 Outbox 命名空间禁止新旧版本混跑。异常接管测试通过不豁免排空、停写和备份。

正式版本和预发布均须满足以下要求。签名、推送标签和公开发布分别按授权执行。

1. **版本与源码冻结**。在版本分支更新 `strider/VERSION` 和发行说明，列明单分片队列原子性、MySQL 事务型 Sink 同库幂等、普通 Sink 至少一次交付及完成墓碑去重窗口。先确认本地和远端标签及 Release（含草稿）无冲突。将版本更新安排在最后一个冻结 PR，经必需检查和受保护的 `master` 合并后，核对最终提交的自动 `push` 工作流。若冻结后追加修复改变了候选提交，须重新冻结。仅当最终提交未触发自动运行时，按第 1 节在 `master` 补跑完整 CI。最终提交自身的 9 项作业须全部成功，记录完整提交 ID、源码树、触发事件、运行链接及结论。旧版、仅 PR、缺项、跳过或取消均不能放行。
2. **按最终提交复用 CI**。对照工作流、源码、依赖、服务版本、场景、断言和跳过项，记录对应作业及实际覆盖。等效的 Python 3.10–3.13、MySQL 8、Redis Cluster、Ruff、mypy、pip-audit 和 Docker Worker 41 项结果直接沿用，无需本地重跑。缺证或条件变化仅补验受影响项，补验不能豁免上述必需检查。CI 临时包仅证明该次构建。
3. **交付原件验收**。独立干净检出冻结提交，核对版本，在空的独立目录 `OUT` 构建一次交付原件（`python -m build --no-isolation --outdir "$OUT" .`）。对 wheel 和 sdist 生成 `SHA256SUMS.txt`。分别在隔离环境用 pip 从各自原件安装，用相应解释器执行 `python -IB scripts/verify_distribution.py <原件>`，保留整包来源、实装与归档内容、CLI、协议和能力报告。按 [F01](api-reference.md#f01-版本与冷切换) 从同一提交独立复建，核对 `strider/` 逐文件内容和摘要，不用复建包替换原件。记录构建条件、文件名、路径、摘要和实测文件数。
4. **Console 配对放行**。联合交付须用上述同一 wheel 完成候选准入、镜像核验和 G1–G3 联验。核对两仓输入、原件摘要、报告和限制，必验项未决不得签名。
5. **GPG 或 SSH 签名 Tag**。以下为 a6 首次签名示例。复核原件、发行说明和标签占用，将 `CANDIDATE_COMMIT` 设为已验收的完整提交 ID。

   ```bash
   set -eu
   test "$(git rev-parse HEAD)" = "${CANDIDATE_COMMIT:?}"
   git tag -s "v1.0.0a6" "$CANDIDATE_COMMIT" -m "Release Strider v1.0.0a6"
   git tag -v "v1.0.0a6"
   test "$(git rev-parse 'refs/tags/v1.0.0a6^{commit}')" = "$CANDIDATE_COMMIT"
   ```

   验签和解引用目标均正确且获准推送标签后，单独执行 `git push origin refs/tags/v1.0.0a6`。核对远端标签对象与本地一致、签名有效且目标为冻结提交。

6. **GitHub 预发布**。获准发布后，核对 `OUT` 三份原件与验收记录一致，`RELEASE_NOTES` 指向已核准说明的绝对路径。仅上传原件。

   ```bash
   set -eu
   cd "${OUT:?}"
   shasum -a 256 -c SHA256SUMS.txt
   gh release create "v1.0.0a6" strider-1.0.0a6-py3-none-any.whl strider-1.0.0a6.tar.gz SHA256SUMS.txt \
     --repo ccisnoxx/strider --verify-tag --prerelease --latest=false --notes-file "${RELEASE_NOTES:?}"
   ```

   确认非草稿、预发布、非 Latest，核对正文和标签。独立从公开地址下载三附件，逐一比对原件，用下载的校验和复核两包后再交 Console 复验。

中断后先查本地和远端标签、Release 及附件。仅复用验签、目标及来源均已核实的对象，在授权范围内补齐缺失步骤。冲突或字节不符即停，不移标签、不覆盖附件，需更换已发布制品时另定新版本。
