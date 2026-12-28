# Strider Release & Repository Governance Guide

本文档记录 `ccisnoxx/strider` 的 CI 质量门禁、受保护分支规则、Required Status Checks 与签名 Release Tag 规范。远端 GitHub 仓库配置变更需由仓库管理员显式执行（CI 自动化与本地脚本不会擅自修改远端保护策略）。

---

## 1. CI 质量门禁清单（`.github/workflows/workflow.yml`）

每次推送至 `master` 或发起 Pull Request 时，CI 自动执行以下 6 组独立门禁：

| Job 名称 | 覆盖范围 | 失败条件 |
|---|---|---|
| `test` (Python 3.10–3.13) | 自动化单元测试、Queue V2、Control Plane 与全部 FI-01 至 FI-25 故障注入套件 | 任一用例失败，或核心包语句覆盖率低于 `--cov-fail-under` 基线 |
| `mysql8-integration` | 真实 MySQL 8.0 事务、租约、批次行锁、旧派发与收据表身份迁移、进程强制中断后接管、`direct_takeover` 与 Redis 单机冷切换 | 任一集成用例失败 |
| `redis-cluster-integration` | 真实 3 节点 Redis Cluster（`FI-25` 跨槽分区、单槽 Lua、Control Plane，以及跨版本冷切换、回滚和再次升级） | 任一 Cluster 集成断言失败或出现 `CROSSSLOT` |
| `lint-and-wheel-clean-install` | Ruff 规则基线（`E9,F63,F7,F82,F401,F841`）+ wheel/sdist 隔离环境干净安装校验 | 任一 Ruff 报错，或 wheel/sdist 15 个 Lua 与检出源码清单或内容不符、模板或 LICENSE 缺失 |
| `typecheck` | `mypy` 核心 V2 协议与分布式模块类型检查（`pyproject.toml` `[tool.mypy]`） | 任一核心 V2 类型错误 |
| `security-audit` | `pip-audit` 扫描核心运行依赖已知 CVE | 发现未缓解的高危依赖漏洞 |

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

发布构件与部署切换分开执行。a5 部署遵循 [F01 冷切换合同](api-reference.md#f01-版本与冷切换)和[既有检查表](review3-preflight.md#计划升级与回滚)。
同一队列或 Outbox 命名空间禁止新旧版本混跑。异常接管测试通过不豁免排空、停写和备份。

正式版本（及 pre-release 灰度版本）发布应严格满足：

1. **版本一致性**：更新 `strider/VERSION` 并确保 `CHANGELOG` / Release Notes 明确标注各模块的交付语义（例如单分片 Queue 强原子、MySQL 事务型 Sink 同库幂等、普通 Sink at-least-once、完成墓碑有限窗口去重）。
2. **本地预检**。记录已获准交付的完整源码提交，独立干净检出该提交并核对版本。运行完整 CI 测试矩阵与 `ruff`、`mypy`、`pip-audit`。为本次构建指定空的独立目录 `OUT`，执行 `python -m build --no-isolation --outdir "$OUT" .`。分别隔离安装 wheel 和 sdist。按 [F01 合同](api-reference.md#f01-版本与冷切换) 核实 Git 来源、内容、整包、协议、能力和镜像一致性。保留精确文件名及摘要，只将该次验收的制品用于后续交付。
3. **GPG 或 SSH 签名 Tag**。以下为获准正式交付后的示例。先将 `CANDIDATE_COMMIT` 设为已验收的完整提交 ID，确认签名和目标提交一致后才可推送。未提交的工作树候选不执行此步骤。

   ```bash
   set -eu
   test "$(git rev-parse HEAD)" = "${CANDIDATE_COMMIT:?}"
   git tag -s "v1.0.0a5" "$CANDIDATE_COMMIT" -m "Release Strider v1.0.0a5"
   git tag -v "v1.0.0a5"
   test "$(git rev-parse 'v1.0.0a5^{commit}')" = "$CANDIDATE_COMMIT"
   git push origin "v1.0.0a5"
   ```

4. **GitHub Release 与构件校验和**。在预检阶段对 `OUT` 内的 `strider-1.0.0a5-py3-none-any.whl` 和 `strider-1.0.0a5.tar.gz` 生成与验收记录一致的 `SHA256SUMS.txt`。获准发布后只复核和上传这两个文件及校验和。

   ```bash
   set -eu
   cd "${OUT:?}"
   shasum -a 256 -c SHA256SUMS.txt
   gh release create "v1.0.0a5" strider-1.0.0a5-py3-none-any.whl strider-1.0.0a5.tar.gz SHA256SUMS.txt \
     --repo ccisnoxx/strider --verify-tag --prerelease --generate-notes
   ```
