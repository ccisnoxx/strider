# Strider 维护指南

## 接手与排查

- 先查看 `git status --short` 和相关差异，保留已有修改及未跟踪文件。按[项目知识索引](.trellis/index.md)查阅当前任务涉及的文档。
- [重构交接](docs/refactoring-handoff.md)记录了当时的工作区和验证结果。文中提到的未提交实现已在 `1.0.0a7` 基线上分批提交。判断当前状态时，以实际检出的代码、测试和 Git 历史为准。
- 可靠性重构已收尾。根据明确需求、可复现的故障或实测瓶颈安排改动。交接文档中的剩余风险和性能取舍供排查时参考。

## 变更与验证

- 修改状态迁移前，先查[接口与恢复合同](docs/api-reference.md)，确认状态由谁写入、租约失效后谁能接手，以及哪些回执能证明提交完成。提交结果不明时，按对应协议核实后再决定是否重试。
- 修改跨库裁决或恢复路径时，保留各故障域的独立证据和逐步停写保证。优先回放相关故障，核对拒绝前已写入的步骤和接手后选定的唯一后继。
- 复用覆盖相同候选、环境和断言的验证结果，按实际影响补充回归与独立复核。记录跳过项和验证边界。发布前按[发布治理文档](docs/RELEASE_GOVERNANCE.md)核对门禁。
- 分别确认提交、推送、发布和部署的授权范围。提交前检查暂存差异，确保实现、必要测试和随包资源齐全。

## 本地工具

以下管理区适用于已安装 mini-trellis 的环境。未安装时，直接查阅上述仓库文档，用 Git 和项目现有脚本完成相应工作。共享维护说明写在管理区之外。

<!-- TRELLIS:START -->
# mini-trellis

Use relevant project knowledge before proposing a design, changing behavior or explaining how the project works. When the current context leaves a gap, open the relevant entry in `.trellis/index.md` or use `mini-trellis-session-insight` for project documents and earlier decisions. Check the source's conditions against the current task. Handle ordinary requests directly.

When the user confirms or corrects a project rule, save it once in the document that owns it unless asked not to save. Use `mini-trellis-remember` (`/mini-trellis:remember` in Claude Code and OpenCode) for ordinary knowledge and project descriptions. Use `mini-trellis-update-spec` for durable contracts and their indexes. Keep conditions, source and implementation status together. Update affected descriptions when behavior changes. Keep task-only decisions and progress in the original plan. A journal entry is optional even with an older guide. Record one on request or for a milestone or handoff worth finding by date. Work with no new knowledge needs no research or journal entry.

Use `mini-trellis-plan` to create a mini task (使用 mini 创建任务) or design a plan. Revise an existing plan at its original path. Use `mini-trellis-task` to find a plan, check its status, or carry out authorized work. A request to find or check a task is read-only.

When the user confirms a choice or changes a plan's scope, update the original plan with the decision and its authorization limits. Verify that each affected request can be followed by name or ID to its work, status and acceptance check. If implementation is also requested, save the decision before or with the first implementation edit and continue within the agreed scope.

Managed by mini-trellis. Edits outside this block are preserved.
<!-- TRELLIS:END -->
