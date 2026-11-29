---
description: 提交并推送修改
---
请你查看除 `workspace/` 目录以外的所有变更，然后提交并推送到远端。如果变更文件较多，请仔细分析并合理拆分 commit。

执行顺序必须严格遵守：

1. 检查 `git status`、`git diff`、`git log --oneline -10`、当前分支和远端跟踪状态；不得修改或暂存 `workspace/` 变更。
2. 先按变更文件的性质判定类型，不要依赖固定的目录清单（目录结构可能调整）：
   - **代码变更**：任何会影响运行逻辑、行为或测试的变更，例如源码文件、脚本、测试、依赖与配置代码、构建/CI 脚本等（典型为 `.py` 等可执行/可编译文件，以及 `pyproject.toml`、CI workflow 之类的工程配置）。
   - **非代码变更**：不影响运行逻辑的文本类变更，例如 `docs/`、`investigation/` 研报与投研产出、`.opencode/` 的说明与命令、`README`、说明性 Markdown 等纯文档内容。
   - 混合变更时，分别按各自类型处理。
3. 若本次变更全部为非代码变更：**明确不做 `code-reviewer` 审查**，也不要机械地运行 `uv run ruff check .`、`uv run ruff format --check .`、`uv run pytest tests/`；只需自检变更内容的准确性、一致性与格式（如研报日期与文件名同步、链接有效、表格完整），然后直接进入第 5 步。
4. 若存在代码变更：将全部非 `workspace/` 变更交给 `code-reviewer` 子 agent 做全维度审查，并实测 `uv run ruff check .`、`uv run ruff format --check .`、`uv run pytest tests/`。对每条审查意见修复并补测试，或记录明确的不采纳理由；修复项和不采纳项必须再次交给同一 `code-reviewer` 讨论，直到达成一致。`investigation/` 文档类变更走 `.opencode/commands/investmentAnalysis/reviewAndFix.md` 闭环，不纳入 Code Review Gate。
5. 在无需代码审查（非代码变更已完成自检）或 Review Gate、Lint Gate、Test Coverage Gate 全部通过后，列出拟拆分的 commit、文件范围和命令，并停止等待用户明确确认；未确认前不得执行 `git add`、`git commit` 或 `git push`。
6. 获得确认后，按逻辑拆分并精确暂存非 `workspace/` 文件；使用中文 commit message 执行提交，检查 commit 内容后再推送到当前远端分支。
