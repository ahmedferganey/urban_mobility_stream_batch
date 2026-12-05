# Use Spec Kit to build your Nile University Big Data project

Prepared 5 December 2026. Commands checked against the official documentation linked at the end. This guide uses Ubuntu and **Cursor**, which you have used before. A VS Code + GitHub Copilot alternative is included.

## 1. Understand what runs where

GitHub stores your code and supports collaboration. Spec Kit structures the development work. Your coding agent reads the specifications and writes code. Docker Compose runs the project's HDFS, Spark, Kafka, and Flink services.

You do not upload a Markdown file to GitHub and expect Spec Kit to start automatically. Open the repository in your coding agent and invoke the Spec Kit steps there.

| Place | What you enter |
| --- | --- |
| Ubuntu terminal | `uv`, `specify`, `git`, `gh`, and `docker compose` commands |
| Cursor AI chat | `/speckit-constitution`, `/speckit-specify`, `/speckit-plan`, etc. |
| GitHub website | Review commits, pull requests, and CI results |

Current Cursor and default Copilot integrations expose hyphenated commands such as `/speckit-plan`. Some older tutorials and reference pages use `/speckit.plan`. Use the commands shown by your installed agent; do not mix old installation flags with the current workflow.

## 2. Know which file does what

| File | Purpose |
| --- | --- |
| Root `plan.md` provided here | Detailed project brief and proposed engineering decisions; input to your agent |
| `requirements/assignment-source.md` provided here | Readable extraction of your assignment |
| `SPEC_KIT_GITHUB_GUIDE.md` | These setup instructions and project-specific prompts |
| Generated `spec.md` | What the pipeline must do and how acceptance is judged |
| Generated feature `plan.md` | Technical design produced by Spec Kit |
| Generated `tasks.md` | Ordered implementation checklist |
| `.specify/memory/constitution.md` | Project-wide engineering principles |

Keep the root brief separate from the generated feature plan. Use the actual feature directory printed by Spec Kit; do not assume its name. Current Spec Kit tracks the active feature in `.specify/feature.json`. Changing a Git branch alone does not change the active feature. For this guide, use one comprehensive pipeline specification with phased tasks to keep dependencies clear.

## 3. Check your Ubuntu tools

**Terminal:**

```bash
git --version
python3 --version
docker --version
docker compose version
```

If Git, curl, unzip, or GitHub CLI are missing, install them:

```bash
sudo apt update
sudo apt install -y git curl unzip gh
```

Your existing Docker installation can be reused. Spec Kit setup can proceed before Docker is available, but Phase 0 cannot pass until Docker and Compose work.

Use an installed, signed-in coding agent capable of editing files and running terminal commands. This guide assumes your Cursor account already has suitable agent access. GitHub repository access and AI-agent access are separate.

## 4. Install uv and Spec Kit

Skip uv installation if `uv --version` already works.

**Terminal:**

```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
```

Open a new terminal so the installer's PATH changes take effect. Then:

```bash
uv --version
uv python install 3.12
uv tool install --python 3.12 specify-cli
uv tool update-shell
```

Open another terminal if `specify` is not yet on PATH:

```bash
specify version
specify init --help
```

Spec Kit currently requires Python 3.11+. The isolated Python 3.12 tool environment above does not replace Ubuntu's Python and does not conflict with the planned Python 3.10 PyFlink containers.

This uses Spec Kit's official PyPI distribution. For reproducibility, record the version reported by `specify version` in your repository; teammates can install that exact version with `uv tool install --python 3.12 'specify-cli==VERSION'`, replacing `VERSION`. A pinned source installation is also documented in the official installation guide.

If you already installed an old version with uv and `--integration` is unavailable, deliberately update it:

```bash
uv tool install --force --python 3.12 specify-cli
specify version
```

Do not install a second copy using a different package manager to fix a PATH problem.

## 5. Create your local project — new project route

**Terminal:**

```bash
mkdir -p ~/Projects
cd ~/Projects
specify init nile-bike-share --integration cursor-agent --script sh
cd nile-bike-share
```

The integration name for Cursor is `cursor-agent`. For a fresh project using VS Code + GitHub Copilot instead, substitute this initialization command:

```bash
specify init nile-bike-share --integration copilot --script sh
```

Run only the initialization command for your chosen editor. Current Spec Kit supports managing multiple integrations later; you do not need that complexity to start.

Download and extract `Nile_BigData_SpecKit_Package.zip` from this conversation into the repository root. For example, if the download is in `~/Downloads`:

```bash
unzip ~/Downloads/Nile_BigData_SpecKit_Package.zip -d .
ls -l plan.md SPEC_KIT_GITHUB_GUIDE.md requirements/assignment-source.md
```

Open the folder with Cursor's **Open Folder** command. If Cursor's shell command is installed:

```bash
cursor .
```

For VS Code, use **Open Folder** or `code .`, then open Copilot Chat in Agent mode. In either editor, open `plan.md` and check that the file appears in the same workspace as `.specify`.

## 6. Alternative: use an existing GitHub project

Skip this section if you completed the new-project route. Do not create a second repository just to add Spec Kit to existing work.

Clone the existing repository or open its existing local checkout:

```bash
git clone https://github.com/YOUR_USERNAME/YOUR_REPOSITORY.git
cd YOUR_REPOSITORY
git status
```

Replace the uppercase placeholders. Commit or back up existing changes after inspecting them. Initialize interactively inside that folder:

```bash
specify init --here --integration cursor-agent --script sh
```

Read the merge warning and review the resulting diff. Do not use `--force` merely to avoid inspecting changes. Copy the planning package into the checkout, preserving any existing root plan under a distinct name if necessary, and update the prompts accordingly.

If Spec Kit is already initialized, inspect its version/integration first. Adding Cursor to an existing current Spec Kit setup uses `specify integration install cursor-agent`; repeating initialization is not required.

## 7. Prepare Git and protect generated data

For the **new-project route**, initialize version control if Spec Kit did not already create it:

```bash
git init -b main
```

Configure commit identity for this repository, using your own verified or GitHub-provided no-reply email:

```bash
git config user.name "Ahmed Ferganey"
git config user.email "YOUR_GITHUB_EMAIL"
```

Append these entries to `.gitignore` using your editor; preserve any entries already present:

```gitignore
.env
.env.*
!.env.example
.venv/
__pycache__/
*.py[cod]
.pytest_cache/
data/
volumes/
downloads/
checkpoints/
savepoints/
reports/runtime/
dist/
*.zip
*.jar
```

Keep Spec Kit configuration and generated specifications under version control. Do not blanket-ignore `.specify`, `.cursor`, or `.github`; inspect their contents and commit the project instructions needed by teammates. Small hand-built fixtures should live under `tests/fixtures/`, not the ignored `data/` directory. Curated results can live under `reports/<run_id>/`; inspect size before committing them.

**Terminal:**

```bash
git status --short
git add .
git diff --cached --stat
git diff --cached
git commit -m "Add assignment brief and Spec Kit setup"
```

Review before committing: no credentials, raw archives, data volumes, or multi-GB outputs. If the new checkout's branch is not `main`, rename it with `git branch -M main`. Do not rename an established team's branch as part of the existing-project route.

## 8. Create and push the GitHub repository

For a **new** repository, authenticate with the GitHub CLI:

```bash
gh auth login --hostname github.com --git-protocol https --web
gh auth setup-git
gh auth status
```

Complete the browser sign-in. Then, from the project folder:

```bash
gh repo create nile-bike-share --private --source=. --remote=origin --push
gh repo view --web
```

This command creates a private GitHub repository and pushes the current committed branch. If the repository name is already used, choose another name or use the existing-project route. Change visibility later if you want a public portfolio and have checked course/data-sharing rules.

For an **existing cloned repository**, do not run `gh repo create` or add `origin` again. Inspect `git remote -v` and push your working branch normally.

You can create the repository on GitHub's website instead: create an empty repository, then follow its instructions to add the `origin` remote and push your existing local branch. Choose one creation method.

## 9. Start a development branch

**Terminal:**

```bash
git switch -c feature/bike-pipeline
```

This guide manages Git branches explicitly. It does not depend on Spec Kit automatically creating numbered branches. Keep one active feature while implementing the pipeline in phases.

## 10. Give the coding agent the project context

The following blocks belong in **Cursor AI chat**, one message at a time. They are not Bash commands. With default Copilot skills, use the same hyphenated spelling.

First send this ordinary prompt:

```text
Read root plan.md and requirements/assignment-source.md completely.
We are building the Nile University Urban Bike-Share Mobility course project.
Treat the assignment as authoritative. Distinguish required tasks from proposed
design choices in the brief. Keep Docker Compose as the deployment approach.
Summarize A1–A6, B1–B5, reconciliation, fingerprint, and submission requirements.
Identify contradictions, but do not implement anything yet.
```

Expected result: a summary that includes **the full January–July batch dataset**, all five streaming tasks, reconciliation, and the actual-evidence deliverables. If the agent omits a mandatory requirement here, fix its understanding before code generation.

## 11. Set the project principles

**AI chat:**

```text
/speckit-constitution Establish principles for this project from plan.md:
assignment traceability; full-data batch execution; reproducible Docker Compose
deployment; explicit data and time contracts; event-time correctness; meaningful
fixture and integration tests; durable evidence; honest NOT_RUN values before
execution; configurable demo parameters; and no raw data or secrets in Git.
Preserve the assignment's required Spark operations and Flink state/timer APIs.
```

Review the resulting constitution. These principles should support the assignment without introducing unrelated web-app requirements.

## 12. Generate the functional specification

**AI chat:**

```text
/speckit-specify Build the complete Urban Bike-Share Mobility analytics pipeline
described in requirements/assignment-source.md and root plan.md. Cover historical
data quality, station imbalance, hourly rider demand, route ranking, bike-type
comparison, ordered trip replay, station sliding-window demand, suppressed drain
alerts, overdue rides, durable outputs, daily reconciliation, and submission.
Create one comprehensive feature specification with independently testable user
stories and acceptance criteria mapped to DATA-01 through DEMO-01 in plan.md.
Preserve named technologies and APIs where the assignment explicitly mandates
them; keep optional implementation choices for the technical planning stage.
Do not claim real data results or implement code yet.
```

Review the generated `spec.md`. Check that it has the full requirements map rather than just a summary of the architecture.

## 13. Resolve ambiguities before planning

**AI chat:**

```text
/speckit-clarify Review the proposed decisions in root plan.md: Spark Standalone;
cleaned start-time replay cohort for 2025-07-07 through 2025-07-13 inclusive;
reconciliation on 2025-07-08; America/New_York calendar interpretation; all
212 calendar days for average station flow; explicit quality counts; full station
window storage; bounded replay completion; and deterministic output identities.
Use these as proposed defaults and ask only about unresolved material conflicts.
Flag the full-data versus 5 GB raw-byte ambiguity without silently subsetting.
```

Answer any genuine questions. The draft provides defaults so you do not need to decide routine engineering details from scratch. If the size gate later finds a real conflict with the assignment, seek the instructor's interpretation rather than making the data smaller.

## 14. Generate the technical plan

**AI chat:**

```text
/speckit-plan Use root plan.md as the technical brief while preserving it.
Generate the feature-specific plan and supporting artifacts from the approved
specification. Use Docker Compose, HDFS, Spark Standalone/PySpark, Kafka KRaft,
and PyFlink DataStream. Treat the version table as a proposed baseline that must
pass a compatibility spike, not as verified image availability. Define schemas,
config precedence, HDFS layout, Kafka topics, source offsets, event-time state,
bounded replay finalization, durable sinks, and reconciliation contracts.
Include all phases 0–7 and the semantic tests in the brief. Keep full-data run
evidence distinct from fixture validation. Do not generate a web application.
```

Inspect the generated feature plan and supporting design files. Confirm that B3 has suppression/recovery state, B4 is keyed by ride ID with event-time timers, and C1 uses non-overlapping all-station counts.

## 15. Check requirements, then generate tasks

**AI chat, one message at a time:**

```text
/speckit-checklist Check assignment completeness, data population consistency,
timezone and boundary semantics, sliding-window overlap, timer completion,
stateful alert rules, full-data evidence, and submission requirements.
```

Review the custom checklist as a requirements review. A checked item means the requirement is clear and adequate; it does not mean code or real-run evidence exists. Do not ask the implementation command to silently tick everything.

Then:

```text
/speckit-tasks Generate dependency-ordered tasks for phases 0–7 in root plan.md.
Include the specified fixture tests, real Kafka/Flink integration tests, resource
checks, recovery checks, and a separate full-data execution/evidence phase.
Every task should identify its requirement IDs, output files, prerequisites,
validation, and completion condition. Keep tasks small enough to review.
```

Then:

```text
/speckit-analyze
```

Fix material specification/plan/task inconsistencies and repeat the analysis. Save a reviewed planning checkpoint:

**Terminal:**

```bash
git add .
git diff --cached --stat
git diff --cached
git commit -m "Define pipeline specification and implementation tasks"
git push -u origin feature/bike-pipeline
```

## 16. Start development in manageable phases

Begin with compatibility and infrastructure, not the full 25-million-trip run.

**AI chat:**

```text
/speckit-implement Implement only Phase 0 and Phase 1 from the approved tasks:
version compatibility, Compose foundation, configuration, contracts, and tiny
integration fixtures. Verify image availability and connector loading. Prove
HDFS/Spark access and Kafka-to-Flink-to-sink flow with state and event-time timers.
Run the checks, report failures honestly, and stop before full-data downloads.
```

Once those phases pass, request the next phase explicitly:

```text
/speckit-implement Implement Phase 2 batch processing and its fixture tests.
Implement all A1–A6 outputs and the complete-data ingestion/byte-limit gate.
Do not mark the full-data evidence phase complete from fixture results.
```

Continue the same way for Phase 3 replay, Phase 4 streaming, and Phase 5 reconciliation. Commit each validated phase. Use the actual phase labels in the generated `tasks.md` if Spec Kit named them differently.

For the full execution phase:

```text
/speckit-implement Execute Phase 6 only after the dataset size policy and resource
preflight pass. Process all required months, replay the configured real week,
complete stream windows/timers, reconcile the real day, and generate measured
fingerprint values. Keep synthetic and real output separate. If blocked, record
the exact blocker and leave unexecuted evidence as NOT_RUN.
```

Then request Phase 7 documents, presentation, contributions, and submission packaging using actual outputs. Supply team members' names and real responsibilities at that point.

After implementation, run:

```text
/speckit-converge
```

If it adds missing work, implement those tasks and repeat. Also inspect the real outputs yourself; an agent's completion statement does not replace an executed full-data run.

## 17. Run the generated project

The supplied package contains planning documents, not application source. **The commands in this section become usable only after the agent creates the corresponding files.**

The implementation should document a flow similar to:

```bash
cp .env.example .env
docker compose config
docker compose up -d --build
docker compose ps
```

Then use the generated README's exact wrappers for ingestion, batch, replay, streaming, bounded validation, reconciliation, and report export. Do not guess service names or CLI options if the implementation changed them.

For failures, give the agent the relevant command, error, service logs, and task ID. Ask it to fix that phase and rerun the failed check rather than rebuilding unrelated components.

## 18. Push work and open a pull request

After a validated phase:

```bash
git status --short
git add .
git diff --cached --stat
git diff --cached
git commit -m "Implement and validate batch analytics"
git push
```

Use a commit message matching the phase you actually completed. On GitHub, open a pull request from `feature/bike-pipeline` to your default branch, or run `gh pr create --web`. Include the implemented requirements, checks performed, and unexecuted full-data steps.

CI should validate configuration and small fixtures. Running every full-data job on each GitHub push is unnecessary and resource-heavy. Record the real full-data run separately with its code commit and run manifest.

For team development, collaborators clone this repository, use the recorded Spec Kit version and compatible editor integration, and keep changes in reviewable branches. Do not change the active Spec Kit feature accidentally while switching branches.

## 19. Troubleshooting

| Symptom | Action |
| --- | --- |
| `specify: command not found` | Open a new terminal; run `uv tool update-shell`; inspect `command -v specify` |
| `No such option: --integration` | Check `specify version`; update with the same installer used originally |
| No `/speckit-*` commands | Open the repository root, inspect `.cursor/skills/` or `.github/skills/`, and reload the editor |
| Old dotted commands appear | Follow the installed integration's command list; check its version before copying newer syntax |
| `cursor` terminal command missing | Open the folder through Cursor's File menu |
| Agent cannot see the brief | Explicitly attach/reference workspace `plan.md` and `requirements/assignment-source.md` |
| `origin already exists` | Use `git remote -v`; keep the existing remote if correct rather than adding another |
| GitHub push authentication fails | Run `gh auth login` and `gh auth setup-git`; use browser authorization |
| Agent marks code complete but results are absent | Keep Phase 6 incomplete and require real evidence generation |
| PyFlink installation fails on host Python | Use the pinned job container; Spec Kit's Python environment is separate |
| Flink produces no final windows | Check idle partitions, watermark progression, and the bounded completion pass |
| Reconciliation is around three times too high | Verify that only the non-overlapping window subset is summed |
| HDFS raw bytes exceed the cap | Keep all seven-month files; report the source conflict and obtain instructor clarification |

## 20. Official references

- [Spec Kit repository](https://github.com/github/spec-kit)
- [Spec Kit installation and current CLI flags](https://github.github.io/spec-kit/installation.html)
- [Spec Kit workflow quickstart](https://github.github.io/spec-kit/quickstart.html)
- [Detailed specification, planning, tasks, and implementation reference](https://github.github.io/spec-kit/reference/agentic-sdd.html)
- [Cursor integration](https://github.github.com/spec-kit/integrations/cursor-agent.html)
- [Copilot integration](https://github.github.com/spec-kit/integrations/copilot.html)
- [Agent-specific command invocation](https://github.github.com/spec-kit/integrations/cli.html)
- [uv installation](https://docs.astral.sh/uv/getting-started/installation/)
- [GitHub CLI authentication](https://cli.github.com/manual/gh_auth_login)
- [Git credential setup](https://cli.github.com/manual/gh_auth_setup-git)
- [Create a GitHub repository from a local folder](https://cli.github.com/manual/gh_repo_create)

The project-specific prompts, acceptance checks, proposed decisions, and phase breakdown are tailored to your assignment. This guide does not claim that a repository has already been created, dependencies installed on your machine, or the pipeline executed.
