# CI/CD Setup Guide: pyutils-de → Azure Artifacts

This guide walks through the complete, step-by-step setup of the Azure DevOps pipelines that test, build, and publish `pyutils-de` as a pip-installable package to an Azure Artifacts feed.

---

## Table of Contents

1. [Prerequisites](#1-prerequisites)
2. [Step 1: Create the Azure DevOps Project and Repository](#2-step-1-create-the-azure-devops-project-and-repository)
3. [Step 2: Create the Azure Artifacts Feed](#3-step-2-create-the-azure-artifacts-feed)
4. [Step 3: Configure Feed Permissions](#4-step-3-configure-feed-permissions)
5. [Step 4: Push the Code to Azure Repos](#5-step-4-push-the-code-to-azure-repos)
6. [Step 5: Create the Production Deployment Environment](#6-step-5-create-the-production-deployment-environment)
7. [Step 6: Create the Main Branch Pipeline (azure-pipelines.yml)](#7-step-6-create-the-main-branch-pipeline)
8. [Step 7: Create the PR Validation Pipeline (azure-pipelines-pr.yml)](#8-step-7-create-the-pr-validation-pipeline)
9. [Step 8: Set Branch Policies](#9-step-8-set-branch-policies)
10. [Step 9: Configure Pipeline Variables](#10-step-9-configure-pipeline-variables)
11. [Step 10: Run Your First Release](#11-step-10-run-your-first-release)
12. [Step 11: Install from Azure Artifacts in Databricks](#12-step-11-install-from-azure-artifacts-in-databricks)
13. [Versioning and Releasing New Versions](#13-versioning-and-releasing-new-versions)
14. [Troubleshooting](#14-troubleshooting)
15. [Pipeline Architecture Reference](#15-pipeline-architecture-reference)

---

## 1. Prerequisites

Before starting, ensure you have:

| Requirement | Details |
|-------------|---------|
| Azure DevOps organization | Free tier works. Create at [dev.azure.com](https://dev.azure.com). |
| Azure DevOps permissions | Project Administrator or Collection Administrator role |
| Git installed locally | `git --version` to verify |
| Python 3.8+ installed locally | For testing before push |
| Databricks workspace | For testing the final package install |

---

## 2. Step 1: Create the Azure DevOps Project and Repository

### 2.1 Create the project

1. Go to `https://dev.azure.com/{your-organization}`
2. Click **New project** (top right)
3. Fill in:
   - **Project name**: `pyutils`
   - **Visibility**: Private
   - **Version control**: Git
   - **Work item process**: Agile (or your preference)
4. Click **Create**

### 2.2 Create the repository

The project comes with a default repo named after the project. You can use it directly or create a new one:

1. Go to **Repos** in the left sidebar
2. If the repo is empty, you will see initialization options — skip for now (you will push from local)
3. Note the clone URL: `https://yourorg@dev.azure.com/yourorg/pyutils/_git/pyutils`

---

## 3. Step 2: Create the Azure Artifacts Feed

The feed is the private PyPI-compatible index that stores your built `.whl` and `.tar.gz` files.

1. In your Azure DevOps project, go to **Artifacts** in the left sidebar
2. Click **Create Feed**
3. Configure:
   - **Name**: `pyutils-feed`
   - **Visibility**: **Members of [your organization]** (not public)
   - **Upstream sources**: Check **Include packages from common public sources** — this lets the feed proxy PyPI so Databricks can install both `pyutils-de` and its dependencies from the same index URL
   - **Scope**: Project (keeps it scoped to the `pyutils` project)
4. Click **Create**

> **Why upstream sources?** When Databricks installs `pyutils-de` from your feed, it also needs `boto3`, `pyodbc`, etc. With upstream sources enabled, the feed transparently proxies PyPI, so you only need to configure one `--index-url` in your install command.

### 3.1 Note the feed URL

After creation, click **Connect to feed** → **pip** to see your feed URL. It will look like:

```
https://pkgs.dev.azure.com/yourorg/pyutils/_packaging/pyutils-feed/pypi/simple/
```

You will need this URL in Step 9 (pipeline variables) and Step 11 (Databricks install).

---

## 4. Step 3: Configure Feed Permissions

The build pipeline needs write access to publish packages to the feed.

### 4.1 Grant the build service contributor access

1. In **Artifacts**, click your feed name → **Feed settings** (gear icon, top right)
2. Click the **Permissions** tab
3. Click **Add users/groups**
4. In the search box, type: `{project name} Build Service`
   - It will resolve to something like: `pyutils Build Service (yourorg)`
5. Set the role to **Contributor**
6. Click **Save**

> **Why this matters:** Without this, the `TwineAuthenticate` task in the pipeline will succeed but `twine upload` will fail with a 403 Forbidden error.

### 4.2 (Optional) Grant read access for Databricks service principal

If Databricks uses a service principal to authenticate to the feed:

1. In Feed settings → Permissions → Add users/groups
2. Search for your service principal or Azure AD group
3. Set role to **Reader**

---

## 5. Step 4: Push the Code to Azure Repos

On your local machine, from the `pyutils/` directory:

```bash
# Initialize git (if not already done)
git init
git add .
git commit -m "Initial commit: pyutils-de v0.1.0"

# Add the Azure Repos remote
git remote add origin https://dev.azure.com/yourorg/pyutils/_git/pyutils

# Push to main
git push -u origin main
```

If prompted, authenticate with your Azure DevOps credentials or a Personal Access Token (PAT).

### 4.1 Create a Personal Access Token (PAT) for git push

If git asks for credentials:

1. Go to `https://dev.azure.com/yourorg` → Click your avatar (top right) → **Personal access tokens**
2. Click **New Token**
3. Name: `pyutils-git-push`
4. Scopes: **Code** → Read & write
5. Click **Create** and copy the token
6. Use it as your git password when prompted

---

## 6. Step 5: Create the Production Deployment Environment

The `Publish` stage in `azure-pipelines.yml` uses an ADO **Environment** with an approval gate. This prevents automatic publishing — a human must approve each production release.

1. In your Azure DevOps project, go to **Pipelines** → **Environments**
2. Click **New environment**
3. Configure:
   - **Name**: `production-artifacts` ← must match exactly what is in `azure-pipelines.yml`
   - **Resource**: None (we don't need a Kubernetes or VM resource)
4. Click **Create**

### 6.1 Add an approval check

1. Click on the `production-artifacts` environment you just created
2. Click the **⋮** (more options) button → **Approvals and checks**
3. Click **+** → **Approvals**
4. Under **Approvers**, add the users or groups who can approve releases (e.g., your team lead or DE team group)
5. Set **Timeout**: 7 days (pipeline waits up to 7 days for an approval before expiring)
6. Optionally enable **Instructions to approvers**: `Review the changelog and confirm the version bump in _version.py before approving.`
7. Click **Create**

> Every time the pipeline reaches the `Publish` stage, it will pause and send an email notification to the approvers. The package is only uploaded to Azure Artifacts after someone clicks **Approve** in the ADO UI.

---

## 7. Step 6: Create the Main Branch Pipeline

This pipeline runs on every merge to `main` and is defined by `azure-pipelines.yml`.

1. Go to **Pipelines** → **Pipelines** → **New pipeline**
2. **Where is your code?**: Select **Azure Repos Git**
3. **Select a repository**: `pyutils`
4. **Configure your pipeline**: Select **Existing Azure Pipelines YAML file**
5. **Branch**: `main`
6. **Path**: `/azure-pipelines.yml`
7. Click **Continue**

### 7.1 Review the pipeline before saving

You will see the YAML content previewed. Verify the key variables at the top:

```yaml
variables:
  FEED_NAME: "pyutils-feed"                           # must match your feed name from Step 2
  ARTIFACTS_ORG_URL: "https://pkgs.dev.azure.com/yourorg"  # replace yourorg
  PYTHON_VERSION: "3.10"
```

**Before saving**, update `yourorg` to your actual organization name in both the `ARTIFACTS_ORG_URL` variable and in the version-gate script block (line ~174 of the pipeline file). You can do this directly in the YAML editor.

8. Click **Save** (do not click **Save and run** yet — you need to set up permissions first)
9. Name the pipeline: `pyutils-main`

### 7.2 Grant the pipeline permission to use the feed

After saving, Azure DevOps will prompt you to authorize the pipeline to access the feed the first time it runs. You can pre-authorize it:

1. Go to **Project Settings** → **Service connections** → look for any auto-created connections
2. Alternatively, run the pipeline once and approve the permission prompt that appears

---

## 8. Step 7: Create the PR Validation Pipeline

This pipeline runs on every pull request and is defined by `azure-pipelines-pr.yml`.

1. Go to **Pipelines** → **New pipeline**
2. Same flow as Step 6, but at step 6 select path: `/azure-pipelines-pr.yml`
3. Click **Continue** → **Save**
4. Name the pipeline: `pyutils-pr-validation`

---

## 9. Step 8: Set Branch Policies

Branch policies enforce that PRs must pass the validation pipeline before they can be merged to `main`.

1. Go to **Repos** → **Branches**
2. Find the `main` branch → click the **⋮** → **Branch policies**
3. Under **Build validation**, click **+**
4. Configure:
   - **Build pipeline**: `pyutils-pr-validation`
   - **Trigger**: Automatic (triggered on every PR update)
   - **Policy requirement**: Required
   - **Build expiration**: Immediately when `main` is updated (forces re-run if main changes under the PR)
   - **Display name**: `PR Validation (lint + type check + unit tests)`
5. Click **Save**

Additionally, under **Policies**:
- Enable **Require a minimum number of reviewers**: 1 reviewer
- Enable **Check for linked work items** (optional, for traceability)
- Enable **Require comment resolution** (prevents merge if there are unresolved review comments)

---

## 10. Step 9: Configure Pipeline Variables

The pipeline uses two variable types: inline variables (already in the YAML) and sensitive variables that should be stored as pipeline secrets.

### 10.1 Variables already in the YAML (update before first run)

Open `azure-pipelines.yml` and update these values:

```yaml
variables:
  FEED_NAME: "pyutils-feed"        # ← your feed name (Step 2)
  ARTIFACTS_ORG_URL: "https://pkgs.dev.azure.com/yourorg"  # ← replace yourorg
```

Also update the version-check script block (search for `yourorg` in the file):
```bash
resp = requests.get(
    'https://pkgs.dev.azure.com/yourorg/_packaging/$(FEED_NAME)/pypi/simple/pyutils-de/',
```

Commit and push these changes before running the pipeline.

### 10.2 No additional pipeline secrets required

The `TwineAuthenticate@1` task handles authentication automatically using the pipeline's built-in service connection to Azure Artifacts. No PAT needs to be stored manually in pipeline variables for publishing.

However, if you need to add custom variables (e.g., for the version-gate API call):

1. Go to **Pipelines** → select `pyutils-main` → **Edit** → **Variables** (top right)
2. Click **New variable**
3. Set name and value, and check **Keep this value secret** for sensitive values

---

## 11. Step 10: Run Your First Release

### 11.1 Verify the setup with a dry run

Before merging to `main`, test the pipeline manually:

1. Go to **Pipelines** → `pyutils-main` → **Run pipeline**
2. Branch: `main`
3. Click **Run**
4. Watch the **Validate** stage — all three jobs (Lint, TypeCheck, UnitTests) should go green
5. Watch the **Build** stage — the wheel and source dist should be built and published as a pipeline artifact
6. The **Publish** stage will pause for approval

### 11.2 Approve the first publish

1. You will receive an email notification: "Review deployments for pipeline run #1"
2. Click the link or go to the pipeline run in ADO
3. In the **Publish** stage, click **Review** → **Approve**
4. The `twine upload` step runs and uploads `pyutils_de-0.3.0-py3-none-any.whl` and `pyutils-de-0.3.0.tar.gz` to the feed

### 11.3 Verify the package is in the feed

1. Go to **Artifacts** → your feed
2. You should see `pyutils-de` listed with version `0.3.0`
3. Click it to see the package details page and the pip install command

---

## 12. Step 11: Install from Azure Artifacts in Databricks

There are three ways to install `pyutils-de` on a Databricks cluster.

### Option A: Cluster Init Script (Recommended for production)

This installs the package automatically when the cluster starts, so notebooks need no `%pip` command.

**Step 1:** Create an Azure DevOps Personal Access Token with Packaging read scope:

1. Go to `https://dev.azure.com/yourorg` → avatar → **Personal access tokens**
2. Click **New Token**
3. Name: `databricks-artifacts-read`
4. Organization: your org
5. Expiration: Set to 1 year (or use a service principal for non-expiring credentials)
6. Scopes: **Packaging** → Read
7. Copy the token value

**Step 2:** Store the PAT in Databricks Secrets:

```bash
# Using Databricks CLI (install with: pip install databricks-cli)
databricks configure --token  # set your Databricks host and token

# Create the secret scope (if it doesn't exist)
databricks secrets create-scope --scope pyutils-scope

# Store the Azure Artifacts PAT
databricks secrets put --scope pyutils-scope --key azure-artifacts-pat
# Paste your PAT when prompted
```

**Step 3:** Upload the init script to DBFS:

```bash
databricks fs cp scripts/databricks-init.sh dbfs:/cluster-init/pyutils-init.sh
```

**Step 4:** Attach the init script to your cluster:

1. In Databricks, go to **Compute** → your cluster → **Edit**
2. Click **Advanced options** → **Init Scripts**
3. Source: **DBFS**, Path: `/cluster-init/pyutils-init.sh`
4. Click **Add** → **Confirm and Restart**

After restart, `import pyutils` works in any notebook on the cluster without additional setup.

---

### Option B: Notebook %pip (Per-notebook, development)

Add this to the first cell of any notebook:

```python
# Get the PAT from Databricks Secrets
pat = dbutils.secrets.get(scope="pyutils-scope", key="azure-artifacts-pat")

# Install from Azure Artifacts feed
%pip install \
  --index-url f"https://yourorg:{pat}@pkgs.dev.azure.com/yourorg/pyutils/_packaging/pyutils-feed/pypi/simple/" \
  --extra-index-url https://pypi.org/simple/ \
  "pyutils-de[mssql,postgres]==0.3.0"
```

> After a `%pip install`, the notebook kernel restarts automatically. All subsequent cells will have the package available.

---

### Option C: Cluster Libraries UI

1. In Databricks, go to **Compute** → your cluster → **Libraries** tab
2. Click **Install new**
3. Source: **PyPI**
4. Package: `pyutils-de[mssql,postgres]`
5. Under **Advanced** (if available), set the repository URL to your feed URL with embedded credentials

> Note: The Clusters UI PyPI source does not support authentication headers natively. Use Option A or B for authenticated private feeds.

---

## 13. Versioning and Releasing New Versions

Every new package version follows this workflow:

### 13.1 Version bump

Edit `src/pyutils/_version.py`:

```python
__version__ = "0.4.0"  # bump from current version (0.3.0)
```

This is the **only file** that controls the version. The build system reads it at package time; the `__init__.py` exposes it at runtime.

### 13.2 Update the changelog

Add an entry to `CHANGELOG.md`:

```markdown
## [0.4.0] — 2026-04-15

### Added
- PostgreSQL `COPY FROM` bulk loader for high-throughput inserts

### Fixed
- DynamoDBConnector scan_table now respects max_items across paginated responses
```

### 13.3 Create a pull request

```bash
git checkout -b release/0.4.0
git add src/pyutils/_version.py CHANGELOG.md
git commit -m "Release 0.4.0: add PostgreSQL bulk loader, fix DynamoDB pagination"
git push origin release/0.4.0
```

Open a PR in Azure DevOps from `release/0.4.0` → `main`. The `pyutils-pr-validation` pipeline runs automatically. Once it passes and the PR is reviewed, merge it.

### 13.4 Pipeline runs automatically on merge

After merging to `main`:

1. `pyutils-main` pipeline triggers
2. All Validate jobs run
3. Build creates `pyutils_de-0.4.0-py3-none-any.whl`
4. Version gate checks the feed — `0.4.0` is not there, so `SKIP_PUBLISH=false`
5. Publish stage pauses for approval
6. Approver clicks Approve
7. `0.4.0` is uploaded to the feed

### 13.5 What happens if you push without a version bump?

The version-gate step in the Build stage detects that the current version already exists in the feed and sets `SKIP_PUBLISH=true`. The Publish stage condition evaluates to `false` and is skipped entirely. No error, no duplicate upload attempt.

---

## 14. Troubleshooting

### "403 Forbidden" during twine upload

**Cause:** The pipeline's build service does not have Contributor access to the feed.

**Fix:** Repeat Step 3.1 — go to Feed settings → Permissions and add `{project} Build Service` as Contributor.

---

### "TwineAuthenticate task not found" or "Task version not found"

**Cause:** The `TwineAuthenticate@1` task requires the Azure Artifacts extension to be installed in your organization.

**Fix:**
1. Go to `https://marketplace.visualstudio.com/items?itemName=ms.feed`
2. Click **Get it free** → install to your organization
3. Re-run the pipeline

---

### Publish stage never appears / is always skipped

**Cause 1:** The pipeline is not running on the `main` branch. Check `Build.SourceBranch` in the run summary.

**Cause 2:** The version already exists in the feed (`SKIP_PUBLISH=true`). Bump the version in `_version.py`.

**Cause 3:** The `production-artifacts` environment name in the pipeline doesn't match the environment created in Step 5. Names are case-sensitive.

---

### "Environment not found" error in Publish stage

**Cause:** The `production-artifacts` environment was not created before the pipeline ran.

**Fix:** Create the environment as in Step 5. Then re-run the failed pipeline.

---

### Unit tests fail on Python 3.8 in the matrix but pass locally

**Cause:** You are running Python 3.10+ locally. Some syntax (e.g., `X | Y` union types) is only valid on 3.10+.

**Fix:** Use `Optional[X]` and `Union[X, Y]` from `typing` module for 3.8 compatibility. Run locally with `pyenv` or `tox` to verify on older Pythons.

---

### `%pip install` in Databricks shows "Could not find a version that satisfies the requirement"

**Cause 1:** The feed URL is wrong or the PAT has expired.

**Fix:** Verify the PAT is valid (check expiry in ADO). Re-run `databricks secrets put` with a fresh PAT.

**Cause 2:** The version you requested is not published yet.

**Fix:** Check the feed in **Artifacts** to confirm the version exists.

**Cause 3:** The `--extra-index-url https://pypi.org/simple/` is missing and the feed doesn't have upstream sources enabled.

**Fix:** Either enable upstream sources on the feed (Step 2) or add `--extra-index-url`.

---

### Coverage report not visible in the pipeline Coverage tab

**Cause:** The pipeline uses `PublishPipelineArtifact@1` to upload `coverage.xml`, not `PublishCodeCoverageResults`. This means coverage data is available as a downloadable artifact (named `coverage-3.10`, `coverage-3.11`, etc.) rather than displayed inline in the pipeline UI.

**How to view:** Go to the pipeline run → **Artifacts** → download `coverage-{python_version}` → open `coverage.xml` locally with a coverage tool, or upload it to a service like Codecov.

**Why not `PublishCodeCoverageResults`?** The `@1` version is deprecated and the `@2` version has a conflicting schema in the VS Code Azure Pipelines extension. `PublishPipelineArtifact@1` has no version conflicts and the artifacts are equally accessible.

---

### Pipeline caches are stale after changing pyproject.toml

The pip cache key includes `pyproject.toml` as part of the cache key, so any change to `pyproject.toml` automatically invalidates the cache and triggers a fresh install.

If you need to force-clear caches manually:
1. Go to **Pipelines** → `pyutils-main` → **⋮** → **Manage caches** (if visible)
2. Or simply change the cache key prefix in the YAML (e.g., `pip2 | ...`)

---

## 15. Pipeline Architecture Reference

### How the three stages connect

```
git push to main
      │
      ▼
┌──────────────────────────────────────────────┐
│  Stage 1: Validate                           │
│                                              │
│  ┌──────────┐ ┌──────────┐ ┌─────────────┐  │
│  │   Lint   │ │TypeCheck │ │ UnitTests   │  │
│  │(parallel)│ │(parallel)│ │(matrix:     │  │
│  │ black    │ │  mypy    │ │ Py3.8/3.9/  │  │
│  │ isort    │ │          │ │ 3.10/3.11/  │  │
│  │ flake8   │ │          │ │ 3.12)       │  │
│  └──────────┘ └──────────┘ └─────────────┘  │
└──────────────────────────────────────────────┘
      │ all pass
      ▼
┌──────────────────────────────────────────────┐
│  Stage 2: Build                              │
│                                              │
│  python -m build → dist/*.whl + dist/*.tar.gz│
│  twine check (validates metadata)            │
│  version gate (checks if already in feed)    │
│  PublishBuildArtifacts (saves dist/ for S3)  │
└──────────────────────────────────────────────┘
      │ new version detected
      ▼
┌──────────────────────────────────────────────┐
│  Stage 3: Publish                            │
│                                              │
│  ⏸ PAUSED — waiting for human approval       │
│  (ADO Environment: production-artifacts)     │
│                                              │
│  ✅ Approved:                                │
│  TwineAuthenticate → configures .pypirc      │
│  twine upload → Azure Artifacts feed         │
└──────────────────────────────────────────────┘
```

### File reference

| File | Role |
|------|------|
| [azure-pipelines.yml](../azure-pipelines.yml) | Main branch pipeline — test, build, publish |
| [azure-pipelines-pr.yml](../azure-pipelines-pr.yml) | PR pipeline — test only, no build or publish |
| [pyproject.toml](../pyproject.toml) | Package metadata, optional dependency groups, tool configs |
| [src/pyutils/_version.py](../src/pyutils/_version.py) | Single version source — bump this to trigger a new release |
| [scripts/databricks-init.sh](../scripts/databricks-init.sh) | Cluster init script — installs ODBC driver + pyutils-de |
| [CHANGELOG.md](../CHANGELOG.md) | Human-readable release history |

### Key Azure DevOps tasks used

| Task | Version | Purpose |
|------|---------|---------|
| `UsePythonVersion@0` | 0 | Select Python interpreter on the agent |
| `Cache@2` | 2 | Cache pip downloads keyed on pyproject.toml |
| `PublishTestResults@2` | 2 | Show JUnit XML results in the Tests tab |
| `PublishPipelineArtifact@1` | 1 | Save `coverage.xml` as a pipeline artifact per Python version |
| `PublishBuildArtifacts@1` | 1 | Save dist/ between stages |
| `TwineAuthenticate@1` | 1 | Write authenticated `.pypirc` for the feed |

### Environment variables set by the pipeline

| Variable | Set by | Value |
|----------|--------|-------|
| `PYPIRC_PATH` | `TwineAuthenticate@1` | Path to the generated `.pypirc` file |
| `Pipeline.Workspace` | ADO agent | Root workspace directory |
| `Build.SourceBranch` | ADO agent | `refs/heads/main` on main pushes |
| `SKIP_PUBLISH` | Version-gate script | `true` if version already in feed |
| `PACKAGE_VERSION` | Version-gate script | The version string from `_version.py` |
