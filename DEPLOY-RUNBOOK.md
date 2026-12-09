# Deploying feat/alphafold3 (c3cc07609) to the texera namespace

Prepared 2026-09-23. Images are built and published; the override is written and
validated. Everything below still needs cluster access, which is the one blocker.

Backup: `/srv/disk00/backups/dknet-2-preupgrade-20260923/` (see its README.md).

## 0. Unblock (required)

    chmod 640 /etc/rancher/rke2/rke2.yaml     # kunwp1 or root; you are in `durian`

**Do not run helm without a readable kubeconfig.** Helm silently resolves
`HELM_NAMESPACE=default` and *ignores `--namespace`* when it cannot read one.
Verify before touching the release:

    helm env | grep HELM_NAMESPACE          # must print texera, not default
    kubectl -n texera get pods

## 1. Confirm metrics-server

`metrics-server.enabled: false` in the override, but creating a computing unit
now reads pod metrics and 500s without a metrics API (MERGE_DOC §3.5).

    kubectl get apiservice v1beta1.metrics.k8s.io
    kubectl top nodes

If absent, set `metrics-server.enabled: true` in the override before upgrading.

## 2. Apply the one outstanding migration

Verified against the live DB: `cluster` table and `user.permission` already exist,
and `public.databasechangelog` does not exist at all (Liquibase has never run
here), so the §2.3 stale-51 trap does not apply. Only §2.2 is missing.

The host psql is 16.13 and refuses a 17.4 server, and there is no docker; use the
Singularity route that produced the backup:

    export PATH=/pkg/singularity/3.8.3/bin:$PATH
    export SINGULARITY_CACHEDIR=/scratch/arisheh-sing-cache
    export SINGULARITYENV_PGPASSWORD='<postgresql.auth.postgresPassword from bin/override-dknet-2.secrets.yaml>'

    singularity exec docker://postgres:17-alpine psql -h 10.42.0.10 -U postgres -d texera_db <<'SQL'
    SET search_path TO texera_db;
    DO $$ BEGIN
      IF NOT EXISTS (SELECT 1 FROM pg_type WHERE typname = 'computing_unit_access_scope_enum') THEN
        CREATE TYPE texera_db.computing_unit_access_scope_enum AS ENUM ('PRIVATE', 'PUBLIC');
      END IF;
    END $$;
    ALTER TABLE texera_db.workflow_computing_unit
      ADD COLUMN IF NOT EXISTS access_scope texera_db.computing_unit_access_scope_enum
          NOT NULL DEFAULT 'PRIVATE';
    CREATE UNIQUE INDEX IF NOT EXISTS ux_wcu_public_name
      ON texera_db.workflow_computing_unit (name)
      WHERE access_scope = 'PUBLIC' AND terminate_time IS NULL;
    SQL

Verify:

    ... psql ... -c "\d texera_db.workflow_computing_unit" | grep access_scope

## 3. Upgrade

    cd /deployment/dknet-ai-private
    helm dependency build ./bin/k8s            # already done
    helm diff upgrade texera ./bin/k8s -n texera -f bin/override-dknet-2.yaml -f bin/override-dknet-2.secrets.yaml   # if the plugin is installed
    helm upgrade texera ./bin/k8s -n texera -f bin/override-dknet-2.yaml -f bin/override-dknet-2.secrets.yaml

Do **not** pass `--wait` (MERGE_DOC §8): optional components are disabled rather
than removed, so a wait can hang on them.

## 4. Verify

    kubectl -n texera get pods -w
    kubectl -n texera get deploy -o jsonpath='{range .items[*]}{.metadata.name}{"\t"}{.spec.template.spec.containers[*].image}{"\n"}{end}'

Then MERGE_DOC §9, plus this fork's own regressions: cache panel and cached-result
highlighting, the CloudBioMapper Clusters page (a 500 there means cluster.sql —
already applied here), the GPU model picker, dataset/file-selection dialogs.

## Rollback

Object inventory is identical before and after, so a rollback is a value swap:

    helm rollback texera -n texera

If the database migration must also be undone (only needed if you roll back the
images too — the column is additive and harmless to leave):

    ALTER TABLE texera_db.workflow_computing_unit DROP COLUMN IF EXISTS access_scope;
    DROP INDEX IF EXISTS texera_db.ux_wcu_public_name;

Full restore instructions are in the backup's README.md.

---

# Building and rolling out a computing-unit (CU) image

Added 2026-12-03 after a regression: CU images were built from two diverged
checkouts. Commits made on dknet-2 were rolled out but never pushed, and a later
image built from `origin` silently dropped them along with the R package fixes,
which were never committed. New CUs then lacked scDblFinder, and the
single-cell workflows' HTML visualizers rendered blank.

## Rules

1. **Build only from a commit that is on `origin`.** Push first. Tag the image
   with that commit's short sha (`dknet-alphafold3-<sha>`), never with a
   hand-picked suffix that hides what it contains.
2. **Before switching the CU manager to a new image, check that the new commit
   contains the running one:**

       live=$(kubectl -n texera get deploy texera-workflow-computing-unit-manager \
         -o jsonpath='{.spec.template.spec.containers[0].env[?(@.name=="KUBERNETES_IMAGE_NAME")].value}')
       echo "$live"                                  # ...:dknet-alphafold3-<oldsha>
       git merge-base --is-ancestor <oldsha> <newsha> && echo OK   # must print OK

   If it doesn't print OK, the new image drops code that is live now.
3. **Record the change** in the "Live CU image" log below in the same commit
   that you push.

## Build

The jOOQ classes under `common/dao/src/main/scala/org/apache/texera/dao/jooq/`
are gitignored, and the image compiles whatever is in the build context. A clean
clone fails with `object jooq is not a member of package org.apache.texera.dao`
unless those files exist. Build from a checkout whose generated code matches
`bin/k8s/files/texera_ddl.sql`, and don't run `sbt` in that checkout while the
build is running (it rewrites the generated code). Build from a full clone, not
a `git worktree`: the dockerfile copies `.git`, which is only a pointer file in a
worktree.

Check `/var` on the build node first. Kubelet evicts pods (including CUs) when
image storage runs low, and a CU build needs roughly 30-40 GB.

    df -h /var
    docker buildx build --builder texera-builder --platform linux/amd64 \
      -f bin/dockerfiles/computing-unit-master.dockerfile \
      -t texera/texera-workflow-execution-coordinator:dknet-alphafold3-<sha> --push .

The build runs `bin/dockerfiles/r-smoke-test.R` and fails if any R package the
UDF operators use is missing or broken. `install.packages` and `BiocManager`
only warn on failure, so don't remove that step.

## Roll out

    IMG=texera/texera-workflow-execution-coordinator:dknet-alphafold3-<sha>
    kubectl -n texera set env deploy/texera-workflow-computing-unit-manager KUBERNETES_IMAGE_NAME=$IMG
    kubectl -n texera set image ds/texera-computing-unit-master-prepuller prepuller=$IMG   # the init container; the main container stays pause

Running CUs keep their old image. Users must delete and recreate a CU to pick
up the new one.

## Live CU image log

| Date | Tag | Commit | Notes |
|---|---|---|---|
| 2026-11-08 | `dknet-alphafold3-1c6c9e8-rfix` | 1c6c9e8 + uncommitted R fixes | Built from an unpushed local commit |
| ~2026-11-18 | `dknet-alphafold3-22810c7` | 22810c7 (origin) | Dropped 1c6c9e8's commits and the R fixes |
| 2026-12-03 | `dknet-alphafold3-60eea74` | 60eea74 | 1c6c9e8 + PR #50 + committed R fixes (7d45fcea7). CU manager + prepuller switched 2026-12-03 |
| 2026-12-09 | `dknet-alphafold3-6d3a5fd` | 6d3a5fd | 60eea74 + Python fix for replaying cached ports with LARGE_BINARY columns (running one operator at a time hung on a KeyError). CU manager + prepuller switched 2026-12-09 |
