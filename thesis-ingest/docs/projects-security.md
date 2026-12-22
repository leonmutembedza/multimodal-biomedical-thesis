# Shared project deployment

Set `PIPELINE_SHARED=1` consistently on the dashboard, DAG processor, scheduler
and workers before publishing shared releases. Keep trusted and shared deployments
on separate stores. The dashboard needs the grants file. Only the trusted task
launcher needs Docker client credentials. Split [the environment example](../projects.env.example)
accordingly. Never mount a Docker socket into the scheduler or a task.

## Grant project access

Serve the API over HTTPS. Pass one `Authorization: Bearer <token>` header.
Generate an independent high-entropy token for each principal, for example with
Python's `secrets.token_urlsafe(32)`. Deliver it privately and exclude headers
from logs. Set `PIPELINE_AUTH_FILE` to an administrator-managed JSON file readable
by the dashboard. Replace the placeholder key with the lowercase hex SHA-256
digest of the token alone, excluding any newline.

```json
{
  "<64 hex digits>": {"role": "operator", "projects": ["demo"]}
}
```

| Role | Permitted actions within scope |
| --- | --- |
| viewer | List visible projects and read their code, releases and history |
| operator | Viewer actions and run |
| editor | Operator actions plus validate, save and publish |
| admin | Editor actions and rollback |

Use explicit project IDs. Only admins may use `["*"]` for all projects.
Replace the file atomically to rotate or revoke grants. Changes apply on the
next authorization check. Already started tasks can continue.

## Prepare the worker

1. Build on a trusted builder from a clean checkout containing the same runtime
   as the launcher. Review changes to dependencies and regenerate `uv.lock`
   before building. The image installs the locked project with Spark and Java 17.
   Project authors cannot supply build steps or dependency lists.

   ```sh
   docker build -f Dockerfile.projects -t registry.example.org/pipeline/tasks:release .
   docker push registry.example.org/pipeline/tasks:release
   ```

2. Record the pushed digest in `PIPELINE_TASK_IMAGE` and pre-pull that exact
   reference on the dedicated Linux Docker host with `docker pull "$PIPELINE_TASK_IMAGE"`.
   Tasks use `--pull=never`. Retain the image digest alongside release records
   for reproducing runs. A project digest alone does not pin the environment.
3. Configure the daemon for mutually authenticated TLS. Restrict its firewall
   to trusted launchers. Set `DOCKER_HOST=tcp://tasks.example.org:2376`,
   `DOCKER_TLS_VERIFY=1` and `DOCKER_CERT_PATH` pointing to a private directory
   with `ca.pem`, `cert.pem` and `key.pem`. Install the Docker CLI in the
   launcher environment. Treat client credentials as administrative access to
   that host. Keep unrelated workloads and credentials off it.
4. Provide the same absolute POSIX paths and numeric ownership on both hosts
   for `PIPELINE_PROJECT_ROOT`, the Bronze, Silver and Gold roots, and optional
   task secrets. Use a non-root launcher UID with write access to the layer
   roots. The task runs with that UID and GID. Require atomic directory renames,
   enforce storage and inode quotas and restrict host writes to trusted services.
   Avoid symlinks, commas and double quotes in mount paths.
5. Optionally place regular files in
   `$PIPELINE_SECRETS_DIR/<project_id>/<step_id>/`. The matching task sees
   these files read-only under `/run/secrets`. Omit the variable to disable
   secret mounts. Keep secrets outside source, grants, layer storage and build
   contexts. Anyone able to publish code for the project could copy a granted
   secret into outputs or metrics. Grant only secrets appropriate for that
   audience, including authors of older releases that can still run.

## Verify before enabling users

Run a two-step test release with synthetic data. Verify that only the release,
declared inputs and applicable secrets are mounted read-only and only the
current staging directory is writable on shared storage. Check an out-of-scope
read, a failed quality check and a run with an unavailable daemon. Expect
access denial, quarantine and task failure respectively. There is no local
execution fallback. The launcher checks paths, sizes and checksums before
promotion. Treat task-reported metrics and quality results as untrusted.

Tasks have no external network, use local Spark with two threads, and run with
a read-only image, dropped capabilities, no privilege escalation, two CPUs,
4 GiB memory, 256 processes and a 1 GiB temporary filesystem. Network ingestion
requires separately staged data. After 900 seconds the launcher attempts forced
removal. Monitor the daemon for orphaned `pipeline-` containers after connection
loss or launcher failure. Task streams are discarded to limit secret exposure.
Use dedicated machines or stronger isolation for mutually hostile workloads
because containers share the host kernel.
