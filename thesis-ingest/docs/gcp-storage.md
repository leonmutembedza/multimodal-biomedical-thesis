# Use the GCS landing-zone bucket with the Airflow DAGs

The current ingestion, Silver and Gold code uses normal filesystem paths. This setup mounts the existing Cloud Storage bucket on the Linux host with Cloud Storage FUSE, then bind-mounts its three layer prefixes into the Airflow scheduler. Ingestion writes through `/data/bronze`; downstream tasks read the same objects from that prefix. Silver and Gold outputs are written under `/data/silver` and `/data/gold`.

This uses the bucket shown in the project screenshot: `extraction_landing_zone`, with `bronze/`, `silver/` and `gold/` prefixes. It does not create or change cloud resources. The bucket must already exist, and the account used to mount it needs the Storage Object User (`roles/storage.objectUser`) role on the bucket.

## 1. Install and authenticate on Linux

Install the Google Cloud CLI and Cloud Storage FUSE using Google's [installation guide](https://docs.cloud.google.com/storage/docs/cloud-storage-fuse/install). Authenticate Application Default Credentials as the user who will mount the bucket:

```bash
gcloud auth login
gcloud auth application-default login
gcloud config set project YOUR_GCP_PROJECT_ID
```

Allow non-mounting users, including the Airflow container user, to access the FUSE mount:

```bash
grep -q '^user_allow_other$' /etc/fuse.conf || echo user_allow_other | sudo tee -a /etc/fuse.conf
```

Google documents `roles/storage.objectUser` for read/write access to a mounted bucket. Grant it to the identity used by ADC in the Cloud Console or with your administrator; do not put a service-account key in this repository.

## 2. Set the bucket mount path

Copy `.env.example` to `.env`, then set these values to match your machine:

```dotenv
GCS_BUCKET_NAME=extraction_landing_zone
GCS_BUCKET_MOUNT=/home/YOUR_LINUX_USER/gcs/extraction_landing_zone
```

Confirm the expected prefixes exist before mounting:

```bash
gcloud storage ls gs://extraction_landing_zone/
```

Mount the bucket:

```bash
./scripts/mount_gcs_bucket.sh
```

The mount script expects the existing `bronze/`, `silver/` and `gold/` prefixes and sets permissions for the current Linux user and the Airflow container's root group. Cloud Storage FUSE supports directory rename only when a limit is configured; the helper sets a 200,000-entry ceiling to accommodate staged promotions. For very large partitions, prefer a purpose-built cloud writer over FUSE-based directory promotion.

## Lookup order

The application resolves logical `bronze://`, `silver://`, and `gold://` paths against the mounted bucket first, then the configured layer root, then `LOCAL_BRONZE_ROOT`, `LOCAL_SILVER_ROOT`, or `LOCAL_GOLD_ROOT`. When a file is absent from every location, the operation reports `Missing data` with the URI. New ingestion files and processed outputs use the bucket root when the GCS FUSE mount is active; otherwise they use the configured local root. Airflow's GCS Compose overlay keeps the project folders mounted as local fallbacks.

## 3. Start Airflow with the GCS-backed folders

Start with both Compose files, in this order:

```bash
docker compose -f docker-compose.airflow.yml -f docker-compose.gcs.yml config
docker compose -f docker-compose.airflow.yml -f docker-compose.gcs.yml up -d --build
```

The GCS overlay replaces the local `./bronze`, `./silver`, and `./gold` mounts for the Airflow init and scheduler containers. With `LocalExecutor`, the scheduler launches DAG tasks, so the task process sees the bucket at `/data/bronze`, `/data/silver`, and `/data/gold`. The ingestion DAG then downloads source files into the mounted Bronze prefix; Silver and Gold tasks read and write their respective prefixes.

Verify a small ingestion first, for example by triggering the BIDMC branch in `thesis_ingestion`, then check the objects:

```bash
gcloud storage ls gs://extraction_landing_zone/bronze/bidmc/
```

Use Airflow's DAG UI as usual. The local SQLite catalog stores logical `bronze://...` URIs; those resolve against the configured Bronze root inside each process, so no host path is stored in the catalog. The `catalog.db` file remains on the host project filesystem and is shared with Airflow through the project bind mount; it is deliberately not stored in the GCS bucket.

If the dashboard API runs directly on the host and needs to preview GCS-backed files, point its `.env` roots at the mounted host directories:

```dotenv
BRONZE_ROOT=/home/YOUR_LINUX_USER/gcs/extraction_landing_zone/bronze
SILVER_ROOT=/home/YOUR_LINUX_USER/gcs/extraction_landing_zone/silver
GOLD_ROOT=/home/YOUR_LINUX_USER/gcs/extraction_landing_zone/gold
```

## Notes

- This configures GCS-backed storage for the existing local Airflow DAG tasks. It does **not** provision a Dataproc/Managed Spark cluster or submit jobs to one.
- Cloud Storage FUSE is a filesystem compatibility layer, not a full POSIX filesystem. Writes and directory promotions can involve object copies; allow sufficient time and storage requests. Keep source Bronze objects immutable and avoid manually editing them after ingestion.
- Remote Spark workers execute Python modality adapters that open files through filesystem paths. Mount the bucket with Cloud Storage FUSE at the same path on every worker and set `BRONZE_SPARK_ROOT`, `SILVER_SPARK_ROOT`, and `GOLD_SPARK_ROOT` to those shared mount paths; set the matching `LOCAL_*_SPARK_ROOT` values for worker-local fallback files. `gs://` paths are not directly readable by these Python adapters. The repository's remote Spark execution targets Spark Standalone (`spark://...`), not Dataproc/YARN submission; Dataproc job submission requires a separate integration.
- Cloud Storage FUSE may cache directory metadata. If a prefix is created externally while the mount is running, remount it or wait for the metadata cache to expire before troubleshooting a missing folder.

References: [mount a bucket with Cloud Storage FUSE](https://docs.cloud.google.com/storage/docs/cloud-storage-fuse/mount-bucket), [Cloud Storage FUSE CLI options](https://docs.cloud.google.com/storage/docs/cloud-storage-fuse/cli-options), and [Managed Service for Apache Spark job submission](https://docs.cloud.google.com/managed-spark/docs/guides/submit-job).
