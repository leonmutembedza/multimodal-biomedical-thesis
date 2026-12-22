# AI/ML workspace

The dashboard's AI/ML section provides a Gold data explorer, experiment runner,
read-only experiment agents, and a local model registry. The API reads registered
Gold artifacts and their recorded subject splits; it does not train against
Bronze or Silver data.

## Local setup

Build the isolated CPU worker image from the repository root:

```bash
docker build --target worker -f Dockerfile.ml -t thesis-ml-cpu .
```

Set `ML_TASK_IMAGE=thesis-ml-cpu` in the project `.env` file. The API starts
one Docker container per run with no network, a read-only container
filesystem, dropped capabilities, and CPU, memory, process, and wall-time limits.
Run files are stored under `.runtime/ml`. Keep that directory private because
custom notebook code and trained model artifacts are stored there.

The worker image has scikit-learn, XGBoost, and PySpark. Built-in algorithms
run on the CPU. Custom notebook cells can select CPU or GPU (CUDA). GPU runs
use a separate CUDA-enabled worker image, pass the selected device through
Docker's GPU support, and expose PyTorch's `torch` module and `device` value to
the cell. GPU runs currently require custom PyTorch code; built-in algorithms
cannot silently fall back to CPU. The worker checks CUDA availability at start.
The host needs compatible NVIDIA drivers and the NVIDIA Container Toolkit.

Build the CUDA worker and configure the API before selecting GPU (CUDA):

```bash
docker build --target gpu -f Dockerfile.ml -t thesis-ml-gpu .
```

Set `ML_TASK_IMAGE_GPU=thesis-ml-gpu` and `ML_CUDA_DEVICE=0` in `.env`. The API
passes only that GPU device to each worker. Restart the dashboard API after
changing these settings.

## Experiments and models

Experiments record their Gold dataset version, selected features, target,
algorithm, seed, metrics, charts, logs, resources, and artifacts. Run status is
stored in a local JSON record. Successful model artifacts can be registered and
advanced through experimental, candidate, approved, deployed, and archived
states. These are workflow labels; they do not represent clinical approval.
Predictions use the registered model against the dataset's held-out test split.
Each built-in algorithm has bounded, API-validated controls for the parameters
the worker uses. Choose **Custom notebook** to replace a built-in algorithm and
write the training and evaluation code directly.

The Playground's **Data Labeling** section stores record-level annotations in
`.runtime/ml/labels.sqlite3`. Labels are merged into model-training exports as
target columns and inherit each record's existing split. Annotate records in
both the training and held-out splits before relying on supervised evaluation.

## Agents and tracking

Built-in and user-defined agents can read aggregated run status, metrics,
duration, and algorithm counts. They cannot read record-level data or launch
jobs. The offline provider is local. External providers are listed only in the
Agents screen, require confirmation per request, and need their server-side API
keys. Do not send secrets in questions or notebook code.

Set `MLFLOW_TRACKING_URI` on the API to enable MLflow run logging. The optional
`docker-compose.ml.yml` stack provides a local MLflow server and PostgreSQL
metadata store; configure `MLFLOW_DB_PASSWORD` before starting it. Without a
tracking URI, experiment records and the model registry remain local and usable.

## Scope and validation

Dataproc and Vertex submission modules are opt-in behind `ML_ALLOW_CLOUD=1` and
per-run user confirmation. They require separate cloud configuration and have
not been validated against a live GCP project. Cloud transfer can incur charges.
Recorded metrics are engineering experiment outputs, not evidence of clinical
validity. Define and run a suitable evaluation protocol before making scientific
claims.
