# Distributed Spark processing

Silver and Gold can run record transforms on the local Airflow host or on an existing Apache Spark standalone cluster. The ingestion DAG remains local because it owns source downloads and catalog registration.

## Local CPU

Choose **Local CPU · Airflow host** in the dashboard. The existing Python record processors run in the Airflow task container using that host's CPU. No Spark installation is needed.

## Connect a Spark cluster

1. Build the Spark-enabled Airflow image and restart Airflow after installing this project:

   ```bash
   docker compose -f docker-compose.airflow.yml up -d --build
   ```

   The image includes the optional PySpark client and Java 17 runtime. Spark workers need a matching Spark/Python runtime and the project processing dependencies.

2. Start a Spark standalone master and one or more workers using the same Spark release. Apache's [standalone cluster guide](https://spark.apache.org/docs/latest/spark-standalone.html) describes starting a master and registering workers. The master URL normally looks like `spark://spark-master-host:7077`.

3. Make the same filesystem paths available to the Airflow task driver and every Spark worker. The task container uses `/data/bronze`, `/data/silver`, and `/data/gold`; each path must refer to the same shared data on every node. Do not point distributed workers at per-machine local folders.

4. In **Trigger ingestion**, select **Silver processing** or **Gold processing**, choose **Apache Spark cluster**, and enter:

   - **Spark master URL**: for example `spark://spark-master-host:7077`.
   - **Driver host reachable by workers**: a hostname or IPv4 address that every Spark worker can reach. For local Docker workers, `host.docker.internal` may work; otherwise use the host's LAN address.

   The Airflow scheduler publishes driver ports `37100`–`37103`: Silver uses `37100`/`37101`, Gold uses `37102`/`37103`. Allow those inbound connections from the Spark worker network. The app binds the driver to all container interfaces and advertises the host entered in the dashboard.

5. Trigger the selected stage and monitor its DAG tasks in Airflow. Silver and Gold transformations distribute record jobs; the driver collects per-record results and writes the manifests and catalog rows. If PySpark is missing outside the Airflow image, install the project extra with `uv sync --extra spark`.

Spark standalone does not secure its master and worker ports by default. Keep the cluster on a trusted private network and restrict access with the network firewall; do not expose Spark ports publicly. See the official [Spark security documentation](https://spark.apache.org/docs/latest/security.html).

## CLI

The same processing engine can be selected directly:

```bash
uv run multimodal-biomedical-pipeline process-silver bidmc --executor local
uv run multimodal-biomedical-pipeline process-silver bidmc --executor spark \
  --spark-master spark://spark-master-host:7077 \
  --spark-driver-host host.docker.internal
uv run multimodal-biomedical-pipeline process-gold bidmc --executor spark \
  --spark-master spark://spark-master-host:7077 \
  --spark-driver-host host.docker.internal
```

`local[*]` uses the available logical cores for a local Spark run. Use a fixed worker count such as `local[2]` to limit the resources required by a local validation. Distributed cluster mode requires shared Bronze/Silver/Gold paths and worker-reachable driver connectivity. [Spark master URL documentation](https://spark.apache.org/docs/3.5.8/submitting-applications.html#master-urls)
