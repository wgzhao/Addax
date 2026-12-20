<p align="center">
    <img alt="Addax Logo" src="https://github.com/wgzhao/Addax/blob/master/images/logo.svg?raw=true" width="205" />
</p>
<h1 align="center">Addax</h1>
<p align="center">
    <b>Any source. Any target. Fast.</b>
</p>
<p align="center">
Addax is an actively maintained successor to Alibaba's <a href="https://github.com/alibaba/datax">DataX</a> — a fast, versatile, open-source ETL (Extract, Transform, Load) tool supporting over 30 RDBMS and NoSQL data sources.
It provides a growing ecosystem of plugins and offers easy-to-follow configuration for data integrations.
</p>
<p align="center">
  <b>Want a UI?</b> The companion <a href="https://github.com/wgzhao/addax-admin"><b>Addax Admin</b></a> adds a web console on top of the engine — collection-table onboarding, scheduling, backfill, reconciliation, and alerting in one place.
</p>
<p align="center">
   <a href="https://github.com/wgzhao/Addax/releases">
      <img src="https://img.shields.io/github/release/wgzhao/addax.svg" alt="Release Version" />
   </a>
   <a href="https://github.com/wgzhao/Addax/workflows/Maven%20Package/badge.svg">
       <img src="https://github.com/wgzhao/Addax/workflows/Maven%20Package/badge.svg" alt="Maven Package" />
   </a>
</p>

<p align="center"><a href="README.md">简体中文</a> | <b>English</b></p>

---

## 🚀 Features

- Supports 30+ SQL and NoSQL data sources, and easily extendable for more.
- Configurable via simple JSON-based job descriptions.
- Actively maintained with improved architecture and added functionality compared to [DataX](https://github.com/alibaba/datax).
- Docker images for quick deployment.

---

## 📚 Documentation

Detailed instructions on installation, configuration, and usage are available:

- [Online Documentation](https://addax.wgzhao.com)
- [GitHub Docs](https://github.com/wgzhao/addax-docs)
- [Plugin Comparison](difference.md)
- [Performance Baseline](PERFORMANCE.md) — measured DB → HDFS / DB → DB throughput and the method used to obtain it

---

## 💚 Project Status

**Addax is actively maintained.** The project is in a mature maintenance phase by design:

- **Monthly maintenance releases.** A new release ships roughly every month (see [Releases](https://github.com/wgzhao/Addax/releases)), bundling dependency/CVE updates and bug fixes — even when there are no new features to announce.
- **Responsive issue triage.** Open issues are typically answered and resolved within days, not months.
- **Stable by intent.** Plugin functionality is deliberately kept stable: we fix bugs and update dependencies rather than chasing feature churn. New data-source plugins are added when there is real community demand — if you need one, [open an issue](https://github.com/wgzhao/Addax/issues/new).
- **Open to contribution.** PRs are reviewed continuously. See [CONTRIBUTING.md](CONTRIBUTING.md) for how to contribute.

For maintainers, the release process is documented in [RELEASING.md](RELEASING.md).

---

## 📦 Supported Data Sources

Addax supports a wide range of database systems and file sources. Below is a selection of supported platforms:

<p align="center">
  <img src="./images/logos/cassandra.svg" height="30" alt="Cassandra">&nbsp;&nbsp;&nbsp;&nbsp;
  <img src="./images/logos/clickhouse.svg" height="26" alt="ClickHouse">&nbsp;&nbsp;&nbsp;&nbsp;
  <img src="./images/logos/databend.svg" height="26" alt="DataBend">&nbsp;&nbsp;&nbsp;&nbsp;
  <img src="./images/logos/db2.svg" height="32" alt="IBM DB2">&nbsp;&nbsp;&nbsp;&nbsp;
  <img src="./images/logos/dbase.svg" height="26" alt="dBase">
</p>
<p align="center">
  <img src="./images/logos/doris.svg" height="34" alt="Doris">&nbsp;&nbsp;&nbsp;&nbsp;
  <img src="./images/logos/elasticsearch.svg" height="28" alt="Elasticsearch">&nbsp;&nbsp;&nbsp;&nbsp;
  <img src="./images/logos/excel.svg" height="34" alt="Excel">&nbsp;&nbsp;&nbsp;&nbsp;
  <img src="./images/logos/greenplum.svg" height="32" alt="Greenplum">&nbsp;&nbsp;&nbsp;&nbsp;
  <img src="./images/logos/hbase.svg" height="28" alt="Apache HBase">&nbsp;&nbsp;&nbsp;&nbsp;
  <img src="./images/logos/hive.svg" height="36" alt="Hive">
</p>
<p align="center">
  <img src="./images/logos/influxdata.svg" height="22" alt="InfluxDB">&nbsp;&nbsp;&nbsp;&nbsp;
  <img src="./images/logos/kafka.svg" height="34" alt="Kafka">&nbsp;&nbsp;&nbsp;&nbsp;
  <img src="./images/logos/kudu.svg" height="38" alt="Kudu">&nbsp;&nbsp;&nbsp;&nbsp;
  <img src="./images/logos/minio.svg" height="36" alt="MinIO">&nbsp;&nbsp;&nbsp;&nbsp;
  <img src="./images/logos/mongodb.svg" height="32" alt="MongoDB">&nbsp;&nbsp;&nbsp;&nbsp;
  <img src="./images/logos/mysql.svg" height="32" alt="MySQL">
</p>
<p align="center">
  <img src="./images/logos/oracle.svg" height="22" alt="Oracle">&nbsp;&nbsp;&nbsp;&nbsp;
  <img src="./images/logos/phoenix.svg" height="30" alt="Phoenix">&nbsp;&nbsp;&nbsp;&nbsp;
  <img src="./images/logos/postgresql.svg" height="26" alt="PostgreSQL">&nbsp;&nbsp;&nbsp;&nbsp;
  <img src="./images/logos/presto.svg" height="34" alt="Presto">&nbsp;&nbsp;&nbsp;&nbsp;
  <img src="./images/logos/redis.svg" height="34" alt="Redis">&nbsp;&nbsp;&nbsp;&nbsp;
  <img src="./images/logos/s3.svg" height="36" alt="Amazon S3">
</p>
<p align="center">
  <img src="./images/logos/sqlite.svg" height="34" alt="SQLite">&nbsp;&nbsp;&nbsp;&nbsp;
  <img src="./images/logos/sqlserver.svg" height="28" alt="SQL Server">&nbsp;&nbsp;&nbsp;&nbsp;
  <img src="./images/logos/starrocks.svg" height="32" alt="StarRocks">&nbsp;&nbsp;&nbsp;&nbsp;
  <img src="./images/logos/sybase.svg" height="26" alt="Sybase">&nbsp;&nbsp;&nbsp;&nbsp;
  <img src="./images/logos/tdengine.svg" height="22" alt="TDengine">&nbsp;&nbsp;&nbsp;&nbsp;
  <img src="./images/logos/trino.svg" height="36" alt="Trino">
</p>
<p align="center">
  <img src="./images/logos/access.svg" height="34" alt="Access">&nbsp;&nbsp;&nbsp;&nbsp;
  <img src="./images/logos/sap.svg" height="32" alt="SAP HANA">&nbsp;&nbsp;&nbsp;&nbsp;
  <img src="./images/logos/paimon.svg" height="26" alt="Apache Paimon">&nbsp;&nbsp;&nbsp;&nbsp;
  <img src="./images/logos/iceberg.svg" height="30" alt="Apache Iceberg">&nbsp;&nbsp;&nbsp;&nbsp;
  <img src="./images/logos/duckdb.svg" height="32" alt="DuckDB">&nbsp;&nbsp;&nbsp;&nbsp;
  <img src="./images/logos/iotdb.svg" height="32" alt="Apache IoTDB">
</p>
<p align="center">
  <img src="./images/logos/opensearch.svg" height="22" alt="OpenSearch">&nbsp;&nbsp;&nbsp;&nbsp;
  <img src="./images/logos/deltalake.svg" height="26" alt="Delta Lake">&nbsp;&nbsp;&nbsp;&nbsp;
  <img src="./images/logos/bigquery.svg" height="30" alt="Google BigQuery">
</p>

> **See the [full list](support_data_sources.md) of supported data sources**.

---

## 🛠️ Getting Started

Addax can be quickly installed and used via Docker, installation scripts, or compiled from source.

### 1. Use docker image

Pull the prebuilt Docker image and run a test job:

```shell
docker pull quay.io/wgzhao/addax:latest
docker run -ti --rm --name addax \
  quay.io/wgzhao/addax:latest \
  /opt/addax/bin/addax.sh /opt/addax/job/job.json
```

### 2. Use installation script

Install Addax with a single command:

```bash
/bin/bash -c "$(curl -fsSL https://raw.githubusercontent.com/wgzhao/Addax/master/install.sh)"
```

> Installation paths: /usr/local (macOS), /opt/addax/ (Linux).

### 3. Compile and Package from Source

- **Java Compiler**: JDK 17

For developers aiming to create custom-builds, compile and package Addax locally:

```shell
git clone https://github.com/wgzhao/addax.git addax
cd addax
export MAVEN_OPTS="-DskipTests -Dmaven.javadoc.skip=true -Dmaven.source.skip=true -Dgpg.skip=true"
mvn clean package
mvn package -Pdistribution
```

The compiled binary will be in `target/addax-<version>`.

### 4. Run Your First Task

Run the bundled smoke job from the distribution directory:

```bash
cd target/addax-<version>
bin/addax.sh job/job.json
```

`job.json` pushes 10 generated rows through the engine and prints them, so the timings below are a smoke test, not a benchmark — see [Performance Baseline](PERFORMANCE.md) for real throughput. Output trimmed to the key lines:

```text
2026-11-26 17:18:58.839 [       job-0] INFO  JobContainer         - The Reader.Job [streamreader] perform prepare work .
2026-11-26 17:18:58.839 [       job-0] INFO  JobContainer         - The Writer.Job [streamwriter] perform prepare work .
2026-11-26 17:18:58.839 [       job-0] INFO  JobContainer         - Job set Channel-Number to 1 channel(s).
addax	19890604	1989-06-04 00:00:00	true	0x74657374
...
Job start  at             : 2026-11-26 17:18:58
Job end    at             : 2026-11-26 17:19:01
Job took secs             :                  3s
Total   bytes             :                 260
Average   bps             :               86B/s
Average   rps             :              3rec/s
Number of rec             :                  10
Failed record             :                   0
```

The distribution ships 30+ sample jobs under `job/` (each also available as YAML); the full list is in [core/src/main/job](core/src/main/job).

---

## 📖 Runtime Requirements

- **Java Runtime**:  JDK 17
- **Python Version**: Python 2.7+ / 3.7+ (Windows only)

---

## 🧩 Developing Addax

For AI assistants: project-specific knowledge and conventions are documented in [SKILL.md](./SKILL.md). Please read it before working on this repo.

---

## Code Style Guidelines

Follow general Java conventions and patterns:

1. Use IntelliJ IDE with [Airlift's Code Style](https://github.com/airlift/codestyle)
2. Categorize exceptions clearly with AddaxException (e.g., `AddaxException(REQUIRE_VALUE, "missing required parameter")`).
3. Use the Java 8 Stream API cautiously (avoid in performance-sensitive areas).
4. Avoid ternary operators for non-trivial expressions.
5. Include proper Apache License headers in every file.

> Refer to our [Programming Guidelines](https://cbea.ms/git-commit/) for commit message formats.

---

## 🗓️ Versioning Scheme

This project adheres to the [Semantic Versioning (SemVer)](https://semver.org/) standard with the format `x.y.z`. The meanings of each segment are as follows:

- **z（Patch Version）**:
    - Bug fixes and performance improvements that do not affect compatibility with existing features.
    - Example: `1.2.3 → 1.2.4`

- **y（Minor Version）**:
    - Introducing new features or module adjustments that could break backward compatibility.
    - Example: `1.2.3 → 1.3.0`

- **x（Major Version）**:
    - Significant changes or new features that are often incompatible with previous versions.
    - Example: `1.3.0 → 2.0.0`

---

## ⚖️ License

This software is free to use under the [Apache License 2.0](/LICENSE).

---

## 💌 Special Thanks

Special thanks to [JetBrains](https://jb.gg/OpenSource) for providing open-source support to this project.
