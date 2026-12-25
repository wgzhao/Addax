# Unreleased

Notes queued for the next release (`release-notes/<version>.md`). Merge into the next release notes file and delete this file when cutting the release.

## ⚠️ Behavior changes

### 1. `kafkareader` and `kafkawriter` now require Kafka broker 2.1 or later

`org.apache.kafka:kafka-clients` was upgraded from `3.9.2` to `4.2.2` to resolve `CVE-2026-111108` (`GHSA-ppj6-m59w-vr92`) and `CVE-2026-111115` (`GHSA-7xcv-9qfj-9q57`), which have no upstream backport on the 3.9.x line. Under Apache Kafka 4.0+ ([KIP-896](https://cwiki.apache.org/confluence/display/KAFKA/KIP-896%3A+Remove+old+client+protocol+API+versions+in+Kafka+4.0)), legacy wire protocol API versions (such as `Produce` v0–v2, `Fetch` v0–v3, and `ListOffsets` v0) have been removed, so `kafkareader` and `kafkawriter` now require **Apache Kafka Broker 2.1 or later** (`group.protocol` remains `classic` by default).

- **Migration:** jobs targeting Kafka 2.1+ clusters require no configuration changes. Clusters still running Kafka 0.10 / 0.11 / 1.x / 2.0 are no longer supported by this release — upgrade the Kafka cluster to 2.1+ or stay on Addax `6.5.1` for those jobs.

## 📦 Dependencies

- `org.apache.kafka:kafka-clients` 3.9.2 → 4.2.2 (fixes CVE-2026-111108, CVE-2026-111115)

## ⬆️ Upgrading

- **Check first** if you use `kafkareader` or `kafkawriter` against a Kafka cluster older than `2.1` — Kafka 4.x clients removed pre-2.1 wire protocols and will fail to connect to Kafka 0.10–2.0 brokers.

---

# 未发布变更（中文版）

以下条目用于并入下一版本的 `release-notes/<version>.md`，发布时合并并删除本文件。

## ⚠️ 行为变化

### 1. `kafkareader` 与 `kafkawriter` 最低要求 Kafka Broker 2.1 及以上版本

为修复 `CVE-2026-111108`（`GHSA-ppj6-m59w-vr92`）与 `CVE-2026-111115`（`GHSA-7xcv-9qfj-9q57`），`org.apache.kafka:kafka-clients` 已从 `3.9.2` 升级至 `4.2.2`（3.9.x 分支上游已无安全补丁）。受 Apache Kafka 4.0+ 协议清理（[KIP-896](https://cwiki.apache.org/confluence/display/KAFKA/KIP-896%3A+Remove+old+client+protocol+API+versions+in+Kafka+4.0)）影响，客户端移除了 `Produce` v0–v2、`Fetch` v0–v3、`ListOffsets` v0 等旧版线协议，因此 `kafkareader` 与 `kafkawriter` 现要求 **Apache Kafka Broker 2.1 及以上版本**（`group.protocol` 默认值仍为 `classic`）。

- **迁移：** 连接 Kafka 2.1+ 集群的作业无需修改配置；仍运行 Kafka 0.10 / 0.11 / 1.x / 2.0 的老集群不再支持，请先将集群升级至 2.1+，或继续使用 Addax `6.5.1`。

## 📦 依赖升级

- `org.apache.kafka:kafka-clients` 3.9.2 → 4.2.2（修复 CVE-2026-111108、CVE-2026-111115）

## ⬆️ 升级方式

- **升级前请检查：** 若 `kafkareader` 或 `kafkawriter` 连接低于 `2.1` 版本的 Kafka 集群，升级后因旧协议已移除将无法连接，请确认集群版本 ≥ 2.1 或保留使用 Addax `6.5.1`。
