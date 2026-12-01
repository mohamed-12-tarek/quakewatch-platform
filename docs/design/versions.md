# Version Matrix

Verified on **2026-11-27** on the target Windows 11 machine.

Verification method: Docker Hub registry API (`hub.docker.com/v2/repositories/.../tags`)
for image tags, Maven Central (`repo1.maven.org/maven2/.../maven-metadata.xml`) for
the Spark Kafka connector. Container-level verification (actual runtime versions)
is completed in Phase 1/3 and noted below.

## Host environment

| Item | Value |
|------|-------|
| OS | Windows 11 Pro 10.0.26100 |
| CPU | Intel Core i5-9300H, 8 logical cores |
| RAM | 7.8 GB total (≈1.5 GB free at audit time) |
| Free disk (D:) | 262.9 GB |
| Docker Engine | 29.8.2 (Docker Desktop, Linux containers) |
| Docker Compose | v5.5.1 |
| Docker-visible RAM / CPUs | 4.0 GB / 8 |
| Host Python | 3.11.9 |
| Host Java | not installed (not required on host) |
| Git | 2.50.1 |

Ports checked free at audit time: `5432`, `8443`, `8501`, `8081`, `8080`,
`9092`.

## Pinned components

| Component | Pinned version | Verified | Notes |
|-----------|----------------|----------|-------|
| Apache Kafka | `apache/kafka:4.3.1` | Tag exists on Docker Hub | KRaft mode, no ZooKeeper; PLAINTEXT internal listener |
| Apache NiFi | `apache/nifi:2.12.0` | Tag exists on Docker Hub | Single-user auth; HTTPS 8443; small heap |
| Apache Spark | `apache/spark:4.3.0-scala2.13-java17-python3-ubuntu` | Tag exists on Docker Hub | Scala 2.13, Java 17, Python 3 |
| Spark Kafka connector | `org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0` | Present in Maven Central metadata | Must match Spark 4.3.0 + Scala 2.13 exactly |
| Kafka client (connector transitive) | supplied by connector 4.3.0 | Pending runtime check | Kafka 4.3 broker supports the 3.x/4.x client protocol |
| PostgreSQL | `postgres:17.12` | Tag exists on Docker Hub | Dedicated `quakewatch_db` |
| Python (project images) | `python:3.11.18-slim-bookworm` | Tag exists on Docker Hub | Matches host 3.11 |
| Airflow | `apache/airflow:3.4.0` | Tag exists on Docker Hub | Enhancement; Compose profile `airflow` |
| Kafka UI | `provectuslabs/kafka-ui:v0.7.2` | Tag exists on Docker Hub | Enhancement; Compose profile `tools` |
| Streamlit | pinned in `dashboard/requirements.txt` | Pending install check | Version verified when the image builds |

## Compatibility notes

- **Spark ↔ connector:** Spark 4.3.0 is published for Scala 2.13; the connector
  `spark-sql-kafka-0-10_2.13:4.3.0` and
  `spark-token-provider-kafka-0-10_2.13:4.3.0` are available. The connector JARs
  are baked into the Spark image at build time so the job never downloads
  dependencies at startup.
- **Java:** Spark 4.x supports Java 17/21; the image pins Java 17, matching the
  Scala 2.13 build.
- **Kafka protocol:** local broker uses `PLAINTEXT`; NiFi's
  `Kafka3ConnectionService` must explicitly use `PLAINTEXT` (the blueprint warns
  that its default may be SSL).
- **NiFi 2.x authentication:** NiFi 2.x requires single-user or OIDC
  authentication. The local setup uses single-user credentials from `.env`
  (never committed).
- **Memory:** the host is an 8 GB machine. NiFi and Spark heaps are deliberately
  small (512 MB / 768 MB); Airflow and Kafka UI are optional profiles.

## Pending verification (resolved during later phases)

- [ ] Actual Java/Python/Scala versions inside the Spark image.
- [ ] Connector JAR loads and streaming query starts.
- [ ] NiFi 2.12 processor/controller-service property names used by the flow.
- [ ] NiFi Kafka `PLAINTEXT` connection service behavior.
- [ ] Streamlit version supports `st.fragment(run_every=...)`.
