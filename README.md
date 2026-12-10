# Distributed Data Platform

[![Tests](https://github.com/sephppx/distributed-data-platform/actions/workflows/tests.yml/badge.svg)](https://github.com/sephppx/distributed-data-platform/actions/workflows/tests.yml)

A local-first, containerized data platform demonstrating cache behavior, data ingestion, distributed processing patterns, analytical indexing, and visualization using football datasets.

**Python · Docker Compose · Redis · MongoDB · Apache Spark · Elasticsearch · Kibana · GitHub Actions**

The project brings together two independently deployable environments: a Redis-backed API with reproducible traffic experiments, and a Spark analytics pipeline with persistent storage and searchable dashboards.

## Project highlights

| Area | Validated result |
|---|---|
| Containerization | 6 custom service images built successfully |
| Cache experiments | 2,000 requests across Uniform and Zipf workloads, zero request errors |
| Cache hit rate | 83.40% Uniform; 88.60% Zipf |
| Data processing | 1,053 raw matches; 1,031 after cleaning |
| Analytical indexing | 565 documents across 8 Elasticsearch indices, zero indexing failures |
| Data consistency | All 565 analytical documents validated against MongoDB |
| Performance benchmarks | 80 MongoDB and 200 Spark measurements |
| Automated testing | 6 analytics and Spark test scripts plus a cache smoke test configured in CI |

## Architecture

The two environments use separate Docker Compose projects. They demonstrate complementary system design patterns rather than a single shared data flow.

```mermaid
flowchart LR
    subgraph Cache["Cache and traffic simulation"]
        TG[Traffic Generator] --> CA[Cache API]
        TG --> MA[Metrics API]
        CA -->|Lookup and store| R[(Redis)]
        CA -->|Cache miss| SA[Source API]
        SA --> DS[Local snapshots]
        SA -. Optional live mode .-> WEB[External data source]
        MA --> MET[Experiment metrics]
    end
```

```mermaid
flowchart LR
    subgraph Analytics["Analytics and indexing"]
        DATA[Match dataset] --> IN[Ingestion]
        IN --> RAW[(MongoDB raw matches)]
        RAW --> SP[Apache Spark]
        SP --> CL[Cleaning and aggregation]
        CL --> RES[(MongoDB analytical results)]
        CL --> EXP[Elasticsearch exporter]
        EXP --> ES[(Elasticsearch)]
        ES --> KI[Kibana]
        OBJ[Saved objects] --> SETUP[Kibana setup]
        SETUP --> KI
    end
```

| Component | Responsibility |
|---|---|
| Source API | Football queries backed by local snapshots or an optional live source |
| Cache API | Cache-aside lookup, upstream requests, Redis writes and TTL |
| Traffic Generator | Seeded Uniform and Zipf workloads with configurable arrival patterns |
| Metrics API | In-memory collection of request outcomes and latency metrics |
| Ingestion | Load the bundled match dataset into MongoDB using idempotent upserts |
| Analytics | Clean and aggregate match data using Spark RDDs; persist and export results |
| Redis | Configurable cache capacity, expiration and eviction |
| MongoDB | Persistent raw and analytical data |
| Elasticsearch | Explicit index mappings and deterministic document IDs |
| Kibana | Interactive visualizations and automated saved-object import |

## Quick start

### Requirements

- Docker with the Compose v2 plugin (Docker Desktop is suitable for local use).
- Bash, curl and Python 3 for the cache experiment runner.
- Sufficient Docker memory for MongoDB, Spark, Elasticsearch and Kibana to run together.
- Optional: a Python virtual environment for generating charts on the host.

No separate local installation of Redis, MongoDB, Spark, Elasticsearch or Kibana is required. Run all commands from the repository root. Initial builds require internet access to download images and dependencies; the default experiment workload uses local data snapshots.

Optional configuration:

```bash
cp .env.example .env
```

### 1. Cache environment

Run a short, end-to-end smoke test:

```bash
bash experiments/cache/zipf.sh --smoke
```

The runner builds and starts the required services, checks readiness and padding, resets the dedicated Redis instance and metrics, generates 30 requests, and validates the collected metrics and CSV row count. The services remain running afterward.

To run the complete distribution comparison sequentially:

```bash
bash experiments/cache/uniform.sh
bash experiments/cache/zipf.sh
```

Inspect the running APIs:

```bash
curl -fsS 'http://127.0.0.1:8000/consulta?tipo=Q5'
curl -fsS http://127.0.0.1:9000/resumen
curl -fsS http://127.0.0.1:9000/resumen/tipos
```

The cache experiment runner uses the default host API ports (8000 and 9000). Do not run experiments concurrently or against an instance containing data you need: the runner recreates its cache services and clears the dedicated Redis database between runs.

Stop the environment:

```bash
docker compose -f compose.cache.yml down
```

### 2. Analytics environment

Start the ingestion and analytics pipeline without Kibana:

```bash
docker compose -f compose.analytics.yml up --build -d
docker compose -f compose.analytics.yml logs -f ingestion analytics
```

The ingestion and analytics jobs are batch processes. Successful completion is indicated by exit code 0, rather than by a continuously running container. Check their status with:

```bash
docker compose -f compose.analytics.yml ps -a
```

To start the complete environment including visualization:

```bash
docker compose -f compose.analytics.yml --profile visualizacion up --build -d
docker compose -f compose.analytics.yml --profile visualizacion logs kibana-setup
```

Kibana is available at http://127.0.0.1:5603 once ready. The setup job imports the saved objects automatically. Elasticsearch is available at http://127.0.0.1:9202.

Inspect the Elasticsearch indices and their document counts:

```bash
curl -fsS 'http://127.0.0.1:9202/_cat/indices?v'
```

Stop the analytics environment while retaining its named data volumes:

```bash
docker compose -f compose.analytics.yml --profile visualizacion down
```

**Data reset:** adding `-v` to this command deletes the Compose project's named data volumes. Use it only when intentionally rebuilding the local dataset and indices from scratch.

## Performance experiments

The following results were obtained on a local development machine. They are measured outcomes for this configuration, not production performance guarantees.

### Redis: request popularity and cache performance

Uniform and Zipf were evaluated with 1,000 requests each, 10 MB Redis maxmemory, `allkeys-lru`, a 300-second TTL, seed 42, Poisson inter-arrival delays, a configured arrival rate of 20 requests/s, and offline data. Zipf uses exponent 1.0. The normal workload has 187 possible cache keys and no artificial padding.

| Metric | Uniform | Zipf |
|---|---:|---:|
| Requests | 1,000 | 1,000 |
| Hits | 834 | 886 |
| Misses | 166 | 114 |
| Request errors | 0 | 0 |
| Hit rate | 83.40% | 88.60% |
| Mean hit latency | 5.74 ms | 4.95 ms |
| Mean miss latency | 11.02 ms | 9.37 ms |
| p95 hit latency | 8.12 ms | 7.79 ms |
| Observed throughput | 15.83 req/s | 16.83 req/s |

Zipf yielded a 5.20 percentage-point increase in hit rate and 31.33% fewer misses in these runs. The generator sends requests sequentially and sleeps between requests, so its configured arrival rate is not a guaranteed end-to-end throughput.

![Cache hit rate by distribution](experiments/cache/results/validated/plots/hit_rate_distribucion.png)

[Validated Redis data and charts](experiments/cache/results/validated/)

The common runner supports ten scenarios:

| Scenario scripts | Configuration varied |
|---|---|
| `uniform.sh`, `zipf.sh` | Request popularity distribution; 1,000 requests |
| `cache_2mb.sh`, `cache_5mb.sh`, `cache_10mb.sh` | Redis maxmemory; 10,000 requests |
| `policy_lru.sh`, `policy_random.sh` | Eviction policy; 10,000 requests |
| `ttl_30s.sh`, `ttl_300s.sh`, `ttl_900s.sh` | TTL; 10,000 requests |

Stress scenarios use query variants and 5,000 bytes of artificial payload padding. All scenario scripts support `--smoke` (30 requests). The runner was smoke-tested in normal and stress configurations, including Random eviction; the eight full stress scenarios have not all been rerun under the corrected padding methodology. Historical artifacts are archived locally and excluded from the repository because they are not equivalent to the validated results. TTL expiration can also affect capacity and eviction experiments.

Each run has an independent directory in `runtime/cache/runs/`, including its configuration. Only validated full runs populate `runtime/cache/data/`. To generate charts, use a Python environment with `experiments/cache/requirements.txt` installed:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r experiments/cache/requirements.txt
python experiments/cache/plots/generar_graficos.py
```

Charts are written to `runtime/cache/plots/`. Missing stress-scenario inputs are reported and the corresponding charts are skipped.

### MongoDB: writes, reads and indexing

The benchmark uses 1,053 raw documents, one warm-up and ten measured repetitions for each variant. Temporary benchmark collections are isolated from the source collection and cleaned up after execution.

| Operation | Mean time |
|---|---:|
| Upsert without secondary index | 64.896 ms |
| Upsert with season index | 62.237 ms |
| `insert_many` without secondary index | 7.797 ms |
| MongoDB `find()` | 32.461 ms |
| Spark `parallelize().count()` | 173.224 ms |
| Combined read and Spark count | 205.685 ms |

For the season 2024 query, both search variants returned 105 documents:

| Search configuration | Documents examined | Mean latency |
|---|---:|---:|
| Without season index | 1,053 | 1.023 ms |
| With season index | 105 | 0.563 ms |

The secondary index reduced documents examined by 90.03% and measured mean search latency by 44.97%. The write measurements have substantial variance; they do not establish that adding a secondary index improves write performance. Upserts are retained for ingestion because they support idempotency.

### Spark: partitions and data volume

Five scenarios cover eight queries with five measured repetitions per query, producing 200 measurements.

| Clean matches | Partitions | Mean across 8 queries |
|---:|---:|---:|
| 1,031 | 1 | 68.00 ms |
| 1,031 | 2 | 75.71 ms |
| 1,031 | 4 | 142.68 ms |
| 515 | 1 | 72.42 ms |
| 257 | 1 | 61.21 ms |

For this small dataset and local Spark execution, increasing partitions did not improve average query latency. Task scheduling, coordination and other fixed costs can outweigh parallelism benefits. Partitions are not equivalent to worker nodes.

![Spark partition effect](benchmarks/spark/results/validated/plots/efecto_particiones.png)

[Validated MongoDB and Spark data and charts](benchmarks/spark/results/validated/)

### Reproduce the MongoDB and Spark benchmarks

Run the analytics quick start first to populate MongoDB. Then, from the repository root:

```bash
mkdir -p runtime/spark
for script in benchmark_mongo.py experimentos.py; do
  docker compose -f compose.analytics.yml run --rm --no-deps \
    -e PYTHONPATH=/app:/benchmarks \
    -e SPARK_BENCHMARK_DIR=/benchmark_results \
    -v "$PWD/benchmarks/spark:/benchmarks:ro" \
    -v "$PWD/runtime/spark:/benchmark_results" \
    analytics python "/benchmarks/$script" || break
done
```

With a Python virtual environment activated:

```bash
python -m pip install -r benchmarks/spark/requirements.txt
python benchmarks/spark/analizar_resultados.py
```

CSV results and generated charts are written to `runtime/spark/` and `runtime/spark/plots/`, respectively.

## Analytics results

MongoDB uses the database `distributed_data_platform`, with `partidos` for the raw match dataset and `analytics_results` for the analytical outputs. Spark cleans and aggregates the raw data using RDD operations. The validated pipeline produces nine MongoDB analytical documents and exports eight result types to Elasticsearch.

| Query | Elasticsearch index | Documents |
|---|---|---:|
| Q1 | `team-records` | 163 |
| Q2 | `team-goals` | 163 |
| Q3 | `team-performance` | 163 |
| Q4 | `match-outcomes` | 3 |
| Q5 | `global-goal-stats` | 1 |
| Q6 | `matches-by-month` | 52 |
| Q7 | `top-scoring-teams` | 10 |
| Q8 | `highest-scoring-matches` | 10 |
| | **Total** | **565** |

The exporter uses explicit mappings and deterministic IDs. Re-exporting the same results does not accumulate duplicate documents; replacing the contents of an index is not an atomic operation. The consistency test compares the Elasticsearch outputs with the corresponding MongoDB analytical results.

## Kibana dashboards

The saved-object import configures Data Views, visualizations and dashboards covering team performance, match results and goals, and temporal evolution. Interactive filters are available where the indexed dimensions support them.

### Team records

![Team records](docs/screenshots/team-records.png)

### Match outcomes

![Match outcomes](docs/screenshots/match-outcomes.png)

### Team performance

![Team performance](docs/screenshots/team-performance-table.png)

## Testing and continuous integration

The [GitHub Actions workflow](.github/workflows/tests.yml) is configured to run on pushes and pull requests. It has two independent jobs with read-only repository permissions and explicit timeouts:

| Job | Coverage |
|---|---|
| Analytics and Spark Tests | Build the analytics image; query correctness, invariants, cleaning, export preparation, experiment CSV and partition consistency |
| Cache Integration Tests | Validate Compose configuration; run the Zipf smoke test; stop the stack afterward |

The corresponding six analytics/Spark scripts and cache smoke test have passed locally. Hosted GitHub Actions execution remains to be verified after publication.

To run the four analytics tests locally (no database required):

```bash
for test in test_consultas.py test_invariantes.py test_limpieza.py test_elasticsearch_export.py; do
  docker compose -f compose.analytics.yml run --rm --no-deps \
    -e PYTHONPATH=/app -v "$PWD/tests:/tests:ro" \
    analytics python "/tests/$test" || break
done
```

The Spark tests `test_experimentos.py` and `test_particiones.py` use the same analytics image with the benchmark and test directories mounted:

```bash
for test in test_experimentos.py test_particiones.py; do
  docker compose -f compose.analytics.yml run --rm --no-deps \
    -e PYTHONPATH=/app:/benchmarks:/tests \
    -v "$PWD/benchmarks/spark:/benchmarks:ro" \
    -v "$PWD/tests:/tests:ro" \
    analytics python "/benchmarks/$test" || break
done
```

After running the full analytics pipeline, the two infrastructure integration tests can be run locally:

```bash
for test in test_elasticsearch_integracion.py test_consistencia_pipeline.py; do
  docker compose -f compose.analytics.yml run --rm --no-deps \
    -e PYTHONPATH=/app -v "$PWD/tests:/tests:ro" \
    analytics python "/tests/$test" || break
done
```

## Configuration and security

| Host endpoint | Default port |
|---|---:|
| Cache API | 8000 |
| Metrics API | 9000 |
| MongoDB | 27019 |
| Elasticsearch | 9202 |
| Kibana | 5603 |

All five published endpoints are bound to `127.0.0.1`. Redis and Source API communicate over the internal Compose network and do not publish host ports. The `.env.example` file documents configurable database/visualization ports and cache settings; the runner explicitly selects its scenario settings and forces offline data access. Runtime files and `.env` are excluded from Git. Service-level `.dockerignore` files exclude unnecessary build-context files.

Direct Python dependencies are pinned to tested versions. This improves build reproducibility but does not fully lock transitive dependencies or base image digests.

This is a local demonstration, not a hardened deployment. Elasticsearch security is disabled in the local configuration, the APIs use development servers, and the stack has no production authentication/TLS setup. Do not expose it directly to the internet.

## Repository layout

```text
services/                  Six custom Python services
compose.cache.yml          Cache and traffic environment
compose.analytics.yml      Analytics and optional visualization environment
elasticsearch/mappings/    Index mappings
kibana/                    Saved objects and automated import script
experiments/cache/         Scenario scripts, plotting tools and validated results
benchmarks/spark/          Benchmark code, tests and validated results
tests/                     Analytics and integration tests
.github/workflows/         Continuous integration configuration
docs/screenshots/          Kibana screenshots
runtime/                   Local generated artifacts (ignored by Git)
.env.example               Example environment configuration
```

## Design decisions and limitations

- Separate Compose projects isolate the two workflows and allow independent execution.
- Local snapshots make the default workload reproducible without depending on live scraping availability. Optional live collection is not required by the quick start or CI.
- Idempotent ingestion and deterministic analytical document IDs support repeatable processing, but do not guarantee exactly-once delivery or atomic multi-store updates.
- The cache metrics service keeps its events in memory; it is intended for bounded experiments, not durable observability at production scale.
- Spark runs in local mode (`local[2]` in Compose); MongoDB and Elasticsearch are single-node services. The project does not implement a multi-node cluster, high availability, or autoscaling.
- Redis distribution results are based on one full run per distribution. MongoDB and Spark timings are local benchmarks, with meaningful timing variance and limited dataset sizes. They are not production SLAs or evidence of horizontal scalability.

## Project context and contributors

This platform originated from a university Distributed Systems project developed collaboratively by **Felipe Bustos López** and **Jonathan Flores Torres**. The portfolio version was subsequently restructured to emphasize infrastructure organization, local deployment, reproducibility, validation and technical documentation.

**Felipe Bustos López**

- MongoDB and Apache Spark analytics pipeline
- Elasticsearch integration and deterministic indexing
- Docker-based infrastructure and local reproducibility
- Integration and consistency testing
- Redis cache and workload experimentation
- Portfolio refactoring, validation and technical documentation

**Jonathan Flores Torres**

- Collaboration on the original distributed systems project
- Kibana dashboards, Data Views and visualization setup

Football data originates from Soccerway; the project uses local snapshots for its default demonstrations. Third-party data and assets remain subject to their applicable rights and terms. No license for third-party material is implied.
