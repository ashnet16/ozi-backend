# Changelog

All notable changes to ozi-backend are recorded here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Changed

- `make lint`, and so CI, also checks import order with `isort --check-only` (settings in `pyproject.toml`). Existing imports were sorted.
- Upgraded every dependency with a known vulnerability, so the CI `pip-audit` scan passes: kafka-python 2.3.2, orjson 3.13.0, qdrant-client 1.20.0 (search now calls `query_points`, which replaced `search`), torch 2.15.0, transformers 5.27.0, sentence-transformers 6.3.0, FastAPI 0.166.0 with pydantic 2.14.4, aiohttp 3.14.5 and python-dotenv 1.2.4. The consumers, poller and API images now use Python 3.11 and upgrade pip and setuptools. The e5 embeddings are unchanged (cosine similarity 1.000000 with the old versions), so existing Qdrant vectors stay valid.
- Relicensed from AGPL-3.0-only to Apache-2.0. Earlier versions remain available under the licenses they were released under.

### Added

- The tests have a fake OpenAI-compatible embeddings endpoint, `FakeEmbeddingServer` in `tests/fakes.py`. `conftest.py` starts one on 127.0.0.1 and points `EMBED_URL` and `EMBED_MODEL` at it, and the `embedding_server` fixture gives a test the texts and model names it received. `FakeSentenceTransformer` now counts how many times it is loaded.
- A pipeline test that checks each Qdrant point carries the embedding of its own cast's normalized text. The tests' fake embedder is now a shared function, `embed_text`, in `tests/fakes.py`.
- Continuous integration (`.github/workflows/ci.yml`): lint, type-check, tests and a build of each image, with a `pip-audit` scan that fails on any known vulnerability, on every pull request and push to `main`. `make lint` now also runs `black --check`, and `make type-check` checks each service separately. flake8 now reads its settings from `.flake8`, since it ignored the ones in `pyproject.toml`. Existing code was formatted with black and its type errors fixed. (#25)
- Support for cast deletes (`CAST_REMOVE`) and reaction removes (`REACTION_REMOVE`). The poller publishes cast removes to `farcaster.events.add` and reaction removes to `farcaster.events.other` instead of the dead-letter topic. The analytics consumer records each removed message in a new `removed_messages` table and keeps the original rows; new views `api.live_casts`, `api.live_comments` and `api.live_reactions` leave removed rows out. The embedder deletes a removed cast's point from Qdrant. Every handled message now carries a `removed` field listing the messages its merge displaced. (#29)
- The API runs generated and `/query` SQL as a read-only role, `ozi_query`, that can read only the `live_*` views. Set `OZI_QUERY_PASSWORD` in `.env`.
- Poller messages are keyed by fid, so each author's messages stay in order within a partition.
- Test scenarios for cast and reaction removes in `analytics/message_sample.json`, with the expected result of each in `analytics/message_sample_expected.json`. The sample's timestamps are shifted to November 2026, so its hashes and signatures no longer verify.
- Two more removal scenarios in `make devnet-seed`: a reply that is deleted, and a like that is removed and then added again. The expected state and `--manifest` output include them, with a new `deleted_replies` entry.

### Changed

- The poller looks up a handler class per message type in `producers/handlers/` instead of branching on the type; adding a type means adding a handler. A handler error's dead-letter reason now names the handler, e.g. `Transformation error: CastAddHandler failed: …`.
- The SQL prompt describes the `live_*` views instead of the tables.
- `.gitignore` also ignores virtualenvs and build output: `.venv/`, `venv/`, `dist/`, `build/`, `target/` and `node_modules/`.
- The readme identifies ozi-backend as v2 of the archived [Ozi](https://github.com/ashnet16/ozi) project.

### Fixed

- Profile updates (`USER_DATA_ADD`) are published to Kafka instead of failing in the poller and going to the dead-letter topic.
- The embedder image's default command runs `consumer` instead of the misspelled `comsumer.py`.
- `analytics/readme.md` describes the tables as they are; it listed columns that do not exist.
- The readme describes the consumers' timed flush; it said they write only when a batch of 100 fills.

### Removed

- The unused orjson pin in the producers, consumers and API requirements. No code imports it and no other dependency needs it; its 3.13.0 release has four known vulnerabilities (PYSEC-2026-4403 to PYSEC-2026-4406) with no fixed version, which failed the CI `pip-audit` scan.
- The unused DuckDB setup script (`analytics/init_db.py`). Postgres stores all analytics data.
- Unused files: `sample_prompt.txt`, `build.py` (the poller image compiles the protos), and the root `requirements.txt` (each service has its own).
- The `grpc-poll` script entry in `pyproject.toml`, which pointed to a module that does not exist.

## [0.1.0] - 2026-11-20

First tagged release.

### Added

- Snapchain gRPC poller that publishes merge events to Kafka as a JSON envelope (`schema_version` `v1`).
- Analytics consumer writing casts, comments and reactions to Postgres.
- Embedding consumer writing casts and comments to Qdrant (`intfloat/multilingual-e5-base`).
- FastAPI service for semantic search and LLM-generated SQL, with Redis caching.
- Local Snapchain devnet (`make snapchain-up`) and settings for a hosted Snapchain endpoint: TLS and an API-key header.
- Developer guide in the readme.
- `CONTRIBUTING.md` with Developer Certificate of Origin sign-off.

### Changed

- Postgres rows and Qdrant points are keyed on the message hash. Snapchain event ids are unique only within a shard. Existing tables are migrated on startup.
- Relicensed from MIT to AGPL-3.0-only. Earlier commits remain available under MIT.

### Fixed

- Message timestamps are converted from the Farcaster epoch (2021-01-01 UTC); they were previously 273 days off.
- Message hashes are stored as hex instead of a scrambled encoding.
- The poller reconnects after a stream error instead of reusing a failed channel.

### Removed

- The AWS EC2 deploy script.
- Leftover Neynar social-graph features.

[Unreleased]: https://github.com/ashnet16/ozi-backend/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/ashnet16/ozi-backend/releases/tag/v0.1.0
