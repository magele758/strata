# Strata — 一个目录同时完成事务写入、全文检索、向量召回和列式统计

60 秒内在一个本地目录里建表、写入并查回一行，不必再为同一个单机应用同时守着事务库、全文索引、向量库和列式引擎四个进程。

## 90 秒快速体验

本机需要 Rust 和 cargo。第一次 `cargo run` 要下载并编译依赖，往往会超过 90 秒。编译完成后，下面三条命令会在大约 60 秒内建好一个目录、写入一行并做完整性检查。

```bash
git clone --depth 1 https://github.com/magele758/strata
cd strata
cargo run -- init ./demo
cargo run -- exec ./demo --sql "CREATE TABLE t (id INT PRIMARY KEY, name TEXT); INSERT INTO t VALUES (1, 'a'); SELECT * FROM t;"
cargo run -- check ./demo
```

唯一出口。桥接尖刀：`strata`

## 诚实对比（/vs）

| 维度 | 本项目 | 常见替代方案 / 旧工作流 |
| --- | --- | --- |
| 单机应用要同时做事务、全文、向量和列式统计 | 一个目录、一次提交，四类访问在同一套页和日志里 | SQLite 或 Postgres 外挂向量文件和独立全文索引，靠应用层双写维持一致 |
| 大规模分析和现成生态 | 列存只是提交日志喂出来的本地副本，不是分布式数仓 | ClickHouse 或 DuckDB 做大规模分析仍然更合适 |
| 向量规模、过滤和专用协议 | 近邻查询跟表放在一起，维度有上限，距离是 L2 | 专用向量库在规模和过滤上仍然更合适 |
| 权限、在线复制、托管 | 一个进程持有锁，副本不会实时追日志，也不会自动选主 | Postgres 的权限、复制和托管更完整，主任务需要这些就继续用它 |

## 不适用边界（When Not to Use）

- 不适合要分布式事务、实时追日志副本或自动选主的人。`replicate` 只拷贝已经提交的页，`RangeCluster` 不是分布式事务。
- 不适合已经把分析放在 ClickHouse 或 DuckDB、把向量放在专用向量库、把事务放在 Postgres 上且各自够用的人。本项目不打算在这些专项上取胜。
- 不适合需要 TLS、扩展查询协议、可串行化隔离，或超过 128 个连接的服务。`serve` 只讲 Postgres 简单查询子集，隔离级别是快照隔离。
- Limitations: 全文检索是合取式打分，近邻查询是 L2，向量维度上限是 768。同一行的两次更新会冲突。第二进程打开同一目录会失败。
- When not to use: 主任务是多机高可用或分析型数仓时，继续用现在的专用数据库。

## 实机演示与验证

仓库里没有截图或 GIF。可复现的 60 秒体验就是上面的 `init`、`exec`、`check`：成功时 `exec` 查回刚插入的那一行，`check` 检查该目录。编译完成后这三条命令应当在一分钟内结束。

还要用测试确认掉电后已提交的行还在，可以跑：

```bash
cargo test --test product durability_survives_discarded_cache
```

## 技术说明（原文保留）

Single-node composable database. One transactional heap, several access methods, and a columnar replica fed by the commit log. It is not a distributed engine and it does not try to beat ClickHouse, Qdrant, or Postgres at their own jobs.

## Run

```bash
cargo run -- init ./demo
cargo run -- exec ./demo --sql "CREATE TABLE t (id INT PRIMARY KEY, name TEXT); INSERT INTO t VALUES (1, 'a'); SELECT * FROM t;"
cargo run -- shell ./demo
cargo run -- check ./demo
cargo run -- backup ./demo ./demo.bak
cargo run -- serve ./demo --addr 127.0.0.1:7432 --password secret
cargo run -- replicate ./demo ./demo-replica
```

`exec` is auto-commit. `shell` and `serve` keep a session, so `BEGIN` / `COMMIT` stick on that connection.

Library entry points are `Database::create`, `Database::open`, `Database::execute`, and `Database::execute_session`.

## SQL

`CREATE/DROP TABLE`, `CREATE/DROP INDEX ... USING btree|inverted|hnsw`, `INSERT`, `UPDATE`, `DELETE`, `SELECT` with `WHERE`, `JOIN`, `GROUP BY`, `ORDER BY`, `LIMIT`, aggregates `count/sum/avg/min/max`, `EXPLAIN`, `BEGIN/COMMIT/ROLLBACK`, `VACUUM`, `FLUSH COLUMNAR`, `CHECKPOINT`, `SHOW TABLES`, `DESCRIBE`, `SHOW STATS`.

Types: `INT`, `FLOAT`, `BOOL`, `TEXT`, `VECTOR(n)`. A vector literal is the text `'[1,0,0]'`.

```sql
CREATE INDEX t_name ON t USING inverted (name);
SELECT name FROM t WHERE search(name, 'hello');

CREATE INDEX t_v ON t USING hnsw (v);
SELECT id FROM t WHERE knn(v, '[1,0,0]', 5);
```

`search` is conjunctive BM25. `knn` is L2. HNSW dimensions are 1..=768.

## What is actually durable

- 4KB pages, checksummed. Torn pages fail the checksum.
- Commit appends the commit record, releases the database lock, then one leader fsyncs every commit that joined within `group_commit_ms` (default 2). The commit timestamp is published only after that fsync.
- Recovery replays page images from the last checkpoint, then undoes a loser's tuples. It does not restore that loser's whole page when the mutation recorded a logical operation.
- `Database::simulate_crash` drops the cache without a checkpoint. The next `open` must rebuild from the WAL. Normal drop checkpoints.
- One process holds `strata.lock`. A second open fails.
- Two write transactions can change different rows at the same time. Undo clears that transaction's tuple stamps and leaves the other row in place. Two updates of the same row still conflict. The statement itself still holds the database lock.

`replicate` copies every committed page image from the primary WAL into another directory. That standby can be opened and read. It does not tail the log live, and it does not elect a new leader.

`strata::cluster::RangeCluster` routes an integer primary key named `id` across local shard directories. It is not a distributed transaction and it is not Raft. `BEGIN`, joins, and updates that change `id` return a `cross-shard` error.

`serve` accepts at most 128 connections. `strata::pgwire::serve_simple` speaks a Postgres simple-query subset, without TLS and without the extended protocol.

Isolation is snapshot isolation, not serializable.

## Access methods and the columnar replica

B+tree keys include the row id, so an update can leave the old version visible to older snapshots. Uniqueness is checked by visibility, not by a single key.

Inverted and HNSW indexes live in the same page file and the same WAL group as the heap. They are not side databases.

`FLUSH COLUMNAR` applies committed logical operations to Parquet segments under `col/`. A scan uses that replica only when it has caught up to the WAL. Otherwise it reads the heap. `EXPLAIN` prints `SeqScan`, `IndexScan`, or `ColumnarScan`.

## Layout

```
demo/
  data.pages
  wal.log
  catalog.bin
  strata.lock
  col/
```

License: Apache-2.0.
