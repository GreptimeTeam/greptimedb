# Configurations

- [Configurations](#configurations)
  - [Table name cache](#table-name-cache)
  - [Standalone Mode](#standalone-mode)
  - [Distributed Mode](#distributed-mode)
    - [Frontend](#frontend)
    - [Metasrv](#metasrv)
    - [Datanode](#datanode)
    - [Flownode](#flownode)

## Table name cache

Set `GREPTIMEDB_TABLE_NAME_CACHE_MAX_INFLIGHT_BATCHES` before starting a frontend,
standalone, datanode or flownode process to limit concurrent table name lookups
per cache instance. The default is 8. Values outside 1–65535 or invalid values
use the default. Each batch reads up to 128 keys. The queue holds up to twice
that many keys per concurrent batch (2,048 by default). When full, new misses
wait for space. Cache hits and lookups that join an active read bypass the queue.

## Standalone Mode

{{ toml2docs "./standalone.example.toml" }}

## Distributed Mode

### Frontend

{{ toml2docs "./frontend.example.toml" }}

### Metasrv

{{ toml2docs "./metasrv.example.toml" }}

### Datanode

{{ toml2docs "./datanode.example.toml" }}

### Flownode

{{ toml2docs "./flownode.example.toml"}}