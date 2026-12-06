#!/usr/bin/env bash
set -eu
opts=(-Dfs.defaultFS=hdfs://namenode:9000 -Ddfs.replication=1 -Ddfs.namenode.name.dir=file:///store/name -Ddfs.datanode.data.dir=file:///store/data -Ddfs.permissions.enabled=false)
if [[ "$1" == namenode && ! -f /store/name/current/VERSION ]]; then
  mkdir -p /store/name
  [[ -z "$(ls -A /store/name)" ]] || { echo 'Incomplete NameNode metadata requires inspection' >&2; exit 1; }
  hdfs namenode "${opts[@]}" -format -nonInteractive
fi
exec hdfs "$1" "${opts[@]}"
