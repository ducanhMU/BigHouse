#!/bin/sh
# Cấu hình Elasticsearch: ILM + template cho log, role + user cho từng dịch vụ.
set -eu
ES=http://elasticsearch:9200
put() { # put <path> <json>
  code=$(curl -s -o /tmp/r -w '%{http_code}' -u "elastic:$ELASTIC_PASSWORD" -X PUT "$ES$1" -H 'Content-Type: application/json' -d "$2")
  case "$code" in 2*) echo "OK   $1" ;; *) echo "LỖI $1 -> HTTP $code: $(cat /tmp/r)"; exit 1 ;; esac
}

put /_ilm/policy/lakehouse-logs "{\"policy\":{\"phases\":{
  \"hot\":{\"actions\":{\"rollover\":{\"max_age\":\"1d\",\"max_primary_shard_size\":\"5gb\"}}},
  \"delete\":{\"min_age\":\"${ES_LOG_RETENTION_DAYS}d\",\"actions\":{\"delete\":{}}}}}}"

put /_index_template/lakehouse-logs '{"index_patterns":["logs-docker-*"],"data_stream":{},"priority":300,
  "template":{"settings":{"index.lifecycle.name":"lakehouse-logs","number_of_replicas":0},
  "mappings":{"properties":{"@timestamp":{"type":"date"},"message":{"type":"text"},
  "container":{"properties":{"name":{"type":"keyword"}}},"log":{"properties":{"level":{"type":"keyword"}}}}}}}'

put /_security/role/logs_writer '{"cluster":["monitor","read_ilm","read_pipeline"],
  "indices":[{"names":["logs-docker-*"],"privileges":["create_doc","auto_configure","view_index_metadata"]}]}'
put /_security/role/logs_reader '{"indices":[{"names":["logs-docker-*"],"privileges":["read","view_index_metadata"]}]}'
# OpenMetadata tạo index với tiền tố "om" (ELASTICSEARCH_CLUSTER_ALIAS) — chỉ được đụng index của nó
put /_security/role/openmetadata '{"cluster":["monitor","manage_index_templates","manage_ilm","manage"],
  "indices":[{"names":["om_*","om-*"],"privileges":["all"]}]}'

user() { put "/_security/user/$1" "{\"password\":\"$2\",\"roles\":[\"$3\"]}"; }
user filebeat     "$ES_FILEBEAT_PASSWORD"     logs_writer
user grafana      "$ES_GRAFANA_PASSWORD"      logs_reader
user serving_ops  "$ES_SERVING_OPS_PASSWORD"  logs_reader
user openmetadata "$ES_OPENMETADATA_PASSWORD" openmetadata
echo "es-init: xong"
