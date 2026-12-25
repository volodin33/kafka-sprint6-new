locals {
  topic_names = {
    binary = "telemetry.binary"
    all    = "all"
    alarm  = "alarm"
  }

  partitions         = 3
  replication_factor = 1
  min_isr            = 1
  retention_ms       = 86400000  # 24 часа
  segment_bytes      = 134217728 # 128 МиБ
  max_message_bytes  = 1048576   # 1 МиБ
}

resource "yandex_mdb_kafka_topic" "stream" {
  for_each           = local.topic_names
  cluster_id         = yandex_mdb_kafka_cluster.demo.id
  name               = each.value
  partitions         = local.partitions
  replication_factor = local.replication_factor

  topic_config {
    cleanup_policy      = "CLEANUP_POLICY_DELETE"
    retention_ms        = local.retention_ms
    segment_bytes       = local.segment_bytes
    min_insync_replicas = local.min_isr
    max_message_bytes   = local.max_message_bytes
    compression_type    = "COMPRESSION_TYPE_PRODUCER"
  }
}
