# Имена групп задаются клиентам. У ресурса permission нет поля group_id.
locals {
  consumer_groups = {
    nifi  = "spx-nifi"
    all   = "spx-all"
    alarm = "spx-alarm"
  }
  clients = {
    producer = {
      group_id = null
      grants   = { binary = "PRODUCER" }
    }
    nifi = {
      group_id = local.consumer_groups.nifi
      grants   = { binary = "CONSUMER", all = "PRODUCER", alarm = "PRODUCER" }
    }
    raw = {
      group_id = local.consumer_groups.all
      grants   = { all = "CONSUMER" }
    }
    alerts = {
      group_id = local.consumer_groups.alarm
      grants   = { alarm = "CONSUMER" }
    }
  }
}

resource "yandex_mdb_kafka_user" "client" {
  for_each            = local.clients
  cluster_id          = yandex_mdb_kafka_cluster.demo.id
  name                = each.key
  password_wo         = var.kafka_password
  password_wo_version = var.password_version

  dynamic "permission" {
    for_each = each.value.grants
    content {
      topic_name = yandex_mdb_kafka_topic.stream[permission.key].name
      role       = "ACCESS_ROLE_TOPIC_${permission.value}"
    }
  }
}
