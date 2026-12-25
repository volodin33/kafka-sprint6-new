mock_provider "yandex" {}

variables {
  folder_id      = "testfolder0000000000"
  client_ipv4    = "192.0.2.10"
  allow_any_ipv4 = false
  kafka_password = "MockOnly123456!"
}

run "cluster" {
  command = plan
  assert {
    condition = (
      yandex_mdb_kafka_cluster.demo.name == "sprint6-new" &&
      yandex_mdb_kafka_cluster.demo.environment == "PRODUCTION" &&
      yandex_mdb_kafka_cluster.demo.config[0].version == "4.2" &&
      one(yandex_mdb_kafka_cluster.demo.config[0].zones) == "ru-central1-a" &&
      length(yandex_mdb_kafka_cluster.demo.subnet_ids) == 1 &&
      !yandex_mdb_kafka_cluster.demo.config[0].kafka_ui[0].enabled &&
      tonumber(yandex_mdb_kafka_cluster.demo.config[0].kafka[0].kafka_config[0].default_replication_factor) == 1 &&
      yandex_mdb_kafka_cluster.demo.config[0].brokers_count == 1 &&
      !yandex_mdb_kafka_cluster.demo.config[0].schema_registry &&
      yandex_mdb_kafka_cluster.demo.config[0].kafka[0].kafka_config[0].auto_create_topics_enable == false
    )
    error_message = "Проверьте кластер, зоны, автосоздание топиков и Schema Registry."
  }
  assert {
    condition     = toset(keys(yandex_vpc_subnet.demo)) == toset(["ru-central1-a", "ru-central1-d", "ru-central1-e"]) && output.broker_count == 1
    error_message = "Один брокер, три существующие подсети."
  }
}

run "topics" {
  command = plan
  assert {
    condition = (
      length(yandex_mdb_kafka_topic.stream) == 3 &&
      toset([for t in yandex_mdb_kafka_topic.stream : t.name]) == toset(["telemetry.binary", "all", "alarm"]) &&
      alltrue([for t in yandex_mdb_kafka_topic.stream :
        t.partitions == 3 && t.replication_factor == 1 &&
        tonumber(one(t.topic_config).min_insync_replicas) == 1 &&
        one(t.topic_config).cleanup_policy == "CLEANUP_POLICY_DELETE" &&
        tonumber(one(t.topic_config).retention_ms) == 86400000 &&
        tonumber(one(t.topic_config).segment_bytes) == 134217728 &&
        tonumber(one(t.topic_config).max_message_bytes) == 1048576 &&
        one(t.topic_config).compression_type == "COMPRESSION_TYPE_PRODUCER"
      ])
    )
    error_message = "Ошибочные имена, репликация или настройки хранения топиков."
  }
}

run "permissions" {
  command = plan
  assert {
    condition = (
      length(yandex_mdb_kafka_user.client) == 4 &&
      toset(flatten([for u in yandex_mdb_kafka_user.client : [
        for p in u.permission : "${u.name}/${p.topic_name}/${p.role}"
        ]])) == toset([
        "producer/telemetry.binary/ACCESS_ROLE_TOPIC_PRODUCER",
        "nifi/telemetry.binary/ACCESS_ROLE_TOPIC_CONSUMER",
        "nifi/all/ACCESS_ROLE_TOPIC_PRODUCER",
        "nifi/alarm/ACCESS_ROLE_TOPIC_PRODUCER",
        "raw/all/ACCESS_ROLE_TOPIC_CONSUMER",
        "alerts/alarm/ACCESS_ROLE_TOPIC_CONSUMER"
      ])
    )
    error_message = "Проверьте все шесть назначений ролей и отсутствие лишних разрешений."
  }
}

run "clients" {
  command = plan
  assert {
    condition = (
      output.security_protocol == "SASL_SSL" && output.sasl_mechanism == "SCRAM-SHA-512" &&
      output.clients.producer.group_id == null &&
      output.clients.nifi.group_id == "spx-nifi" &&
      output.clients.raw.group_id == "spx-all" &&
      output.clients.alerts.group_id == "spx-alarm" &&
      output.nifi_parameters["kafka.group.id"] == "spx-nifi" &&
      output.nifi_parameters["kafka.topic.binary"] == "telemetry.binary" &&
      output.nifi_parameters["kafka.topic.all"] == "all" &&
      output.nifi_parameters["kafka.topic.alarm"] == "alarm"
    )
    error_message = "Проверьте настройки клиентов и групп."
  }
}

run "reject_open_ingress" {
  command = plan
  variables { client_ipv4 = "0.0.0.0/0" }
  expect_failures = [var.client_ipv4]
}

run "reject_short_password" {
  command = plan
  variables { kafka_password = "short" }
  expect_failures = [var.kafka_password]
}

run "shared_password_reference" {
  command = plan
  assert {
    condition = (
      length(output.clients) == 4 &&
      alltrue([for k, client in output.clients : client.username == k && client.password_env == "TF_VAR_kafka_password"]) &&
      alltrue([for user in yandex_mdb_kafka_user.client : user.password_wo_version == var.password_version])
    )
    error_message = "У каждого из четырёх пользователей должна быть общая переменная пароля и одна версия."
  }
}

run "single_ipv4" {
  command = plan
  assert {
    condition = output.network.client_cidr == "192.0.2.10/32" && anytrue([
      for r in yandex_vpc_security_group.demo.ingress :
      r.protocol == "TCP" && r.port == 9091 && contains(r.v4_cidr_blocks, "192.0.2.10/32")
      if r.protocol == "TCP"
    ])
    error_message = "В обычном режиме должен использоваться адрес клиента с маской /32."
  }
}

run "public_ipv4_tls_only" {
  command = plan
  variables {
    allow_any_ipv4 = true
    client_ipv4    = null
  }
  assert {
    condition = (
      output.network.client_cidr == "0.0.0.0/0" &&
      output.security_protocol == "SASL_SSL" &&
      length([for r in yandex_vpc_security_group.demo.ingress : r.protocol]) == 2 &&
      length([for r in yandex_vpc_security_group.demo.ingress : r if r.protocol == "ANY" && r.predefined_target == "self_security_group"]) == 1 &&
      anytrue([for r in yandex_vpc_security_group.demo.ingress :
        r.port == 9091 && contains(r.v4_cidr_blocks, "0.0.0.0/0")
        if r.protocol == "TCP"
      ])
    )
    error_message = "Для внешних клиентов разрешён только TCP 9091. Второе правило относится к самой группе."
  }
}

run "public_ipv4_overrides_previous_client" {
  command = plan
  variables { allow_any_ipv4 = true }
  assert {
    condition     = output.network.client_cidr == "0.0.0.0/0"
    error_message = "Ранее заданный адрес не должен ограничивать явно включённый публичный доступ."
  }
}
