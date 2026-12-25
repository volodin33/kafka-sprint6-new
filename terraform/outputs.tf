locals {
  servers = join(",", sort([for host in yandex_mdb_kafka_cluster.demo.host : "${host.name}:9091"]))
}

output "cluster_id" {
  value = yandex_mdb_kafka_cluster.demo.id
}

output "broker_count" {
  value = local.layout.total
}

output "bootstrap_servers" {
  value = local.servers
}

output "security_protocol" {
  value = "SASL_SSL"
}

output "sasl_mechanism" {
  value = "SCRAM-SHA-512"
}

output "ca_url" {
  value = "https://storage.yandexcloud.net/cloud-certs/RootCA.pem"
}

output "topics" {
  value = local.topic_names
}

output "consumer_groups" {
  value = local.consumer_groups
}

output "clients" {
  description = "Учётные записи и имя переменной общего пароля. Значение пароля скрыто."
  value = {
    for name, client in local.clients : name => {
      username     = name
      password_env = "TF_VAR_kafka_password"
      group_id     = client.group_id
      permissions  = { for k, role in client.grants : local.topic_names[k] => role }
    }
  }
}

output "nifi_parameters" {
  value = {
    "kafka.bootstrap_servers" = local.servers
    "kafka.topic.binary"      = local.topic_names.binary
    "kafka.topic.all"         = local.topic_names.all
    "kafka.topic.alarm"       = local.topic_names.alarm
    "kafka.group.id"          = local.consumer_groups.nifi
  }
}

output "network" {
  value = {
    network_id        = yandex_vpc_network.demo.id
    subnet_ids        = { for zone, s in yandex_vpc_subnet.demo : zone => s.id }
    security_group_id = yandex_vpc_security_group.demo.id
    ingress_port      = 9091
    client_cidr       = local.client_cidr
  }
}
