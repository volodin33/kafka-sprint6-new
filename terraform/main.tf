variable "folder_id" {
  type = string
  validation {
    condition     = length(trimspace(var.folder_id)) > 0
    error_message = "Укажите каталог Yandex Cloud."
  }
}

variable "allow_any_ipv4" {
  description = "Разрешить доступ с любого IPv4 к зашифрованному порту Kafka 9091."
  type        = bool
  default     = false
  nullable    = false
}

variable "client_ipv4" {
  description = "Внешний IPv4 без маски. При allow_any_ipv4=true не требуется."
  type        = string
  default     = null
  validation {
    condition = var.allow_any_ipv4 || (
      can(cidrnetmask("${var.client_ipv4}/32")) &&
      !contains(["0.0.0.0", "255.255.255.255"], var.client_ipv4)
    )
    error_message = "Укажите client_ipv4 без маски либо явно включите allow_any_ipv4."
  }
}

locals {
  layout = {
    networks = {
      ru-central1-a = "10.84.10.0/24"
      ru-central1-d = "10.84.30.0/24"
      ru-central1-e = "10.84.40.0/24"
    }
    broker_zones = ["ru-central1-a"]
    per_zone     = 1
    total        = 1
    preset       = "b3-c1-m4"
    disk_type    = "network-hdd"
    disk_gib     = 10
  }
  client_cidr = var.allow_any_ipv4 ? "0.0.0.0/0" : (var.client_ipv4 == null ? null : "${var.client_ipv4}/32")
}

resource "yandex_vpc_network" "demo" {
  name = "sprint6-new-net"
}

resource "yandex_vpc_subnet" "demo" {
  for_each       = local.layout.networks
  name           = "sprint6-new-${each.key}"
  network_id     = yandex_vpc_network.demo.id
  zone           = each.key
  v4_cidr_blocks = [each.value]
}

resource "yandex_vpc_security_group" "demo" {
  name       = "sprint6-new-sg"
  network_id = yandex_vpc_network.demo.id
  ingress {
    protocol       = "TCP"
    port           = 9091
    v4_cidr_blocks = [local.client_cidr]
    description    = "Kafka SASL_SSL over TCP 9091"
  }
  ingress {
    protocol          = "ANY"
    predefined_target = "self_security_group"
    description       = "Internal communication between cluster hosts"
  }
  egress {
    protocol       = "ANY"
    v4_cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "yandex_mdb_kafka_cluster" "demo" {
  name                = "sprint6-new"
  environment         = "PRODUCTION"
  network_id          = yandex_vpc_network.demo.id
  subnet_ids          = [for zone in local.layout.broker_zones : yandex_vpc_subnet.demo[zone].id]
  security_group_ids  = [yandex_vpc_security_group.demo.id]
  deletion_protection = false

  # Kafka 4.x с совмещёнными контроллерами. Блок kraft создал бы выделенные хосты.
  config {
    version          = "4.2"
    zones            = local.layout.broker_zones
    brokers_count    = local.layout.per_zone
    assign_public_ip = true
    schema_registry  = false

    kafka_ui {
      enabled = false
    }

    kafka {
      resources {
        resource_preset_id = local.layout.preset
        disk_type_id       = local.layout.disk_type
        disk_size          = local.layout.disk_gib
      }
      kafka_config {
        sasl_enabled_mechanisms    = ["SASL_MECHANISM_SCRAM_SHA_512"]
        auto_create_topics_enable  = false
        log_retention_ms           = local.retention_ms
        log_segment_bytes          = local.segment_bytes
        default_replication_factor = local.replication_factor
        num_partitions             = local.partitions
      }
    }
  }
  lifecycle {
    postcondition {
      condition     = length(self.config[0].zones) == 1 && self.config[0].brokers_count == 1 && length(self.subnet_ids) == 1
      error_message = "Для учебного стенда требуется один брокер в одной подсети."
    }
  }
}

