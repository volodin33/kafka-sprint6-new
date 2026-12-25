terraform {
  required_version = ">= 1.11, < 2.0"
  required_providers {
    yandex = {
      source  = "yandex-cloud/yandex"
      version = "= 0.272.0"
    }
  }
}

provider "yandex" {
  folder_id = var.folder_id
}
