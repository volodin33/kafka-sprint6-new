variable "kafka_password" {
  description = "Общий пароль Kafka, от 8 до 128 символов."
  type        = string
  sensitive   = true
  ephemeral   = true
  nullable    = false

  validation {
    condition     = length(var.kafka_password) >= 8 && length(var.kafka_password) <= 128
    error_message = "Пароль Kafka должен содержать от 8 до 128 символов."
  }
}

variable "password_version" {
  description = "При смене общего пароля увеличьте версию для всех четырёх пользователей."
  type        = number
  default     = 1

  validation {
    condition     = var.password_version >= 1 && floor(var.password_version) == var.password_version
    error_message = "Версия пароля должна быть положительным целым числом."
  }
}
