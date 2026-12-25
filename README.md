# Практическая работа 7
Приложение упрощенная  имитация работы медицинского мониторинга. Симулятор монитора (device) раз в 1 сек отправляет значение ЧСС и SpO2 и признаком тревоги если значение находится за пределами нормального диапазона. Сообщения  отправляются в бинарном формате в топик `telemetry.binary` откуда оно считывается в **NiFi-flow** внутри которого сообщение преобразуется в JSON-формат и выкладывается в 2 топика: `all` - для всех сообшений и  `alarm` - если сообщение содержит признак тревоги. У каждого топика свой консюмер.

В работе над проектопм использовались ChatGPT 6.3. Astra и Kimi 3.1. Pro

## Про Yandex Cloud
Кластер Kafka был развернут с помощью Terraform (см. папку `terraform`) с включенным публичным доступом однако с локальной машины подключение к нему установить не удалось хотя подключение из Yandex Cloud Shell проходит успешно. Создано орбращенмие в тех.поддержку. Так же для создания кластера с 3-мя брокерами не хватило квоты на процессор и пришлось создавать клкастер с одинм брокером. Schema Registry на протяжении всего курса я не использовал (KRaft) и в кластере так же не стал его создавать.

![Проверка подключения к облачному брокеру Kafka](img/4.png)

![Кластер Kafka в Yandex Cloud](img/5.png)

## Запуск

```bat
run.bat
docker compose up -d --wait nifi
```

`run.bat` запускает Kafka, создаёт топики и ACL, затем запускает NiFi. Вторая команда дожидается готовности NiFi.

NiFi UI: `http://localhost:18443/nifi`. 

Kafbat UI: `http://localhost:18080`.
## Настройка NiFi

1. Нажмите **Add Process Group** → **Browse** и выберите `nifi/flow.json`.
2. Замените автоматически подставленное имя `flow` на `telemetry-flow` и нажмите **Add**.
3. Правый клик по `telemetry-flow` → **Parameters**. Задайте `kafka.ssl.password` значением из локального файла `certs/nifi/password` и сохраните.
4. Войдите в группу. Правый клик по пустому месту → **Controller Services**:
   - включите `nifi-kafka-ssl`;
   - затем включите `kafka-connection`.
5. Вернитесь на root canvas и нажмите **Start** для `telemetry-flow`.

Ожидаемый результат: оба сервиса `ENABLED`/`VALID`, все 6 процессоров `RUNNING`/`VALID`.


## Проверка

В `csharp/docker-compose.app.yml` описаны три независимых сервиса одного .NET-образа: 
- `device` - имитация прибора. producer
- `all` - consumer. получает сообщения из топика all
- `alarm` consumer. получает сообщения из топика alarm (тревоги)

Каждый сервис можно запускать, останавливать и смотреть его логи отдельно:

```bat
docker compose -f csharp/docker-compose.app.yml up --build device
docker compose -f csharp/docker-compose.app.yml stop device

docker compose -f csharp/docker-compose.app.yml up --build all
docker compose -f csharp/docker-compose.app.yml stop all

docker compose -f csharp/docker-compose.app.yml up --build alarm
docker compose -f csharp/docker-compose.app.yml stop alarm
```

## Остановка

```bat
docker compose stop
```