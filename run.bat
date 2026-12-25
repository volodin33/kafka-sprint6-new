@echo off
setlocal enabledelayedexpansion

set "KAFKA_COMPOSE=%~dp0docker-compose.yml"

docker compose -f "%KAFKA_COMPOSE%" up -d kafka-0 kafka-1 kafka-2 || exit /b 1

set ADMIN=docker compose -f "%KAFKA_COMPOSE%" run --rm -T admin
set "CONNECTION=--bootstrap-server kafka-0:9092,kafka-1:9092,kafka-2:9092 --command-config /etc/kafka/secrets/client.properties"

set "READY=0"
for /l %%i in (1,1,40) do (
    if "!READY!"=="0" (
        %ADMIN% /opt/kafka/bin/kafka-topics.sh %CONNECTION% --list >nul 2>&1 && set "READY=1"
        if "!READY!"=="0" ping -n 4 127.0.0.1 >nul
    )
)
if "!READY!"=="0" exit /b 1

set CREATE_TOPIC=%ADMIN% /opt/kafka/bin/kafka-topics.sh %CONNECTION% --create --if-not-exists --partitions 3 --replication-factor 3 --topic
set ACL=%ADMIN% /opt/kafka/bin/kafka-acls.sh %CONNECTION% --add --allow-principal

%CREATE_TOPIC% telemetry.binary || exit /b 1
%CREATE_TOPIC% all || exit /b 1
%CREATE_TOPIC% alarm || exit /b 1

%ACL% User:CN=producer --topic telemetry.binary --operation Write --operation Describe || exit /b 1
%ACL% User:CN=nifi --topic telemetry.binary --operation Read --operation Describe || exit /b 1
%ACL% User:CN=nifi --group spx-nifi --operation Read || exit /b 1
%ACL% User:CN=nifi --topic all --operation Write --operation Describe || exit /b 1
%ACL% User:CN=nifi --topic alarm --operation Write --operation Describe || exit /b 1
%ACL% User:CN=raw --topic all --operation Read --operation Describe || exit /b 1
%ACL% User:CN=raw --group spx-all --operation Read || exit /b 1
%ACL% User:CN=alerts --topic alarm --operation Read --operation Describe || exit /b 1
%ACL% User:CN=alerts --group spx-alarm --operation Read || exit /b 1

docker compose -f "%KAFKA_COMPOSE%" up -d nifi kafbat || exit /b 1
