# PostgreSQL и OpenSearch для OpenMetadata

В сети Compose PostgreSQL доступен на `metadata-db:5432`, а OpenSearch — на `http://search:9200`. Для запросов с хоста OpenSearch слушает `http://127.0.0.1:9200`. В локальном стенде Security plugin отключён.

## Запуск

На Linux-хосте Docker проверьте `sysctl vm.max_map_count`. Для OpenSearch требуется значение не ниже `262144`. Если значение меньше, установите `sudo sysctl -w vm.max_map_count=262144` на хосте Docker. Если параметр нужно сохранить после перезагрузки, добавьте `vm.max_map_count=262144` в конфигурацию `sysctl` хоста.

Из корня репозитория создайте локальный env-файл и задайте в нём два отдельных пароля. Если пароль содержит `$` или другие специальные символы, заключите значение в одинарные кавычки в env-файле. Внутри одинарных кавычек запишите буквальную одинарную кавычку как `\'`.

```sh
metadata_env="$(mktemp)"
cp .env.metadata-deps.example "$metadata_env"
${EDITOR:-vi} "$metadata_env"
docker compose --env-file "$metadata_env" -f compose.metadata-deps.yaml up -d --wait --wait-timeout 240
```

Пароли можно также экспортировать в окружение под именами `METADATA_DB_ADMIN_PASSWORD` и `METADATA_DB_PASSWORD`, после чего убрать `--env-file` из команд. При включении фрагмента через `include` передайте оба значения корневой конфигурации Compose.

## Проверка и остановка

```sh
docker compose --env-file "$metadata_env" -f compose.metadata-deps.yaml ps
docker compose --env-file "$metadata_env" -f compose.metadata-deps.yaml exec -T metadata-db \
  sh -c 'PGPASSWORD="$METADATA_DB_PASSWORD" psql --no-password --host=127.0.0.1 --username=openmetadata --dbname=openmetadata --command="SELECT current_user, current_database(), version()"'
curl --fail --silent --show-error --max-time 5 'http://127.0.0.1:9200/_cluster/health?wait_for_status=yellow&timeout=3s'
docker compose --env-file "$metadata_env" -f compose.metadata-deps.yaml stop
```

Ожидаемые статусы контейнеров — `healthy`. SQL-запрос должен вернуть роль и базу `openmetadata`. Для OpenSearch успешный ответ содержит `"timed_out": false` и статус `yellow` или `green`. Статус `yellow` возможен для одной ноды с репликами.

Команда `stop` сохраняет оба тома. PostgreSQL выполняет `init.sql` при первом запуске с пустым томом и создаёт базу `openmetadata` и её владельца. Чтобы поменять пароль после инициализации, смените его в PostgreSQL, например командой `\password openmetadata` в административном сеансе `psql`, обновите env-файл и снова выполните `up`. Для смены пароля администратора применяется тот же порядок с ролью `postgres`.
