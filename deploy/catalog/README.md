# Локальный каталог Lakekeeper

Lakekeeper v0.13.3 хранит метаданные в отдельной PostgreSQL 17. Compose ждёт готовности `catalog-db`, запускает `catalog-migrate` и после успешного выхода миграций запускает `lakekeeper`. При инициализации нового тома PostgreSQL создаёт администратора `catalog_admin` и отдельную роль `catalog` без прав суперпользователя. Lakekeeper подключается от роли `catalog`, которой принадлежит база `catalog`. HTTP API доступен на loopback, по умолчанию на порту 8181.

## Запуск и проверка

Из корня проекта подготовьте `.env.storage` и `.env.catalog` по соответствующим файлам `.example`. В `.env.storage` задайте отдельные credentials reader и writer M04. В `.env.catalog` замените примеры отдельных паролей администратора и роли Lakekeeper, а также ключ шифрования. Для пароля роли `catalog` используйте символы, безопасные в URL PostgreSQL. При использовании существующего тома `catalog-db-data` сохраните прежний `CATALOG_PG_ENCRYPTION_KEY`, чтобы Lakekeeper мог прочитать сохранённые credentials. Скрипт инициализации применяется при создании базы на пустом томе. При смене локального порта задайте одинаковый порт в `LAKEKEEPER_PORT` и `LAKEKEEPER_URL`.

```bash
catalog_compose() {
    docker compose --env-file .env.storage --env-file .env.catalog \
        -f compose.storage.yaml -f compose.catalog.yaml "$@"
}

catalog_compose config --quiet
catalog_compose up -d --wait --wait-timeout 120 storage lakekeeper
catalog_compose ps -a storage catalog-db catalog-migrate lakekeeper
```

Проверьте состояния `healthy` у `storage`, `catalog-db` и `lakekeeper`, а также `Exited (0)` у `catalog-migrate`. Из окружения Python 3.13 с установленными зависимостями проекта выполните следующие команды. Локальные env-файлы должны содержать корректные для shell присваивания.

```bash
set -a
source .env.storage
source .env.catalog
set +a
python -m discovery.catalog_bootstrap
```

Bootstrap передаёт Lakekeeper credentials writer. Warehouse обращается к SeaweedFS по адресу `http://storage:8333` в сети Compose и использует bucket `discovery-test`. `S3_ENDPOINT=http://localhost:8333` предназначен для клиентов на хосте.

При успехе CLI выводит UUID warehouse и возвращает код 0. Для повторной проверки запустите ту же команду, затем выполните `catalog_compose restart lakekeeper`, дождитесь отметки `healthy` и снова запустите CLI. UUID во всех трёх запусках должен совпасть. CLI проверяет конфигурацию Iceberg REST и наличие namespace `demo` при каждом запуске.

Ответы API можно проверить в Swagger UI Lakekeeper по адресу `http://localhost:8181/swagger-ui/#/`. В `GET /management/v1/warehouse` должен быть один warehouse с именем `discovery`. Его профиль доступен через `GET /management/v1/warehouse/{warehouse_id}`. Вызовите `GET /catalog/v1/config?warehouse=discovery`, затем `GET /catalog/v1/{prefix}/namespaces` с prefix из конфигурации. Ожидаемый namespace представлен массивом `["demo"]`.

## Диагностика

При ошибке старта проверьте `catalog_compose ps -a` и `catalog_compose logs catalog-db catalog-migrate lakekeeper storage`. При ошибке CLI проверьте стадию и HTTP-статус из сообщения. Для отказа на стадии warehouse проверьте имя bucket, адрес SeaweedFS в сети Compose и credentials writer. После исправления причины повторите CLI. Если существующий профиль расходится с параметрами запуска, согласуйте параметры с сохранённым профилем перед повтором.

Проверку невалидного bucket проводите на отдельном Compose-стенде со свежим томом каталога, доступным SeaweedFS и локальными портами, свободными для запуска. В таком окружении `S3_BUCKET=missing-bucket python -m discovery.catalog_bootstrap` должен завершиться с ненулевым кодом на стадии warehouse. Список warehouse после отказа должен оставаться пустым.
