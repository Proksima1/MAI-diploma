# Локальный Trino для Iceberg

Trino 483 запускается одним узлом. SQL и [веб-интерфейс Trino](http://localhost:8080) доступны на хосте по loopback. Для контейнеров общего проекта Compose используйте внутренние адреса.

| Сервис | С хоста | Из сети Compose |
| --- | --- | --- |
| Trino | `http://localhost:8080` | `http://trino:8080` |
| Lakekeeper Iceberg REST | `http://localhost:8181/catalog` | `http://lakekeeper:8181/catalog` |
| SeaweedFS S3 | `http://localhost:8333` | `http://storage:8333` |

SQL-каталог `lakehouse` использует warehouse `discovery` и его профиль S3 с bucket `discovery-test`, регионом `us-east-1` и path-style. Bootstrap создаёт схему `demo`.

| SQL-пользователь | Права в `lakehouse` |
| --- | --- |
| `fixture_writer` | Чтение, запись и владение схемами и таблицами для подготовки и очистки fixtures |
| `discovery_reader` | `SELECT` во всех схемах, включая таблицы метаданных Iceberg |

В локальном HTTP-режиме клиент сам указывает SQL-пользователя. Любой клиент с сетевым доступом к Trino может подключиться под именем `fixture_writer`. Оба SQL-контекста обращаются к S3 через одни credentials writer. Ограничение записи для `discovery_reader` применяется на уровне SQL.

## Запуск

Из корня репозитория подготовьте `.env.storage` и `.env.catalog` по инструкциям [SeaweedFS](../storage/README.md) и [Lakekeeper](../catalog/README.md). Используйте одно имя Compose-проекта для запуска сервисов и приёмки.

```bash
export COMPOSE_PROJECT_NAME=discovery-acceptance

trino_compose() {
    docker compose --env-file .env.storage --env-file .env.catalog \
        -f compose.storage.yaml -f compose.catalog.yaml -f compose.trino.yaml "$@"
}

trino_compose config --quiet
trino_compose up -d --wait --wait-timeout 120 storage lakekeeper
```

В Python-окружении с установленными зависимостями проекта выполните bootstrap каталога и запустите Trino.

```bash
set -a
source .env.storage
source .env.catalog
set +a
python -m discovery.catalog_bootstrap
trino_compose up -d --wait --wait-timeout 180 trino
trino_compose ps -a
```

После отметки `healthy` проверьте версию Trino и доступ к схеме через CLI.

```bash
trino_compose exec -T trino trino --server http://localhost:8080 \
    --user discovery_reader --execute 'SELECT version()'
trino_compose exec -T trino trino --server http://localhost:8080 \
    --user discovery_reader --execute 'SHOW SCHEMAS FROM lakehouse'
```

Штатный `/usr/lib/trino/bin/health-check` образа проверяет `/v1/info`: контейнер становится `healthy` только после завершения startup, когда `starting` равен `false`. Ошибка запроса или отсутствие этого флага оставляет проверку неуспешной; Docker ограничивает её выполнение таймаутом 5 секунд. SQL и приёмочный сценарий проверяют доступ к Lakekeeper и чтение и запись в SeaweedFS.

## Ограничения проверок

Trino направляет запросы `discovery_reader` в группу `validation` по имени SQL-пользователя. Группа допускает один выполняемый и один ожидающий запрос. Следующий запрос получает `QUERY_QUEUE_FULL`. Для `fixture_writer` действует группа `writer` со своей очередью. Reader может смотреть свойства сессии, а изменение системных свойств запрещено, в том числе в заголовках HTTP-запроса.

Compose монтирует [штатный профиль](config.properties) или файл из `TRINO_CONFIG_FILE`. Профили задают лимиты физического чтения, выполнения, полного времени с очередью и памяти запроса. Лимит физического чтения действует на весь координатор. Для M20 переключите только Trino, сохранив текущее имя Compose-проекта.

```bash
export TRINO_CONFIG_FILE=./deploy/trino/config-m20.properties
trino_compose up -d --no-deps --force-recreate --wait --wait-timeout 180 trino
```

Перед запуском регрессионных сценариев верните штатный профиль.

```bash
unset TRINO_CONFIG_FILE
trino_compose up -d --no-deps --force-recreate --wait --wait-timeout 180 trino
```

Клиент загружает потолки из того же файла командой `ValidationLimits.from_config(path)` и передаёт их в `TrinoValidator.execute_budgeted`. Метод резервирует полные лимиты scan и run для одного `SELECT` и передаёт допущенный запрос на учёт M19. Для проверки серверной остановки задайте клиентский таймаут с запасом относительно `run_ms`. Превышение движкового лимита можно измерить в Query Details по `physicalInputDataSize`, `executionTime` и `elapsedTime`. Ledger сохраняет расходы и превышения относительно резерва в единицах M19.

## Приёмка и очистка

```bash
DISCOVERY_ACCEPTANCE=1 python -m pytest -q tests/acceptance/test_m06.py
docker image inspect --format '{{json .RepoDigests}}' trinodb/trino:483
```

Запишите digest образа в материалы первого успешного живого прогона. Приёмка создаёт временные объекты, проверяет чтение через Trino и метаданные через PyIceberg, проверяет отказы записи для reader и удаляет созданные объекты под writer. Если запуск прерван, возьмите точные имена оставшихся объектов из вывода прогона. Под `fixture_writer` удалите эти таблицы командами `DROP TABLE IF EXISTS` с полными именами. Затем удалите созданную прогоном временную схему командой `DROP SCHEMA IF EXISTS` без `CASCADE`. Общая схема `demo` используется и другими прогонами.

## Диагностика

При ошибке запуска проверьте `trino_compose ps -a` и `trino_compose logs trino`. Если CLI подключается, но схема `demo` отсутствует, проверьте вывод bootstrap и конфигурацию REST с хоста.

```bash
curl --fail --silent --show-error \
    'http://localhost:8181/catalog/v1/config?warehouse=discovery'
```

Для ошибок запросов откройте веб-интерфейс Trino и найдите запрос по query ID. Если проблема возникает при чтении или записи Parquet, проверьте состояние `storage` и соответствие профиля warehouse и credentials writer настройкам SeaweedFS.
