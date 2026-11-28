# OpenMetadata Server 2.0.3

Из корня репозитория создайте локальный файл настроек и укажите в нём два пароля PostgreSQL: администратора (`METADATA_DB_ADMIN_PASSWORD`) и прикладной роли `openmetadata` (`METADATA_DB_PASSWORD`). На существующем томе используйте пароли, с которыми инициализировали PostgreSQL. Файл `.env.metadata` исключён из Git.

```bash
(umask 077; cp -n .env.metadata.example .env.metadata)
docker compose --env-file .env.metadata -f compose.metadata-deps.yaml -f compose.metadata.yaml config --quiet
```

По умолчанию оба сервиса используют manifest образа для `linux/amd64`. Для нативного запуска на `linux/arm64` добавьте в `.env.metadata` обе строки:

```dotenv
OPENMETADATA_PLATFORM=linux/arm64
OPENMETADATA_IMAGE_DIGEST=sha256:0eb2571af7db61b5e80c8b393023110ef1d0457f24f17ef13fa789b4310034f9
```

## Запуск и проверка состояния

```bash
metadata() {
  docker compose --env-file .env.metadata -f compose.metadata-deps.yaml -f compose.metadata.yaml "$@"
}
metadata up -d
metadata ps -a
metadata logs --tail=100 openmetadata-migrate openmetadata
metadata ps -a --format json openmetadata-migrate
```

В `ps -a` проверьте, что у `openmetadata-migrate` статус `Exited (0)`, а у `openmetadata` статус `healthy`. Миграции запускаются после проверок PostgreSQL и OpenSearch. Healthcheck сервера проверяет внутренний HTTP endpoint и доступность TCP-порта PostgreSQL из контейнера. Если остановить `metadata-db`, сервер теряет готовность. После запуска БД дождитесь восстановления статуса `healthy` и повторите API-запрос.

UI и REST доступны по адресу [http://localhost:8585](http://localhost:8585). На чистом стенде войдите через форму Basic с исходными данными OpenMetadata `admin@open-metadata.org` и `admin`. Смените пароль администратора после первого входа.

## Учётная запись publisher

1. Под администратором откройте **Settings → Bots → Add Bot**. Создайте бота `publisher` и связанную учётную запись `publisher`. Для отдельного прогона приёмки используйте уникальное имя бота с префиксом `publisher`.
2. В настройках бота назначьте роль `DataConsumer` с правом просмотра таблиц и оставьте права администратора выключенными. Проверьте имя и роль связанной учётной записи на странице бота перед получением токена.
3. Выберите аутентификацию **OpenMetadata JWT Token**, задайте срок действия и сгенерируйте токен. Запишите его в `OPENMETADATA_TOKEN` внутри `.env.metadata` или задайте в окружении API-клиента. Для ротации отзовите прежний токен на странице бота, сгенерируйте новый и обновите окружение клиента.

Токен используется клиентом только после запуска сервера. После сохранения токена в локальном env-файле проверьте защищённый список таблиц:

```bash
(
  set -a
  . ./.env.metadata
  set +a
  : "${OPENMETADATA_TOKEN:?Set OPENMETADATA_TOKEN}"
  printf 'Authorization: Bearer %s\n' "$OPENMETADATA_TOKEN" |
    curl --fail-with-body --silent --show-error --max-time 15 --header @- \
      "${OPENMETADATA_URL%/}/api/v1/tables?limit=1"
)
```

Ожидается HTTP 200 и JSON с полями `data` и `paging`. Пустой массив `data` допустим на новом стенде. Для проверки разграничения доступа повторите запрос без заголовка и с неверным Bearer. В обоих случаях ожидается HTTP 401. Передайте в M14 базовый URL и JWT через локальное окружение клиента.

Подробности интерфейса описаны в документации [Basic Authentication](https://docs.open-metadata.org/v2.0.x/deployment/security/basic-auth) и [аутентификации API](https://docs.open-metadata.org/v2.0.x/api-reference/authentication).

## Остановка, повторный запуск и восстановление

```bash
metadata down
metadata up -d
```

`down` сохраняет тома M12. При неуспешной миграции проверьте код выхода и логи `openmetadata-migrate`, затем состояние и логи `metadata-db` и `search`. После восстановления зависимости повторите миграцию и запуск:

```bash
metadata stop openmetadata
metadata rm -f openmetadata-migrate
metadata up -d
metadata ps -a
```

Перед изменением версии сохраните согласованные резервные копии PostgreSQL и состояния OpenSearch. Для отката на несовместимую версию восстановите обе копии, соответствующие прежнему образу.
