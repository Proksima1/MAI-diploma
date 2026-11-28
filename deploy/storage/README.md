# Локальное S3-хранилище

SeaweedFS 4.36 создаёт bucket `discovery-test` при запуске. Для клиентов на хосте используйте `S3_ENDPOINT` с адресом по умолчанию `http://localhost:8333`, а из контейнеров в той же сети используйте `http://storage:8333`. Для обоих адресов укажите регион `us-east-1` и path-style.

| Роль | Переменные | Действия в `discovery-test` |
| --- | --- | --- |
| Генератор fixtures | `S3_ACCESS_KEY`, `S3_SECRET_KEY` | Листинг, чтение, загрузка, копирование и удаление объектов |
| Discovery | `S3_READER_ACCESS_KEY`, `S3_READER_SECRET_KEY` | Листинг и чтение объектов, в том числе по диапазону байтов |

Группа SeaweedFS `Write` включает загрузку, копирование и удаление объектов. Обе роли ограничены указанным bucket и не получают `Admin` для его создания или удаления. Bootstrap генерирует `/data/s3.json` с правами `0600`. S3-порт опубликован на loopback, административные порты на хосте закрыты.

## Запуск

Из корня репозитория скопируйте пример, затем замените оба секрета. Для access keys допустимы буквы ASCII, цифры, подчёркивание и дефис. В секретах также допустимы `.`, `/`, `+` и `=`. Access keys должны различаться.

```sh
cp -n .env.storage.example .env.storage
docker compose --env-file .env.storage -f compose.storage.yaml config --quiet
docker compose --env-file .env.storage -f compose.storage.yaml -p diploma-m04 up -d --wait
```

Используйте отдельное имя Compose project при первичной приёмке, чтобы запуск начался на новом volume. Compose сообщает о готовности после подписанного `ListObjectsV2` от reader.

## Проверка и перезапуск

Для ручной проверки с хоста используйте curl с поддержкой `--aws-sigv4`.

```sh
set -a
. ./.env.storage
set +a
printf 'user = "%s:%s"\n' "$S3_READER_ACCESS_KEY" "$S3_READER_SECRET_KEY" |
  curl --disable --config - --fail --silent --show-error \
    --aws-sigv4 'aws:amz:us-east-1:s3' \
    --header 'x-amz-content-sha256: e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855' \
    "${S3_ENDPOINT:-http://localhost:8333}/discovery-test?list-type=2&max-keys=1"
```

Для проверки сохранности объектов запишите объект от writer, пересоздайте контейнер и прочитайте тот же ключ от reader.

```sh
docker compose --env-file .env.storage -f compose.storage.yaml -p diploma-m04 \
  up -d --force-recreate --wait storage
```

Команда `down` без `--volumes` сохраняет именованный volume с данными объектов и метаданными.
