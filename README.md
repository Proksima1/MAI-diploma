# Discovery

Система поиска связей в недокументированном озере данных.

## Сборка и установка

Для сборки используйте uv 0.13.6 и CPython 3.13.14. Lock-файлы фиксируют
версии и хеши wheels для CPython 3.13 на Linux x86_64.

| Профиль | Lock-файл | Назначение |
| --- | --- | --- |
| Runtime | `requirements/runtime.lock` | Запуск приложения |
| Development | `requirements/dev.lock` | Запуск приложения, тесты и статический анализ |
| Experiment | `requirements/experiment.lock` | Запуск приложения и экспериментальные вычисления |

Из корня репозитория выполните следующие команды. Для каждого профиля
создайте отдельное окружение и подставьте нужный lock-файл.

```bash
set -eu
discovery_tmp="$(mktemp -d)"
export UV_CACHE_DIR="$discovery_tmp/cache"
unset PYTHONPATH PYTHONHOME
uv venv --python 3.13.14 "$discovery_tmp/venv"
uv build --wheel --python 3.13.14 --out-dir "$discovery_tmp/dist"
uv pip install --python "$discovery_tmp/venv/bin/python" --only-binary :all: \
  --require-hashes -r requirements/dev.lock
uv pip install --python "$discovery_tmp/venv/bin/python" --no-deps "$discovery_tmp"/dist/*.whl
uv pip check --python "$discovery_tmp/venv/bin/python"
source "$discovery_tmp/venv/bin/activate"
python -m discovery --version
```

При наличии каталога с проверенными wheels добавьте к команде установки
зависимостей параметры `--no-index --find-links /path/to/wheelhouse`.

Команда `python -m discovery check-config` проверяет, что переменная
`DISCOVERY_DATABASE_URL` содержит непустое значение. Проверка выполняется
локально, без подключения к базе.

## Проверки

В development-окружении выполните обе проверки.

```bash
bash scripts/check.sh
python -m pytest tests/acceptance/test_m01.py -q
```

При запуске из корня репозитория отчёт для `tests/acceptance/test_mNN.py`
записывается в `../artifacts/acceptance/MNN/report.json`. Скриншоты M14
сохраняются рядом с отчётом. Передавайте в проверки обезличенные значения.

Каталог результатов по умолчанию находится рядом с репозиторием. Для
отдельного worktree или параллельного запуска задайте `DISCOVERY_ARTIFACTS_DIR`
абсолютным путём к отдельному внешнему каталогу. В нём создаются `acceptance/`
для отчётов и `fixtures/` для данных генератора. Для JUnit передайте pytest
путь к файлу во внешнем каталоге через `--junitxml`.

## Локальный стенд M01–M14

Для стенда нужны Docker Engine с Compose v2.29 или новее, свободные порты
55432, 8333, 8181, 8080, 9200 и 8585. Для OpenSearch проверьте
`vm.max_map_count >= 262144`. Ориентир для всего стенда — 8 CPU, 24–32 ГиБ
памяти и 100 ГиБ диска. Порты опубликованы только на loopback. Используйте
отдельную машину или доверенное окружение. Trino в этом режиме доверяет
имени пользователя в HTTP-запросе, у OpenSearch отключена аутентификация.

### Подготовка

Используйте окружение Development из раздела сборки. Сохраните локальные
параметры в `.env` в корне. Создайте файл один раз, не перезаписывая существующий.

```bash
umask 077
( set -C; cat .env.discovery.example .env.storage.example .env.catalog.example \
    .env.metadata.example > .env )
```

Замените примеры паролей, секретов и ключа шифрования каталога независимыми
случайными значениями, например из `openssl rand -hex 32`. В
`DISCOVERY_DATABASE_URL` укажите пароль роли discovery из
`DISCOVERY_DB_PASSWORD`. Для URL используйте процентное кодирование.
Ключ шифрования Lakekeeper нужен и при повторных стартах с тем же томом.
Загружайте через shell только собственный файл с проверенными значениями.

```bash
set -a
source .env
set +a
export COMPOSE_PROJECT_NAME=discovery-acceptance
docker compose config --quiet
```

### Проверки без запуска сервисов

Следующая команда проверяет Python-контракты, SQL-миграцию в режиме
генерации DDL, конфигурацию Compose и адаптеры с тестовыми транспортами.
Она требует Docker Compose CLI и установленных development-зависимостей.
Живые сценарии запускаются отдельно.

```bash
python -m pytest -q tests/db tests/deploy tests/validator tests/test_*.py \
    tests/acceptance/test_m02.py tests/acceptance/test_m{12,13}_config.py
```

### Порядок запуска и приёмки

На чистой машине сначала запустите автономные сценарии. M03, M12 и M13
используют собственные тестовые проекты и проверяют перезапуски. Выполните
их до запуска постоянного стенда, чтобы не занимать нужные порты.

```bash
export DISCOVERY_ACCEPTANCE=1
python -m pytest -q tests/acceptance/test_m{01,02,03,12,13}.py
docker compose up -d --wait discovery-db storage
python -m alembic upgrade head
python -m pytest -q tests/acceptance/test_m04.py
docker compose up -d --wait lakekeeper
python -m discovery.catalog_bootstrap
python -m pytest -q tests/acceptance/test_m05.py
docker compose up -d --wait trino
python -m pytest -q tests/acceptance/test_m06.py
python -m discovery fixtures --prefix tutorial --seed 42
python -m pytest -q tests/acceptance/test_m{07,08,09,10}.py
# Для M11 нужны Maven, JDK 17 и доступ к Maven Central.
mvn -B -f tests/fixtures/m11-equality-writer/pom.xml package
python -m pytest -q tests/acceptance/test_m11.py
```

Для повторной генерации набора передайте `--reset` только при намерении
заменить три свои таблицы. Сохраните `../artifacts/fixtures/tutorial/manifest.json`
для подтверждения их идентичности. Разметка находится отдельно в
`ground_truth.json` и не используется адаптерами.

[Инструкция M11](tests/fixtures/m11-equality-writer/README.md) также описывает сборку JAR в контейнере.

Для M14 подготовьте изолированный демонстрационный экземпляр с общей
аудиторией всех участвующих таблиц. Выполните [инструкцию по проверке REST и UI](deploy/metadata/m14.md).
Во время тестов не используйте рабочие данные или рабочий каталог.
После проверки остановите стенд командой `docker compose down`. Именованные
тома сохранятся. Для смены аудитории выполните порядок изоляции из инструкции M14.

### Справочные материалы

- [Реестр PostgreSQL и Alembic](deploy/discovery/README.md)
- [SeaweedFS и права на bucket](deploy/storage/README.md)
- [Lakekeeper и bootstrap](deploy/catalog/README.md)
- [Trino и доступ к таблицам](deploy/trino/README.md)
- [PostgreSQL и OpenSearch для OpenMetadata](deploy/metadata-deps/README.md)
- [OpenMetadata и publisher](deploy/metadata/README.md)
- [Результаты проверок, планы и ссылки на реализацию](../artifacts/acceptance/README.md)

### Чтение метаданных Iceberg (M08)

Для подключения с хоста запустите Lakekeeper и подготовьте таблицы по шагам
M05–M07. Загрузите настройки из `.env.catalog` и `.env.storage` в окружение
Python. Используйте хостовые `LAKEKEEPER_URL` и `S3_ENDPOINT` и ключи
`S3_READER_ACCESS_KEY` / `S3_READER_SECRET_KEY`.

```python
import os

from discovery.iceberg import IcebergMetadataAdapter

adapter = IcebergMetadataAdapter.connect_rest(
    catalog_id="local-lakekeeper",
    uri=os.environ["LAKEKEEPER_URL"].rstrip("/") + "/catalog",
    warehouse=os.environ["LAKEKEEPER_WAREHOUSE"],
    s3_endpoint=os.environ["S3_ENDPOINT"],
    s3_region=os.environ["S3_REGION"],
    s3_access_key=os.environ["S3_READER_ACCESS_KEY"],
    s3_secret_key=os.environ["S3_READER_SECRET_KEY"],
)
```

Выберите стабильный `catalog_id`, который сохраняется при смене адреса
каталога. Передайте namespace в `list_tables` кортежем компонентов. Вызов
`load_table` принимает кортеж с namespace и именем таблицы и возвращает
схему, refs и snapshots из одной версии метаданных.

```bash
python -m pytest -q tests/test_iceberg.py
DISCOVERY_ACCEPTANCE=1 python -m pytest -q tests/acceptance/test_m08.py
```

Вторая команда проверяет чтение Lakekeeper и сверяет результат с исходным
metadata JSON в S3. Отчёт формируется в
`../artifacts/acceptance/M08/report.json`.
