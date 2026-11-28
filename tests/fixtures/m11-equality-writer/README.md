# M11 equality delete writer

Из корня репозитория соберите исполняемый JAR на JDK 17 с Maven.

```sh
mvn -B -f tests/fixtures/m11-equality-writer/pom.xml package
```

Для сборки без локального Maven и JDK используйте Docker.

```sh
docker run --rm --user "$(id -u):$(id -g)" \
  --mount "type=bind,src=$PWD,dst=/project" --workdir /project \
  maven:3.9.9-eclipse-temurin-17 \
  mvn -B -Dmaven.repo.local=/tmp/maven-repository \
  -f tests/fixtures/m11-equality-writer/pom.xml package
```

Перед живым прогоном M11 экспортируйте хостовые `LAKEKEEPER_URL`,
`LAKEKEEPER_WAREHOUSE`, `S3_ENDPOINT`, `S3_REGION` и ключи writer
`S3_ACCESS_KEY` и `S3_SECRET_KEY`. Команда `java` должна запускать JDK 17
или новее.

```sh
DISCOVERY_ACCEPTANCE=1 python -m pytest -q tests/acceptance/test_m11.py
```

Приёмочный тест вызывает JAR с таймаутом. Для диагностики на созданной
для M11 таблице та же команда запускается вручную.

```sh
timeout 120s java -jar tests/fixtures/m11-equality-writer/target/m11-equality-writer.jar \
  "$namespace" "$table" "$base_snapshot_id" "$id"
```

При успешном коммите stdout содержит JSON с `snapshot_id`, `delete_path`
и `equality_field_id`. Ошибки возвращаются через stderr и ненулевой код.
