# Архитектура archive-fs

## 1. Назначение и границы

`archive-fs` — потокобезопасная подсистема хранения медиаконтента с метаданными в реляционной БД и содержимым в БД, ZIP-архивах или отдельных файлах на файловых Storage.

Реализуются:

- три режима хранения Media;
- Archive как tenant, Storage как файловая директория, Bucket как ZIP-архив;
- настройка Archive и Storage через Spring Boot;
- выбор Storage по свободному объёму и round-robin балансировка чтения;
- необязательное зеркалирование на два Storage с деградированной записью;
- активные ZIP с лимитами и таймаутами;
- recovery после аварийного завершения;
- inventory, восстановление реплик, rewrite и rebalance;
- журнал maintenance-операций в БД;
- Flyway-миграции для PostgreSQL-compatible БД и H2;
- универсальные поля для последующего полнотекстового и векторного поиска.

S3 относится к будущим опциям и не входит в реализацию. Поиск по `search_text` и `embedding` выполняется вне `archive-fs`.

## 2. Исходное состояние и изменения

В модуле уже существуют:

- `ArchiveConfig` и `ConfigArchive` с базовыми лимитами и списком Archive;
- `FilePathStrategy` для детерминированных путей по UUID;
- заглушки `FSArchiveServiceImpl`, `FSMediaServiceImpl`, `FSBucketNOIterator` и `StorageService`;
- незавершённые JPA-сущности и `MediaRepository`;
- тесты конфигурации и путей.

Основные несоответствия исходного кода требованиям:

- отсутствуют миграции и корректная модель связей Archive/Bucket/Media/Storage;
- `MediaEntity` содержит два поля с одной колонкой `archived`;
- `ArchiveEntity` и `BucketEntity` используют идентификаторы, несовместимые с UUID в API;
- не реализованы файловые операции, ZIP, репликация, чтение и maintenance;
- `MediaService` не позволяет выбрать Archive.

`ArchiveEntity` удаляется: Archive и Storage являются конфигурацией, а не изменяемыми записями БД. Остальная модель заменяется схемой из раздела 5. Публичный `MediaService.saveContent` получает `archiveId` аргументом; идентификатор Archive сохраняется в БД, но не добавляется в API-модель `Media`.

## 3. Принятые проектные решения

- Контент Media неизменяем. Повторное сохранение того же UUID и SHA-256 идемпотентно; тот же UUID с другим содержимым отклоняется.
- `updateMetadata` изменяет тип и исходные метаданные, но не UUID, Archive, размер, checksum, содержимое, location или время создания.
- Текстовые типы — `PLAIN_TEXT`, `FORMATTED_TEXT`, `CODE`. Кодировка содержимого — UTF-8.
- Для inline-текста задаётся отдельный порог `size-limit-for-inline-text`.
- Небольшие нетекстовые и средние текстовые Media объединяются в активный ZIP.
- Активный ZIP удерживается открытым для добавления и закрывается по лимиту размера, лимиту количества, таймауту простоя, максимальному времени жизни, перед чтением любого Media из bucket и при остановке приложения.
- Таймауты по умолчанию: 60 секунд простоя и 15 минут максимального времени жизни.
- При зеркалировании успех после хотя бы одной полной реплики допустим; отсутствующие реплики восстанавливаются явной maintenance-опцией.
- При обычной записи выбирается Storage с наибольшим доступным объёмом. При равенстве используется round-robin.
- Путь определяется явным `path-depth=2`. Параметр `count-limit-for-file-system-folder` удаляется.
- Полнотекстовое и векторное поля имеют универсальные типы `TEXT` и `BYTEA`; специализированные PostgreSQL-расширения не требуются.
- Rebalance перемещает объекты только со Storage, достигших `max-size`.

## 4. Компоненты

### 4.1 Публичные сервисы

`FSArchiveServiceImpl`:

- возвращает Archive и Storage из проверенной Spring-конфигурации;
- перечисляет bucket указанного Archive через репозиторий.

`FSMediaServiceImpl`:

- предоставляет реализацию `MediaService`;
- выбирает режим хранения;
- координирует сохранение, идемпотентность, чтение и обновление метаданных;
- возвращает bucket и iterator в физическом порядке ZIP-записей.

Сигнатура сохранения:

```java
void saveContent(UUID archiveId, Media media, byte[] bytes);
```

Остальные операции получают Archive из сохранённой записи Media или Bucket. Идентификаторы Media и Bucket глобально уникальны.

`ArchiveMaintenanceService` находится в `archive-fs` и предоставляет:

- `inventory(archiveId, options)`;
- `rewrite(archiveId)`;
- `rebalance(archiveId)`.

Операции возвращают `MaintenanceReport(scanned, updated, deleted, repaired, skipped, errors)`. Поле `errors` — неизменяемый список `MaintenanceError(objectId, storageName, message)`. Строковое представление того же отчёта сохраняется в maintenance log.

### 4.2 Внутренние компоненты

- `ActiveBucketManager` — создание и закрытие bucket, открытые ZIP-потоки, лимиты, планирование таймаутов и graceful shutdown.
- `ZipRecoveryService` — recovery оставшихся `ACTIVE` bucket при запуске приложения.
- `StorageService` — операции над одним Storage: временные файлы, перемещение с `ATOMIC_MOVE` и обычным fallback, чтение, копирование, перезапись и удаление. Все пути нормализуются и ограничиваются корнем Storage.
- `ReplicaManager` — выбор Storage, регистрация состояний реплик, round-robin чтение и восстановление копий.
- `MediaMapper` — преобразование API `Media` в JPA-сущность и обратно без переноса служебных location в публичную модель.
- Репозитории Spring Data JPA — Media, Bucket, location и maintenance log.

Управление активными ZIP находится в `archive-fs`, поскольку связано с БД, блокировками и репликацией. `archive-compress` используется для чтения закрытых ZIP и физического порядка записей.

## 5. Модель данных

### 5.1 `media`

| Поле | Назначение |
|---|---|
| `id UUID` | Первичный ключ Media |
| `archive_id UUID` | Tenant из Spring-конфигурации |
| `type VARCHAR` | `MediaType` как строка |
| `length BIGINT` | Размер исходных байтов |
| `checksum VARCHAR(64)` | SHA-256 исходных байтов в lowercase hex |
| `original_source_type`, `original_source_path`, `original_id` | Внешние метаданные |
| `body_text TEXT` | Содержимое inline-текста |
| `storage_mode VARCHAR` | `INLINE`, `ZIP`, `FILE` |
| `bucket_id UUID NULL` | Bucket для режима `ZIP` |
| `created_at TIMESTAMP` | Время создания |
| `search_text TEXT NULL` | Поисковое представление, заполняется вне модуля |
| `embedding BYTEA NULL` | Сериализованный embedding, заполняется вне модуля |

Индексы: `(archive_id, id)`, `(bucket_id)` с порядком естественного перечисления по `id` как fallback для метаданных.

### 5.2 `bucket`

| Поле | Назначение |
|---|---|
| `id UUID` | Первичный ключ Bucket |
| `archive_id UUID` | Tenant |
| `state VARCHAR` | `ACTIVE` или `SEALED` |
| `media_count BIGINT` | Число записей |
| `size BIGINT` | Суммарный исходный размер записей |
| `created_at TIMESTAMP` | Начало максимального времени жизни |
| `last_write_at TIMESTAMP` | Основа idle timeout |
| `sealed_at TIMESTAMP NULL` | Время закрытия |

### 5.3 `media_location` и `bucket_location`

Каждая таблица содержит:

- составной первичный ключ `(object_id, storage_name)`;
- `archive_id`;
- относительный `file_path`;
- состояние `AVAILABLE`, `MISSING` или `CORRUPT`;
- время последней проверки.

`media_location` используется для отдельных файлов, `bucket_location` — для ZIP. Дополнительно `bucket_location.physical_entry_count` хранит физическое число local entries реплики, включая записи незавершённых и откаченных сохранений; recovery восстанавливает значение сканированием фактического ZIP. Inline Media не имеют location. Пути в БД относительные, поэтому корень Storage можно переконфигурировать без изменения объектов.

### 5.4 `maintenance_log`

Содержит UUID записи, `archive_id`, тип операции, `RUNNING/SUCCEEDED/FAILED`, начало, завершение и текстовый отчёт. Завершение операции фиксируется отдельной транзакцией, включая частичный результат и ошибки.

### 5.5 Миграции

Первая Flyway-миграция создаёт схему целиком. DDL использует `UUID`, `TEXT`, `BYTEA`, `TIMESTAMP`, `BIGINT`, `BOOLEAN` и строковые enum. H2-тесты запускаются в PostgreSQL mode. JPA работает с `ddl-auto=none`; схема создаётся только Flyway.

## 6. Сохранение и чтение

### 6.1 Общий алгоритм сохранения

1. Проверить Archive, Storage, входные аргументы и лимиты конфигурации.
2. Если `Media.id` отсутствует, создать UUID. Установить размер, SHA-256 и `createdAt`, если оно не задано.
3. Если запись уже существует, сравнить checksum: совпадение завершает операцию без новой записи, различие вызывает ошибку.
4. Выбрать режим хранения.
5. Выполнить файловые операции и сохранить метаданные в одном логическом сценарии. Файловая часть предшествует commit БД.
6. Если ни одна файловая реплика не записана, завершить ошибку. При частичном успехе сохранить доступные location и отметить остальные `MISSING`.

Файловая система и БД не образуют распределённую транзакцию. Файлы, оставшиеся после отката БД, считаются orphans и обрабатываются inventory.

Создание и все замены уже завершённых файлов при rewrite, recovery, repair, rebuild и rebalance выполняются через полностью записанный временный файл в соседней директории и `ATOMIC_MOVE`. Активные ZIP являются исключением: их потоки создают и наполняют конечный файл непосредственно, а recovery обрабатывает неполный хвост после аварии. Если файловая система не поддерживает атомарное перемещение, используется fallback на обычный `Files.move`. Это принятый компромисс переносимости: содержимое temp-файла полностью записано до перемещения, но строгая атомарность публикации и замены гарантируется только при поддержке `ATOMIC_MOVE`.

### 6.2 Inline

Текст декодируется строго как UTF-8 и сохраняется в `body_text`. Некорректная UTF-8 последовательность отклоняется. Чтение возвращает UTF-8 байты и при включённой проверке сравнивает SHA-256.

### 6.3 Отдельный файл

Media больше `size-limit-for-separated-file` сохраняется как `<uuid-hex>.bin` по пути `FilePathStrategy`. Сначала создаётся временный файл в целевой директории, затем выполняются flush и перемещение с `ATOMIC_MOVE` либо обычным fallback при его неподдержке. Существующий объект тем же UUID не перезаписывается, кроме явного восстановления идентичной реплики.

### 6.4 ZIP-bucket

Остальные Media добавляются в активный bucket Archive. Имя записи — lowercase UUID без дефисов. Для каждой выбранной реплики bucket существует свой ZIP и свой открытый output stream.

После `writeNext` выполняется flush. Bucket закрывается, если после добавления достигнут `size-limit-for-archive` или `count-limit-for-archive`. Перед добавлением также проверяется оставшаяся ёмкость выбранных Storage: если новая запись не помещается, bucket закрывается до записи, а следующий bucket создаётся на других подходящих Storage. Следующее сохранение после закрытия создаёт новый bucket.

Reservation рассчитывается отдельно для каждой реплики по фактическому текущему ZIP offset, физическому числу attempted entries и консервативной deflate-границе содержимого. Счётчик увеличивается до `putArchiveEntry` и не уменьшается после ошибки записи или rollback БД, поэтому частичные и невидимые в метаданных Media entries также резервируют место. Он включает local/central headers, 32-byte имя, classic descriptor 16 bytes либо ZIP64 descriptor 24 bytes, local ZIP64 extra 20 bytes, центральный ZIP64 extra 28 bytes на каждую запись и EOCD 22 bytes. Central extra резервируется всегда; local extra и ZIP64 descriptor — при размере содержимого или его compression bound `>= 0xFFFFFFFF`. При `entries >= 0xFFFF` или central directory offset `>= 0xFFFFFFFF` дополнительно резервируются ZIP64 EOCD 56 bytes и locator 20 bytes. После flush проверка finalization повторяется по фактическому central directory offset.

Bucket получает `SEALED` только после успешного закрытия хотя бы одной реплики и сохранения состояния в БД. Если закрытие всех реплик завершилось ошибкой, их streams сохраняются для retry, а bucket остаётся `ACTIVE` с пустым `sealedAt`. Ошибка persistence возвращает in-memory bucket в `ACTIVE`; retry использует признак уже успешного физического закрытия и не переоткрывает освобождённые streams. Rollback после удаления bucket из active-реестра восстанавливает `SEALED` только при наличии фактически закрытой реплики; иначе сохраняет `ACTIVE`, pending ownership и возможность последующих retry/recovery вместе с ранее committed Media.

После частичного sealing failed streams остаются во владении менеджера в отдельном pending-реестре. Повторное закрытие, scheduler, shutdown и закрытие перед чтением/maintenance продолжают disposal через исходный output stream, поскольку повторный `ZipArchiveOutputStream.close()` может быть no-op. Успешный retry проверяет существующий ZIP, сохраняет `MISSING` для удалённого файла, освобождает ресурсы и изменяет только location cleanup metadata: состояние `SEALED` и исходный `sealedAt` bucket не перезаписываются. Пока close продолжает падать, ошибка возвращается вызывающему, а ресурсы остаются доступными для следующего retry. Закрытие Archive сначала обрабатывает active bucket, затем пытается освободить все текущие и новые pending candidates; ошибки нескольких candidates агрегируются, а maintenance не начинается с открытыми owned streams.

Перед чтением bucket и перед maintenance, требующим закрытый ZIP, bucket закрывается на всех доступных репликах. После этого он остаётся `SEALED`; чтение не переоткрывает его для записи.

При частичной ошибке реплики bucket продолжает наполняться на исправных Storage, а отсутствующая реплика остаётся `MISSING` до repair.

### 6.5 Чтение

- `INLINE`: чтение из `body_text`.
- `FILE`: чтение выбранной `AVAILABLE` location.
- `ZIP`: закрытие активного bucket, затем чтение записи по UUID.

Для нескольких `AVAILABLE` location применяется round-robin. При ошибке чтения или checksum location помечается `CORRUPT`, после чего пробуются другие реплики. Если ни одна реплика не вернула корректные байты, выбрасывается исключение с исходными причинами.

`findById` читает только метаданные и не закрывает bucket. `mediaIteratorInNaturalOrder` закрывает bucket, читает ZIP через `InputNaturalOrderIterator`, сопоставляет имя записи с Media и закрывает ресурсы при исчерпании или ошибке. Перед выдачей любой записи candidate central directory проверяется на полный набор known entries из БД и duplicate names; неполная реплика помечается `CORRUPT` до выдачи её содержимого. Unknown/orphan entries пропускаются без порчи location. Повторная известная ZIP entry считается ошибкой реплики и вызывает failover; clean EOF дополнительно принимается только после обнаружения всех known entries. После переключения iterator пропускает orphans и reconciliation по уже возвращённым known entries исключает повторную выдачу Media; терминальная ошибка выбрасывается после исчерпания candidates.

## 7. Потокобезопасность

- Добавление в активный bucket защищено блокировкой Archive; создание и выбор bucket происходят под этой же блокировкой.
- Закрытие и чтение bucket защищены блокировкой Archive, общей с `ActiveBucketManager`, записью Media и maintenance.
- Round-robin счётчики и реестр активных bucket потокобезопасны.
- Maintenance на одном Archive выполняется эксклюзивно по отношению к записи, чтению содержимого и другому maintenance. Iterator удерживает archive lock до исчерпания, ошибки или `close`; maintenance из другого потока ждёт освобождения, а same-thread reentrant maintenance отклоняется с `IllegalStateException` до изменений файлов и БД. На разных Archive операции независимы.
- Планировщик проверяет оба таймаута и закрывает bucket под теми же блокировками, что и обычная запись.
- При graceful shutdown выполняется попытка закрыть все output streams и перевести активные bucket в `SEALED`; при полном сбое закрытия ресурсы и `ACTIVE` сохраняются для последующего retry. Для уже sealed bucket с failed replicas shutdown повторяет pending cleanup без изменения sealing metadata.

Блокировки процессные; одна файловая директория не должна совместно изменяться несколькими экземплярами приложения без внешней координации.

## 8. Recovery

При запуске находятся bucket с состоянием `ACTIVE`, для которых нет открытого менеджером потока:

1. Каждая location с фактически существующим ZIP сканируется последовательно по local ZIP headers независимо от сохранённого состояния, включая `MISSING`; отсутствующий файл сохраняет состояние `MISSING` и не используется как repair target.
2. Полностью прочитанные записи переносятся во временный валидный ZIP; неполный хвост отбрасывается.
3. Временный ZIP заменяет повреждённый через `ATOMIC_MOVE` либо обычный fallback при его неподдержке, bucket переводится в `SEALED`; фактическое число recovered local entries сохраняется в `physical_entry_count` каждой восстановленной или пересобранной реплики.
4. Записи сверяются с БД и checksum при настройке `verify-checksum=true`; duplicate known entry делает реплику invalid и запускает repair из healthy source, если он доступен.
5. Исправная реплика может служить источником для repair другой существующей повреждённой реплики. Неизвестные записи не удаляются recovery; этим управляет inventory с соответствующими опциями.

Если ни одну реплику восстановить нельзя, recovery завершается ошибкой запуска с указанием bucket и Storage, чтобы не создавать видимость успешно восстановленного архива.

## 9. Maintenance

### 9.1 Inventory

Опции:

- `open-archives` — открывать ZIP и сопоставлять entries;
- `verify-content` — читать содержимое;
- `verify-checksums` — проверять SHA-256;
- `delete-orphans` — удалять объекты, отсутствующие в БД;
- `repair-missing-replicas` — восстанавливать `MISSING` и `CORRUPT` из исправной реплики.

Инвентаризация просматривает только настроенные корни Storage. Отдельные файлы и ZIP сопоставляются по UUID в имени. Перед проверками и orphan scanning inventory актуализирует пути по фактически найденным управляемым файлам: восстанавливает отсутствующую location и переносит существующую на найденный путь. Если сохранённый путь существует, он сохраняется; иначе выбирается лексикографически первый фактический путь. Все невыбранные same-UUID duplicates сохраняются независимо от состояния выбранной location и учитываются в отчёте как `scanned` и `skipped`, а не удаляются как orphans. Если выбранная копия оказалась `CORRUPT` или была удалена, последующая inventory может выбрать сохранённую healthy duplicate. При `open-archives` entries сопоставляются с Media и bucket в БД. К удалению допускаются только управляемые имена `<uuid-hex>.bin`, `<uuid-hex>.zip`, ZIP entries `<uuid-hex>` и временные файлы этих объектов, не являющиеся retained duplicates; посторонние файлы пропускаются и включаются в отчёт.

Удаление неизвестного standalone-файла или ZIP выполняется при `delete-orphans`. Удаление неизвестных ZIP entries дополнительно требует `open-archives` и выполняется пересборкой во временный ZIP с заменой через `ATOMIC_MOVE` либо обычный fallback. Без `open-archives` содержимое известного ZIP не изменяется.

При чтении и проверке checksum состояния location актуализируются. Repair сначала создаёт полную новую копию, проверяет её и лишь затем переводит location в `AVAILABLE`. После ZIP repair и пересборки для удаления orphan entries фактические local entries повторно считаются, а результат сохраняется в `physical_entry_count` изменённой location.

### 9.2 Rewrite

Все активные bucket Archive закрываются. Каждый известный файл перезаписывается через временный файл в том же Storage с последующим `ATOMIC_MOVE` либо обычным fallback при его неподдержке. До и после замены содержимое читается повторно: для ZIP проверяется наличие всех ожидаемых entries, а при включённом `verify-checksum` дополнительно сверяется SHA-256. Location и путь не меняются; результат попадает в log.

### 9.3 Rebalance

Источниками являются только Storage с `max-size`, у которых занятый объём достиг лимита. Объекты перемещаются на другие Storage того же Archive с достаточным свободным местом, пока исходный Storage не опустится до `rebalance-target-fill-ratio` (по умолчанию 0.8) или не закончатся подходящие цели.

Для отдельного Media перемещается его файл; для ZIP перемещается весь bucket. При зеркалировании перемещается только реплика с переполненного Storage, а цель не может уже содержать другую реплику того же объекта.

Порядок перемещения: скопировать и проверить новый файл, обновить location в БД, удалить старый файл. Для ZIP новая location получает `physical_entry_count`, посчитанный по фактическим local entries назначения. Старый файл, оставшийся после сбоя, удаляется как orphan последующей inventory.

## 10. Конфигурация

```yaml
context:
  archive:
    fs:
      verify-checksum: true
      size-limit-for-inline-text: 65536
      size-limit-for-separated-file: 262144
      size-limit-for-archive: 268435456
      count-limit-for-archive: 16384
      path-depth: 2
      bucket-idle-timeout: 60s
      bucket-max-lifetime: 15m
      bucket-close-check-interval: 1s
      rebalance-target-fill-ratio: 0.8
      archives:
        - id: 11111111-2222-3333-4444-555555555555
          name: main
          mirroring-enabled: true
          storages:
            - name: disk1
              path: /data/archive-1
              max-size: 1099511627776
            - name: disk2
              path: /data/archive-2
              max-size: 1099511627776
```

При запуске проверяются:

- уникальные и обязательные UUID и имена Archive;
- уникальные имена и нормализованные пути Storage в пределах Archive;
- глобальную непересекаемость корней любых двух Storage: после нормализации абсолютного пути разрешается `toRealPath()` deepest existing ancestor, затем добавляется несуществующий suffix; канонические корни не могут совпадать или быть вложенными независимо от Archive, что также исключает symlink aliases и межтенантное удаление при destructive inventory;
- минимум один Storage, а для mirroring — минимум два;
- неотрицательные пороги, положительные лимиты bucket и таймауты;
- `path-depth` от 0 до 15;
- `rebalance-target-fill-ratio` в диапазоне `(0, 1)`;
- `size-limit-for-inline-text <= size-limit-for-separated-file <= size-limit-for-archive`.

`max-size` задаётся в байтах. Физическая разделённость двух Storage обеспечивается конфигурацией эксплуатации.

## 11. Ошибки

Публичные операции используют:

- `IllegalArgumentException` для отсутствующего Archive, некорректных аргументов, нарушения неизменяемости и неверной UTF-8;
- `NoSuchElementException` для отсутствующего Media или Bucket при операциях, требующих его наличия;
- `IllegalStateException` для некорректного состояния bucket и отсутствия пригодных Storage;
- `UncheckedIOException` для файловых ошибок, после попыток использовать остальные реплики.

`findById` и metadata getters сохраняют `Optional`-семантику существующего API. В отчётах maintenance ошибки содержат объект, Storage и исходное сообщение.

## 12. Тестовая стратегия

- Binding и validation всех параметров, включая значения по умолчанию.
- Пути UUID и границы `path-depth`.
- Inline, средний текст в ZIP, нетекстовый ZIP, отдельный файл и строгий UTF-8.
- Идемпотентность, запрет изменения контента и разрешённое обновление метаданных.
- Archive/Bucket API, `Optional`-семантика и естественный порядок iterator.
- Закрытие ZIP по размеру, количеству, idle timeout, max lifetime, чтению и shutdown.
- Деградированная запись, выбор реплики, checksum fallback и repair.
- Recovery валидных записей и отбрасывание неполного хвоста.
- Inventory со всеми сочетаниями опций, orphan entries, rewrite, rebalance и журналирование ошибок.
- Параллельные сохранения и чтение с итоговой проверкой количества, распределения и SHA-256.
- Flyway + H2 в PostgreSQL mode, реальные временные директории и реальные ZIP.
- Maven-тесты `archive-fs` с `-am`, затем полная сборка реактора.

## 13. План реализации

1. Расширить API сохранения и конфигурацию, добавить validation и обновить существующие тесты.
2. Добавить Flyway, зависимости БД, миграцию, JPA-сущности, enum, репозитории и mapper.
3. Реализовать файловые операции, SHA-256, выбор Storage, location и отдельные/inline Media.
4. Реализовать активные ZIP, лимиты, таймауты, закрытие перед чтением, iterator и graceful shutdown.
5. Добавить зеркалирование, деградацию, round-robin, проверку checksum и recovery.
6. Реализовать Archive/Bucket API и потокобезопасную координацию операций.
7. Реализовать inventory, repair, rewrite, rebalance и maintenance log.
8. Дополнить unit/integration/concurrency-тесты, выполнить модульную и полную Maven-проверку.
