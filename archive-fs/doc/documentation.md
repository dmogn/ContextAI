# Техническая документация archive-fs

## 1. Назначение модуля

`archive-fs` — Spring Boot-модуль для долговременного хранения медиаконтента и его метаданных. Он реализует три способа хранения содержимого:

- текст небольшого размера — непосредственно в реляционной БД;
- содержимое среднего размера — в ZIP-bucket на файловом Storage;
- содержимое большого размера — в отдельном файле на Storage.

Модуль поддерживает несколько Archive как tenant-пространств, несколько Storage в Archive, зеркалирование на две реплики, деградированную запись, проверку контрольных сумм, восстановление после сбоев и maintenance-операции.

Основные публичные интерфейсы находятся в `archive-api`. Реализация, maintenance API, JPA-модель и Flyway-миграции находятся в `archive-fs`. Архитектурные решения и детальные формулы ZIP capacity описаны дополнительно в `ARCHITECTURE.md`.

## 2. Принятые технические решения

### 2.1 Модель хранения

- **Archive** — tenant и граница блокировок. Задаётся только в Spring-конфигурации.
- **Storage** — корневая директория на файловой системе. Задаётся только в Spring-конфигурации.
- **Bucket** — ZIP-архив с Media среднего размера. Метаданные bucket хранятся в БД.
- **Media** — неизменяемое содержимое и изменяемые внешние метаданные.
- Идентификаторы Media и Bucket — глобально уникальные UUID. Поэтому операции чтения не требуют `archiveId`.
- `archiveId` передаётся отдельным аргументом только при сохранении и не дублируется в публичной модели `Media`.

### 2.2 Неизменяемость и идемпотентность

Контент Media нельзя изменить после сохранения:

- повторный вызов с тем же UUID и тем же SHA-256 завершается успешно без повторной записи;
- тот же UUID с другим содержимым вызывает `IllegalArgumentException`;
- `updateMetadata` изменяет только тип и сведения об исходном источнике;
- отдельной операции удаления Media в публичном API нет.

UUID следует назначать глобально, а не независимо внутри каждого Archive. Существующая запись Media имеет приоритет при идемпотентном повторе.

### 2.3 Кодировка и контрольные суммы

- `PLAIN_TEXT`, `FORMATTED_TEXT` и `CODE` считаются текстовыми типами.
- Все текстовые типы всегда проверяются как строгий UTF-8, включая текст, сохраняемый в ZIP или отдельный файл.
- SHA-256 вычисляется по исходным байтам и хранится как 64 lowercase hex-символа.
- При `verify-checksum=true` контрольная сумма проверяется при обычном чтении и при bucket-итерации.
- Ошибка чтения или checksum файловой реплики переводит её в `CORRUPT`; сервис пытается прочитать остальные реплики.

### 2.4 Файловая публикация

Создание отдельных файлов и замена завершённых файлов выполняются через полностью записанный sibling temp-файл и `ATOMIC_MOVE`. Если файловая система не поддерживает атомарное перемещение, используется обычный `Files.move`.

Это принятый компромисс переносимости: строгая атомарность публикации гарантируется только при поддержке `ATOMIC_MOVE`. Активные ZIP создаются непосредственно как конечные файлы, поскольку в них выполняется потоковое добавление и flush; неполное состояние после аварии обрабатывает recovery.

### 2.5 Репликация

При включённом зеркалировании создаются две реплики на разных Storage:

- успех допускается, если хотя бы одна реплика записана;
- незаписанная реплика получает состояние `MISSING`;
- если ни одна реплика не записана, операция завершается ошибкой;
- восстановление отсутствующих и повреждённых копий выполняется явно через inventory;
- обычное чтение распределяется между `AVAILABLE` репликами по round-robin.

Физическая разделённость Storage по разным носителям обеспечивается эксплуатационной конфигурацией и не определяется программно.

### 2.5.1 Изоляция корней Storage

Корни любых двух Storage не могут совпадать или быть вложенными, включая Storage одного Archive. При проверке учитываются абсолютный нормализованный путь, real path deepest existing ancestor и несуществующий suffix. Это предотвращает как symlink aliases, так и удаление данных другого Archive при destructive inventory.

### 2.6 Поля для поиска

В таблице `media` зарезервированы:

- `search_text TEXT`;
- `embedding BYTEA`.

Они имеют универсальные типы для PostgreSQL-compatible БД и H2. Их заполнение и сам поиск выполняются вне `archive-fs`.

## 3. Подключение и настройка

### 3.1 Maven

```xml
<dependency>
    <groupId>context</groupId>
    <artifactId>archive-fs</artifactId>
    <version>0.1-SNAPSHOT</version>
</dependency>
```

`archive-fs` транзитивно предоставляет `archive-api`, `archive-compress`, Spring Data JPA, Flyway и PostgreSQL JDBC driver.

### 3.2 Регистрация в Spring Boot

Если корневой пакет приложения — `context` или его родитель, стандартного component scan достаточно. Для приложения с другим пакетом необходимо явно зарегистрировать компоненты, entities и repositories:

```java
@Configuration
@ComponentScan("context.archive")
@EntityScan("context.archive.model")
@EnableJpaRepositories("context.archive.repository")
public class ArchiveFsConfiguration {
}
```

Также требуется настроенный `DataSource`. Миграции находятся в `classpath:db/migration` и применяются Flyway автоматически.

```yaml
spring:
  jpa:
    hibernate:
      ddl-auto: none
  flyway:
    enabled: true
```

Не используйте автоматическое создание схемы Hibernate как замену миграциям.

### 3.3 Пример конфигурации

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
              path: /data/context-archive/disk1
              max-size: 1099511627776
            - name: disk2
              path: /data/context-archive/disk2
              max-size: 1099511627776
```

### 3.4 Параметры

| Параметр | Значение по умолчанию | Назначение |
|---|---:|---|
| `verify-checksum` | `true` | Проверка SHA-256 при чтении и maintenance |
| `size-limit-for-inline-text` | `65536` | Максимальный размер inline-текста в байтах |
| `size-limit-for-separated-file` | `262144` | Порог отдельного файла в байтах |
| `size-limit-for-archive` | `268435456` | Максимальный суммарный исходный размер Media в bucket |
| `count-limit-for-archive` | `16384` | Максимальное число Media в bucket |
| `path-depth` | `2` | Число UUID-директорий в относительном пути; допустимо 0–15 |
| `bucket-idle-timeout` | `60s` | Время простоя до закрытия активного bucket |
| `bucket-max-lifetime` | `15m` | Максимальное время жизни активного bucket |
| `bucket-close-check-interval` | `1s` | Период scheduler для таймаутов и pending cleanup |
| `rebalance-target-fill-ratio` | `0.8` | Целевая заполненность переполненного Storage после rebalance |
| `archives[].id` | — | Обязательный уникальный UUID Archive |
| `archives[].name` | — | Обязательное уникальное непустое имя |
| `archives[].mirroring-enabled` | `false` | Запись двух реплик |
| `archives[].storages[].name` | — | Уникальное имя Storage внутри Archive |
| `archives[].storages[].path` | — | Непересекающийся корневой путь Storage |
| `archives[].storages[].max-size` | `null` | Лимит управляемых байтов; без него учитывается только свободное место ФС |

Все размеры задаются в байтах. Пороги времени используют Spring Boot `Duration`, например `60s`, `15m`, `1h`.

При запуске проверяются обязательные UUID/имена/пути, уникальность идентификаторов и Storage, непересекаемость корней, минимум один Storage на Archive, минимум два Storage для mirroring, неотрицательные размеры, положительные лимиты и таймауты, диапазоны `path-depth` и fill ratio, а также:

```text
size-limit-for-inline-text
    <= size-limit-for-separated-file
    <= size-limit-for-archive
```

По умолчанию список Archive пуст. Операции с неизвестным `archiveId` отклоняются до явного добавления конфигурации.

## 4. Выбор режима хранения

Решение принимается по типу и числу исходных байтов в следующем порядке:

```text
если тип текстовый и size <= size-limit-for-inline-text:
    INLINE — body_text в БД
иначе если size > size-limit-for-separated-file:
    FILE — отдельный .bin
иначе:
    ZIP — entry в активном bucket
```

Следовательно:

- равенство inline threshold оставляет текст в БД;
- равенство separated-file threshold оставляет Media в ZIP;
- средний текст больше inline threshold, но не больше separated-file threshold попадает в ZIP;
- нетекстовый Media до separated-file threshold включительно попадает в ZIP.

## 5. Внешний API MediaService

Внедрение:

```java
@Service
public class DocumentService {
    private final MediaService mediaService;

    public DocumentService(MediaService mediaService) {
        this.mediaService = mediaService;
    }
}
```

### 5.1 Сохранение

```java
UUID archiveId = UUID.fromString("11111111-2222-3333-4444-555555555555");
Media media = Media.builder()
        .type(MediaType.PLAIN_TEXT)
        .originalSourceType("telegram")
        .originalSourcePath("channel/123")
        .originalId("message-456")
        .build();

byte[] content = "Текст документа".getBytes(StandardCharsets.UTF_8);
mediaService.saveContent(archiveId, media, content);

UUID mediaId = media.getId();
```

Сигнатура:

```java
void saveContent(UUID archiveId, Media media, byte[] bytes);
```

Особенности:

- если `id` не задан, модуль присваивает UUID переданному объекту;
- `length` и `checksum` всегда вычисляются заново из `bytes`;
- `createdAt` сохраняется из объекта, а при `null` устанавливается модулем;
- `bodyText` заполняется для inline Media и очищается для остальных режимов;
- `archiveId`, `media`, `type` и `bytes` обязательны;
- публичный API принимает весь контент как `byte[]`; streaming API отсутствует.

Не используйте повторно один изменяемый экземпляр `Media` для параллельных независимых сохранений, поскольку метод заполняет его служебные поля.

### 5.2 Получение метаданных и содержимого

```java
Optional<Media> metadata = mediaService.findById(mediaId);
byte[] restored = mediaService.getContent(mediaId);
```

- `findById` возвращает `Optional.empty()` для неизвестного UUID и не закрывает активный bucket.
- `getContent` выбрасывает `NoSuchElementException`, если Media не существует.
- Чтение ZIP сначала закрывает активный bucket. После этого bucket остаётся `SEALED`, а следующее сохранение создаёт новый bucket.
- При отсутствии исправных реплик выбрасывается `UncheckedIOException` с исходными причинами.

### 5.3 Обновление метаданных

```java
Media media = mediaService.findById(mediaId).orElseThrow();
media.setOriginalSourcePath("channel/renamed");
media.setOriginalId("message-456");
mediaService.updateMetadata(media);
```

Можно изменить:

- `type`;
- `originalSourceType`;
- `originalSourcePath`;
- `originalId`.

Нельзя изменить через этот метод UUID, Archive, размер, checksum, содержимое, `bodyText`, location и `createdAt`. Изменение типа не перемещает содержимое в другой режим хранения и не выполняет повторное кодирование уже сохранённых байтов.

### 5.4 Получение Bucket

```java
Optional<Bucket> bucket = mediaService.getMediaChannel(media);
Optional<Bucket> sameBucket = mediaService.getBucketMetadata(bucketId);
```

`getMediaChannel` — историческое имя метода получения bucket для Media:

- для ZIP Media возвращает `Optional` с bucket;
- для `INLINE` и `FILE` возвращает `Optional.empty()`;
- для неизвестного Media также возвращает `Optional.empty()`.

`Bucket` содержит `id`, `mediaCount` и суммарный исходный `size` содержимого. Состояние `ACTIVE/SEALED` является внутренним и не входит в API-модель.

### 5.5 Итерация по bucket

```java
Bucket bucket = mediaService.getMediaChannel(media).orElseThrow();
Iterator<Pair<Media, byte[]>> iterator =
        mediaService.mediaIteratorInNaturalOrder(bucket);
try {
    while (iterator.hasNext()) {
        Pair<Media, byte[]> pair = iterator.next();
        process(pair.getFirst(), pair.getSecond());
    }
} finally {
    if (iterator instanceof Closeable closeable) {
        closeable.close();
    }
}
```

Особенности iterator:

- порядок соответствует физическому порядку known entries в ZIP;
- перед выдачей проверяется полнота central directory и отсутствие duplicate names;
- unknown/orphan entries пропускаются и не портят реплику;
- при checksum/IO-ошибке выполняется failover на другую реплику без повторной выдачи уже возвращённых Media;
- ресурсы автоматически закрываются при нормальном исчерпании и ошибке;
- при досрочном прекращении итерации необходимо вызвать `close()`, поскольку iterator удерживает archive lock;
- maintenance из другого потока ждёт закрытия iterator, а maintenance из потока-владельца отклоняется с `IllegalStateException`.

Хотя публичный статический тип — `Iterator`, реализация также реализует `Closeable`. Проверка `instanceof Closeable` позволяет корректно освободить ресурсы без привязки к package-private классу реализации.

## 6. Внешний API ArchiveService

```java
List<Archive> archives = archiveService.getArchives();
List<Storage> storages = archiveService.getArchiveStorages(archiveId);
Iterator<Bucket> buckets = archiveService.bucketIterator(archiveId);
```

| Метод | Поведение |
|---|---|
| `getArchives()` | Возвращает Archive из Spring-конфигурации |
| `getArchiveStorages(archiveId)` | Возвращает копии Storage указанного Archive |
| `bucketIterator(archiveId)` | Возвращает metadata iterator по bucket, отсортированным по UUID |

Метаданные Archive и Storage создаются заново из конфигурации; изменение возвращённых объектов не изменяет конфигурацию приложения. `Archive.createdAt` в текущей реализации не заполняется, поскольку конфигурация не содержит этого значения.

`bucketIterator` загружает только метаданные bucket и не открывает ZIP-файлы.

## 7. Maintenance API

Публичный сервис реализации:

```java
private final ArchiveMaintenanceService maintenanceService;
```

Методы:

```java
MaintenanceReport inventory(UUID archiveId, InventoryOptions options);
MaintenanceReport rewrite(UUID archiveId);
MaintenanceReport rebalance(UUID archiveId);
```

Все операции закрывают активные и pending bucket, выполняются эксклюзивно с записью, чтением содержимого и другим maintenance того же Archive и записывают журнал в `maintenance_log`.

### 7.1 InventoryOptions

```java
public record InventoryOptions(
        boolean openArchives,
        boolean verifyContent,
        boolean verifyChecksums,
        boolean deleteOrphans,
        boolean repairMissingReplicas
) {}
```

| Опция | Назначение |
|---|---|
| `openArchives` | Открывать ZIP и сопоставлять entries с БД |
| `verifyContent` | Читать содержимое объектов |
| `verifyChecksums` | Проверять SHA-256 содержимого |
| `deleteOrphans` | Удалять управляемые файлы/entries, отсутствующие в БД |
| `repairMissingReplicas` | Восстанавливать `MISSING` и `CORRUPT` из исправной реплики |

Удаление неизвестных ZIP entries требует одновременно `openArchives=true` и `deleteOrphans=true`.

Пример полной проверки с восстановлением, но без удаления:

```java
MaintenanceReport report = maintenanceService.inventory(
        archiveId,
        new InventoryOptions(true, true, true, false, true)
);

if (!report.errors().isEmpty()) {
    report.errors().forEach(error ->
            log.warn("Archive maintenance: object={}, storage={}, error={}",
                    error.objectId(), error.storageName(), error.message()));
}
```

### 7.2 Актуализация путей

Inventory не только находит ошибки, но и восстанавливает location metadata после перемещения или переконфигурации Storage:

- сопоставляет управляемые `.bin` и `.zip` по UUID в имени;
- создаёт отсутствующую location для существующего Media/Bucket;
- заменяет устаревший относительный путь фактическим;
- сохраняет существующий путь, если он остаётся доступным;
- иначе детерминированно выбирает лексикографически первый путь.

Same-UUID duplicates сохраняются и отражаются как `scanned/skipped`, а не удаляются автоматически. Это предотвращает удаление последней исправной копии после выбора повреждённого пути.

### 7.3 Безопасность удаления

При `deleteOrphans=true` удаляются только управляемые имена:

- `<uuid-hex>.bin`;
- `<uuid-hex>.zip`;
- временные файлы этих объектов;
- `<uuid-hex>` entries внутри ZIP при разрешённой пересборке.

Посторонние файлы пропускаются. Retained same-UUID duplicates не считаются автоматическими orphans.

### 7.4 Rewrite

`rewrite(archiveId)` перезаписывает каждый известный файл в том же Storage и по тому же пути:

1. активные bucket закрываются;
2. содержимое читается и проверяется;
3. создаётся полностью записанный temp-файл;
4. выполняется замена через `ATOMIC_MOVE` или обычный fallback;
5. ZIP дополнительно проверяется на наличие ожидаемых entries.

Location и путь не меняются.

### 7.5 Rebalance

`rebalance(archiveId)` перемещает объекты только со Storage, у которых задан `max-size` и фактический управляемый объём достиг лимита.

Перемещение продолжается до `rebalance-target-fill-ratio` или исчерпания подходящих целей:

- отдельный Media перемещается как `.bin`;
- bucket перемещается целиком как ZIP;
- новая копия проверяется до обновления location;
- старый файл удаляется после обновления БД;
- при mirroring перемещается только реплика с переполненного Storage;
- цель не может содержать другую реплику того же объекта;
- ошибка capacity probe одного Storage не блокирует остальные кандидаты и попадает в отчёт.

### 7.6 MaintenanceReport и журнал

```java
public record MaintenanceReport(
        int scanned,
        int updated,
        int deleted,
        int repaired,
        int skipped,
        List<MaintenanceError> errors
) {}
```

`MaintenanceError` содержит `objectId`, `storageName` и `message`. Список ошибок неизменяем.

Ошибки отдельных объектов собираются в отчёт, поэтому maintenance может вернуть частичный результат. Журнал получает:

- `RUNNING` при старте;
- `SUCCEEDED`, если `errors` пуст;
- `FAILED`, если есть хотя бы одна ошибка.

Некорректные аргументы и same-thread iterator conflict могут быть выброшены до выполнения maintenance и не формируют обычный отчёт операции.

## 8. Внутренние механизмы

### 8.1 Выбор Storage и пути

Для новой записи выбирается Storage с наибольшим доступным объёмом:

```text
remaining = min(
    свободное место файловой системы,
    max-size - управляемые байты, если max-size задан
)
```

При равенстве используется round-robin. Storage с ошибкой capacity probe пропускается, а при отсутствии всех кандидатов ошибки агрегируются.

Отдельные файлы получают относительный путь по UUID:

```text
<uuid-directory-levels>/<32-lowercase-hex-uuid>.bin
```

ZIP-файлы используют расширение `.zip`, а entries внутри них — 32 lowercase hex-символа UUID без расширения. `path-depth` определяет число промежуточных директорий. Location хранит относительный путь, поэтому смена корня Storage не требует переписывания всех записей БД.

### 8.2 Активный bucket

Для Archive существует не более одного активного bucket на выбранный набор реплик. Каждый append:

1. записывает ZIP entry;
2. выполняет flush;
3. обновляет размеры и физические счётчики;
4. проверяет лимиты и ёмкость.

Bucket закрывается:

- при достижении `size-limit-for-archive`;
- при достижении `count-limit-for-archive`;
- при недостаточной ёмкости для следующей записи;
- по idle timeout;
- по maximum lifetime;
- перед чтением содержимого или iterator;
- перед maintenance;
- при graceful shutdown.

После закрытия bucket не переоткрывается для добавления. Частые чтения активных bucket могут увеличивать число небольших ZIP.

`SEALED` устанавливается только после успешного закрытия хотя бы одной реплики и сохранения состояния в БД. Failed streams сохраняются во владении менеджера для retry; scheduler, shutdown и close перед maintenance продолжают cleanup.

### 8.3 ZIP capacity и ZIP64

Перед записью резервируется место не только на исходные байты, но и на:

- local и central headers;
- имя entry;
- deflate expansion;
- data descriptor;
- classic и ZIP64 extra fields;
- central directory, EOCD, ZIP64 EOCD и locator.

Расчёт выполняется отдельно для каждой реплики по фактическому ZIP offset и `physical_entry_count`. Счётчик включает attempted, partial и rollback entries, поэтому незавершённые физические записи не позволяют занижать reservation.

После flush и close выполняется дополнительная проверка фактического размера. Поддерживается полный ZIP64 accounting, а не ограничение classic ZIP.

### 8.4 Транзакции и согласованность

Файловая система и БД не образуют распределённую транзакцию. Порядок сохранения:

```text
archive lock
  -> REQUIRES_NEW transaction
       -> файловые операции
       -> сохранение Media/Bucket/location
  -> commit или rollback
  -> reconciliation служебного состояния
  -> освобождение archive lock
```

Если commit БД откатывается после записи файла, файл может остаться orphan и будет обработан inventory. Bucket counters и location states после rollback reconciliруются с фактическим состоянием реплик. Ошибка reconciliation передаётся исходному вызывающему, а не только записывается в log Spring callback.

### 8.5 Блокировки

Блокировки процессные и выполняются на уровне Archive:

- запись и обновление метаданных;
- чтение содержимого;
- активный bucket lifecycle;
- scheduler и shutdown;
- maintenance;
- весь срок жизни bucket iterator.

Операции над разными Archive независимы. Несколько экземпляров приложения не должны изменять один и тот же Storage без внешней координации.

### 8.6 Recovery

Recovery выполняется на этапе `SmartInitializingSingleton`, до готовности приложения к внешнему трафику, и использует Archive locks.

Для unmanaged `ACTIVE` bucket:

1. проверяются все фактически существующие ZIP, включая location с сохранённым `MISSING`;
2. выполняется последовательное чтение local ZIP headers;
3. полностью прочитанные entries переносятся в новый валидный ZIP;
4. неполный хвост отбрасывается;
5. duplicate known entries делают реплику invalid;
6. исправная реплика используется для repair остальных;
7. unknown entries сохраняются для последующей inventory;
8. восстанавливается фактический `physical_entry_count`;
9. bucket переводится в `SEALED`.

Если ни одну реплику восстановить нельзя, запуск завершается ошибкой.

### 8.7 Основные таблицы

- `media` — публичные метаданные, inline body, режим хранения и поисковые поля.
- `bucket` — Archive, состояние, committed count/size и временные метки.
- `media_location` — реплики отдельных файлов.
- `bucket_location` — реплики ZIP и `physical_entry_count`.
- `maintenance_log` — статус и отчёт maintenance-операций.

Текущие миграции:

- `V1__archive_fs.sql` — основная схема;
- `V2__bucket_location_physical_entry_count.sql` — физический счётчик ZIP entries.

## 9. Ошибки и особенности обработки

| Тип | Основные случаи |
|---|---|
| `IllegalArgumentException` | Null/некорректные аргументы, неизвестный Archive, нарушение неизменяемости, неверный UTF-8 |
| `NoSuchElementException` | Обязательный Media/Bucket не найден; вызов `next()` после исчерпания |
| `IllegalStateException` | Некорректный lifecycle, отсутствие пригодных Storage, same-thread maintenance при открытом iterator |
| `UncheckedIOException` | Файловые/ZIP ошибки после попыток использовать остальные реплики |
| `Optional.empty()` | `findById`, `getMediaChannel`, `getBucketMetadata` при отсутствии соответствующего объекта |

При нескольких ошибках реплик первая обычно является основной причиной, остальные добавляются как suppressed.

## 10. Эксплуатационные особенности

- Используйте отдельные непересекающиеся директории только для управляемых архивом файлов. Посторонние файлы inventory пропускает, но не должен разделять корень с другим Storage.
- Для mirroring размещайте реплики на действительно разных физических носителях.
- Учитывайте, что `byte[]` API загружает Media в память целиком. ZIP iterator и recovery также читают отдельную entry в память.
- `deleteOrphans` следует запускать после проверочной inventory и только при исправной конфигурации всех Storage.
- Перед production-переносом Storage сохраните его `name`; корневой `path` можно изменить, после чего inventory актуализирует location.
- Не изменяйте управляемые файлы вне модуля во время его работы. Для ручного перемещения остановите запись и затем выполните inventory.
- При тестах можно заменить бин `Clock`: модуль регистрирует `Clock.systemUTC()` только при отсутствии другого `Clock`.
- Планировщик включается конфигурацией модуля автоматически.

## 11. Сборка и проверка

Модуль и зависимости:

```bash
mvn -pl archive-fs -am test
```

Весь реактор:

```bash
mvn test
```

В offline-режиме при уже загруженных зависимостях:

```bash
mvn -o test
```

Текущий набор включает unit-, H2/Flyway integration-, filesystem/ZIP-, recovery-, maintenance- и concurrency-тесты. H2 запускается в PostgreSQL mode. Реальная проверка PostgreSQL, физического ZIP размером не менее 4 GiB и symlink-сценариев на поддерживающем их окружении требуется дополнительно перед соответствующим production-развёртыванием.
