# Archive Filesystem Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Реализовать требования `archive-fs/README.md` в соответствии с согласованной `archive-fs/ARCHITECTURE.md`.

**Architecture:** Spring Boot/JPA-фасад координирует неизменяемые Media, файловые Storage и активные ZIP-bucket. Метаданные и состояния реплик хранятся в БД; активные bucket, файловый IO, репликация и maintenance разделены на независимо тестируемые компоненты.

**Tech Stack:** Java 25, Spring Boot 4.2.0, Spring Data JPA, Flyway, H2/PostgreSQL, Apache Commons Compress через `archive-compress`, JUnit 5, AssertJ.

## Global Constraints

- Исходная спецификация: `archive-fs/ARCHITECTURE.md`; S3 и поиск не реализуются.
- Media immutable; SHA-256; текст строго UTF-8.
- Активный ZIP закрывается по size/count, `60s` idle, `15m` lifetime, перед чтением и shutdown.
- Деградированная mirror-запись допустима только после хотя бы одной `AVAILABLE` реплики.
- Схема создаётся Flyway; JPA использует `ddl-auto=none`; H2 запускается в PostgreSQL mode.
- Создание и replacement/rewrite/recovery/repair/rebuild/rebalance используют полностью записанный temp-файл и сначала `ATOMIC_MOVE`; если файловая система его не поддерживает, разрешён fallback на обычный `Files.move`, поэтому строгая атомарность замены не гарантируется.
- Публичная сигнатура: `void saveContent(UUID archiveId, Media media, byte[] bytes)`.
- Новые зависимости только от модулей/библиотек, перечисленных в Task 1; новые комментарии не добавляются без необходимости.
- Все тесты используют реальные временные директории и H2; файлы тестов не остаются в репозитории.
- Изменения не коммитятся без отдельного запроса пользователя.

---

## File Structure

- `archive-api/.../MediaService.java` — добавляет `archiveId` в сохранение.
- `archive-fs/config/` — properties и startup validation.
- `archive-fs/model/` — JPA-модель и строковые enum состояний.
- `archive-fs/repository/` — репозитории Media, Bucket, location, maintenance log.
- `archive-fs/service/io/` — checksums, Storage registry и temp-file IO с `ATOMIC_MOVE` и обычным fallback.
- `archive-fs/service/bucket/` — активные ZIP, таймауты и recovery.
- `archive-fs/service/` — Media/Archive API и maintenance.
- `archive-fs/resources/db/migration/V1__archive_fs.sql` — полная исходная схема.
- `archive-fs/src/test/` — unit, H2 integration и concurrency tests.

### Task 1: API и конфигурация

**Files:**
- Modify: `archive-api/src/main/java/context/archive/service/MediaService.java`
- Modify: `archive-fs/src/main/java/context/archive/config/ArchiveConfig.java`
- Modify: `archive-fs/src/main/java/context/archive/config/ConfigArchive.java`
- Create: `archive-fs/src/main/java/context/archive/config/ArchiveConfigValidator.java`
- Modify: `archive-fs/pom.xml`
- Test: `archive-fs/src/test/java/context/archive/config/ArchiveConfigTest.java`

**Interfaces:**
- Produces: `ArchiveConfigValidator.validate(ArchiveConfig): void`, `ConfigArchive.isMirroringEnabled()`, `ArchiveConfig.getBucketIdleTimeout()/getBucketMaxLifetime()` как `Duration`.

- [ ] **Step 1: Заменить assertions и добавить failing tests**

```java
assertThat(config.getSizeLimitForInlineText()).isEqualTo(64 * 1024);
assertThat(config.getPathDepth()).isEqualTo(2);
assertThat(config.getBucketIdleTimeout()).isEqualTo(Duration.ofSeconds(60));
assertThat(config.getBucketMaxLifetime()).isEqualTo(Duration.ofMinutes(15));
assertThat(config.getRebalanceTargetFillRatio()).isEqualTo(0.8);
assertThat(config.getArchives().get(0).isMirroringEnabled()).isTrue();
assertThatIllegalArgumentException().isThrownBy(() -> validator.validate(invalidConfig));
```

Добавить случаи: дубли Archive UUID, дубли Storage name/path, Archive без Storage, mirror с одним Storage, `path-depth=16`, нулевые таймауты и нарушенный порядок лимитов.

- [ ] **Step 2: Запустить тест и подтвердить FAIL**

Run: `./mvnw -pl archive-fs -am -Dtest=ArchiveConfigTest -Dsurefire.failIfNoSpecifiedTests=false test`
Expected: compilation/test failure из-за отсутствующих properties и `validate()`.

- [ ] **Step 3: Реализовать properties и validation**

```java
void saveContent(UUID archiveId, Media media, byte[] bytes);
```

```java
private long sizeLimitForInlineText = 64 * 1024;
private int pathDepth = 2;
private Duration bucketIdleTimeout = Duration.ofSeconds(60);
private Duration bucketMaxLifetime = Duration.ofMinutes(15);
private double rebalanceTargetFillRatio = 0.8;
```

`ConfigArchive` получает `private boolean mirroringEnabled;`. `ArchiveConfigValidator` — `@Component`, получает `ArchiveConfig` через constructor injection, вызывает `validate(config)` из `InitializingBean.afterPropertiesSet()`. Публичный `validate(ArchiveConfig)` выбрасывает `IllegalArgumentException` с именем параметра и проверяет все Global Constraints и раздел 10 спецификации. Удалить `countLimitForFileSystemFolder`.

Добавить dependencies `archive-compress`, `flyway-core`, `flyway-database-postgresql` и `org.postgresql:postgresql` с scope `runtime` без явных версий.

- [ ] **Step 4: Запустить тест и подтвердить PASS**

Run: `./mvnw -pl archive-fs -am -Dtest=ArchiveConfigTest -Dsurefire.failIfNoSpecifiedTests=false test`
Expected: `BUILD SUCCESS`, все config tests PASS.

### Task 2: Flyway и JPA-модель

**Files:**
- Create: `archive-fs/src/main/resources/db/migration/V1__archive_fs.sql`
- Modify: `archive-fs/src/main/java/context/archive/model/MediaEntity.java`
- Modify: `archive-fs/src/main/java/context/archive/model/BucketEntity.java`
- Delete: `archive-fs/src/main/java/context/archive/model/ArchiveEntity.java`
- Create: `archive-fs/src/main/java/context/archive/model/{StorageMode,BucketState,LocationState,MaintenanceOperation,MaintenanceStatus}.java`
- Create: `archive-fs/src/main/java/context/archive/model/{LocationId,MediaLocationEntity,BucketLocationEntity,MaintenanceLogEntity}.java`
- Create: `archive-fs/src/main/java/context/archive/repository/{BucketRepository,MediaLocationRepository,BucketLocationRepository,MaintenanceLogRepository}.java`
- Modify: `archive-fs/src/main/java/context/archive/repository/MediaRepository.java`
- Test: `archive-fs/src/test/java/context/archive/repository/ArchiveSchemaTest.java`

**Interfaces:**
- Produces: enum `StorageMode { INLINE, ZIP, FILE }`, `BucketState { ACTIVE, SEALED }`, `LocationState { AVAILABLE, MISSING, CORRUPT }`.
- Produces: `BucketRepository.findFirstByArchiveIdAndState(UUID, BucketState)`, `MediaRepository.findByBucketIdOrderById(UUID)`.

- [ ] **Step 1: Написать failing schema test**

```java
@DataJpaTest
@TestPropertySource(properties = {
    "spring.flyway.enabled=true",
    "spring.jpa.hibernate.ddl-auto=none",
    "spring.datasource.url=jdbc:h2:mem:archive;MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1"
})
class ArchiveSchemaTest {
    @Autowired MediaRepository mediaRepository;
    @Autowired BucketRepository bucketRepository;

    @Test
    void persistsMediaAndBucketUsingFlywaySchema() {
        BucketEntity bucket = new BucketEntity();
        bucket.setId(UUID.randomUUID());
        bucket.setArchiveId(ARCHIVE_ID);
        bucket.setState(BucketState.SEALED);
        bucket.setCreatedAt(LocalDateTime.now());
        bucket.setLastWriteAt(LocalDateTime.now());
        bucketRepository.saveAndFlush(bucket);
        assertThat(bucketRepository.findById(bucket.getId())).isPresent();
    }
}
```

Также сохранить `MediaEntity` с `searchText` и `embedding`, обе location и `MaintenanceLogEntity`; проверить round-trip и `ddl-auto=none`.

- [ ] **Step 2: Запустить schema test и подтвердить FAIL**

Run: `./mvnw -pl archive-fs -am -Dtest=ArchiveSchemaTest -Dsurefire.failIfNoSpecifiedTests=false test`
Expected: FAIL из-за отсутствующей миграции/таблиц.

- [ ] **Step 3: Добавить DDL и модель**

```sql
CREATE TABLE media (
    id UUID PRIMARY KEY,
    archive_id UUID NOT NULL,
    type VARCHAR(32) NOT NULL,
    length BIGINT NOT NULL,
    checksum VARCHAR(64) NOT NULL,
    original_source_type VARCHAR(255),
    original_source_path TEXT,
    original_id VARCHAR(255),
    body_text TEXT,
    storage_mode VARCHAR(16) NOT NULL,
    bucket_id UUID,
    created_at TIMESTAMP NOT NULL,
    search_text TEXT,
    embedding BYTEA,
    CONSTRAINT fk_media_bucket FOREIGN KEY (bucket_id) REFERENCES bucket(id)
);
```

В миграции сначала создать `bucket`, затем `media`, обе location с составными PK, `maintenance_log` и индексы из спецификации. Использовать `LocalDateTime` в entity и `@Enumerated(EnumType.STRING)`. `LocationId` содержит `UUID objectId` и `String storageName`, реализует `Serializable`, `equals`, `hashCode` через Lombok `@EqualsAndHashCode`.

- [ ] **Step 4: Запустить schema test и подтвердить PASS**

Run: `./mvnw -pl archive-fs -am -Dtest=ArchiveSchemaTest -Dsurefire.failIfNoSpecifiedTests=false test`
Expected: `BUILD SUCCESS`, Flyway применил `V1__archive_fs.sql`.

### Task 3: Файловый IO и выбор Storage

**Files:**
- Modify: `archive-fs/src/main/java/context/archive/service/io/FilePathStrategy.java`
- Create: `archive-fs/src/main/java/context/archive/service/io/Checksums.java`
- Modify: `archive-fs/src/main/java/context/archive/service/io/StorageService.java`
- Create: `archive-fs/src/main/java/context/archive/service/io/StorageRegistry.java`
- Test: `archive-fs/src/test/java/context/archive/service/io/StorageServiceTest.java`
- Test: `archive-fs/src/test/java/context/archive/service/io/StorageRegistryTest.java`

**Interfaces:**
- Produces: `Checksums.sha256(byte[]): String`, `Checksums.matches(byte[], String): boolean`.
- Produces: `FilePathStrategy.entryName(UUID): String` как 32 lowercase hex-символа без расширения.
- Produces: `StorageService.write(UUID, byte[]): String`, `read(String): byte[]`, `replace(String, byte[])`, `delete(String)`, `size(String): long`, `remainingCapacity(): long`.
- Produces: `StorageRegistry.selectWriteStorages(UUID archiveId, int replicas, long bytes): List<StorageService>` и `storage(UUID, String): StorageService`.

- [ ] **Step 1: Написать failing IO tests**

```java
@Test
void writeIsReadableAndUsesRelativeUuidPath(@TempDir Path root) {
    StorageService service = new StorageService(new Storage("disk", root.toString(), 1024L), 2);
    UUID id = UUID.randomUUID();
    String path = service.write(id, CONTENT);
    assertThat(service.read(path)).isEqualTo(CONTENT);
    assertThat(root.resolve(path)).exists();
    assertThat(Checksums.sha256(CONTENT)).hasSize(64);
}

@Test
void registrySelectsStorageWithMostRemainingCapacity() {
    assertThat(registry.selectWriteStorages(ARCHIVE_ID, 1, 100))
        .containsExactly(largerStorage);
}
```

Добавить тесты: `replace` через temp-файл, fallback при `AtomicMoveNotSupportedException`, запрет `../`, неизменный файл при ошибке записи, `max-size`, tie round-robin и mirror выбор двух разных Storage.

- [ ] **Step 2: Запустить IO tests и подтвердить FAIL**

Run: `./mvnw -pl archive-fs -am -Dtest='StorageServiceTest,StorageRegistryTest,FilePathStrategyTest' -Dsurefire.failIfNoSpecifiedTests=false test`
Expected: FAIL из-за отсутствующих методов.

- [ ] **Step 3: Реализовать IO**

```java
public static String sha256(byte[] bytes) {
    try {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    } catch (NoSuchAlgorithmException e) {
        throw new IllegalStateException("SHA-256 is unavailable", e);
    }
}
```

`write` и `replace` создают родительские директории и `.tmp-<random>` рядом с целью, пишут через `Files.write`, перемещают с `ATOMIC_MOVE` и fallback без него. `resolve` нормализует путь и проверяет `startsWith(root)`. `remainingCapacity` возвращает минимум OS usable space и `max-size - managedBytes`; без `max-size` используется OS space. Реестр сортирует по убыванию capacity и использует `AtomicInteger` для равенства.

- [ ] **Step 4: Запустить IO tests и подтвердить PASS**

Run: `./mvnw -pl archive-fs -am -Dtest='StorageServiceTest,StorageRegistryTest,FilePathStrategyTest' -Dsurefire.failIfNoSpecifiedTests=false test`
Expected: `BUILD SUCCESS`.

### Task 4: Inline и отдельные Media

**Files:**
- Create: `archive-fs/src/main/java/context/archive/service/MediaMapper.java`
- Create: `archive-fs/src/main/java/context/archive/service/ArchiveLockManager.java`
- Modify: `archive-fs/src/main/java/context/archive/service/FSMediaServiceImpl.java`
- Create: `archive-fs/src/main/java/context/archive/service/ReplicaManager.java`
- Test: `archive-fs/src/test/java/context/archive/service/FSMediaServiceImplTest.java`

**Interfaces:**
- Consumes: Tasks 1–3.
- Produces: `ArchiveLockManager.withArchiveLock(UUID, Supplier<T>): T`.
- Produces: `ReplicaManager.writeFile(UUID, MediaEntity, byte[]): List<MediaLocationEntity>`, `readLocations(...)`, `markCorrupt(...)`.

- [ ] **Step 1: Написать failing Media tests**

```java
@Test
void storesSmallTextInline() {
    Media media = Media.builder().type(MediaType.PLAIN_TEXT).build();
    service.saveContent(ARCHIVE_ID, media, "привет".getBytes(UTF_8));
    assertThat(service.getContent(media.getId())).isEqualTo("привет".getBytes(UTF_8));
    assertThat(mediaRepository.findById(media.getId())).get()
        .extracting(MediaEntity::getStorageMode).isEqualTo(StorageMode.INLINE);
}

@Test
void rejectsSameUuidWithDifferentContent() {
    service.saveContent(ARCHIVE_ID, media, CONTENT);
    assertThatIllegalArgumentException()
        .isThrownBy(() -> service.saveContent(ARCHIVE_ID, media, OTHER_CONTENT));
}
```

Добавить: invalid UTF-8, большой `.bin`, idempotent retry, `findById`, `updateMetadata`, отсутствующий Archive, одна успешная mirror-реплика и отказ всех реплик. ZIP-only тесты в этой задаче не включаются.

- [ ] **Step 2: Запустить Media tests и подтвердить FAIL**

Run: `./mvnw -pl archive-fs -am -Dtest=FSMediaServiceImplTest -Dsurefire.failIfNoSpecifiedTests=false test`
Expected: FAIL в `saveContent`.

- [ ] **Step 3: Реализовать inline/file сценарии**

```java
if (existing.getChecksum().equals(media.getChecksum())) {
    return;
}
throw new IllegalArgumentException("Media content is immutable: " + media.getId());
```

`FSMediaServiceImpl.saveContent` выполняется в archive lock и `@Transactional`; сначала заполняет metadata, затем inline или `ReplicaManager.writeFile`, затем `mediaRepository.save`. `ReplicaManager` фиксирует каждую попытку, продолжает после IOException и возвращает успех только при `available >= 1`. `getContent` использует `body_text` или round-robin location, проверяет checksum и пробует остальные реплики.

- [ ] **Step 4: Запустить Media tests и подтвердить PASS**

Run: `./mvnw -pl archive-fs -am -Dtest=FSMediaServiceImplTest -Dsurefire.failIfNoSpecifiedTests=false test`
Expected: `BUILD SUCCESS` для inline/file scenarios.

### Task 5: Активные ZIP и Bucket API

**Files:**
- Create: `archive-fs/src/main/java/context/archive/service/bucket/ActiveBucketManager.java`
- Create: `archive-fs/src/main/java/context/archive/service/bucket/ActiveBucket.java`
- Modify: `archive-fs/src/main/java/context/archive/service/FSMediaServiceImpl.java`
- Modify: `archive-fs/src/main/java/context/archive/service/FSBucketNOIterator.java`
- Modify: `archive-fs/src/main/java/context/archive/service/FSArchiveServiceImpl.java`
- Delete: `archive-fs/src/main/java/context/archive/service/FSChannelOutput.java`
- Test: `archive-fs/src/test/java/context/archive/service/bucket/ActiveBucketManagerTest.java`
- Test: `archive-fs/src/test/java/context/archive/service/FSArchiveServiceImplTest.java`
- Modify: `archive-fs/src/test/java/context/archive/service/FSMediaServiceImplTest.java`

**Interfaces:**
- Produces: `ActiveBucketManager.append(UUID, MediaEntity, byte[]): BucketEntity`, `closeBucket(UUID): void`, `closeForArchive(UUID): void`, `closeAll(): void`.
- Produces: `BucketEntity` с `SEALED` после лимита/чтения и корректными `mediaCount/size`.

- [ ] **Step 1: Написать failing ZIP tests**

```java
@Test
void closesActiveZipBeforeReadAndPreservesNaturalOrder() {
    service.saveContent(ARCHIVE_ID, first, FIRST_BYTES);
    service.saveContent(ARCHIVE_ID, second, SECOND_BYTES);
    Bucket bucket = service.getMediaChannel(first).orElseThrow();
    assertThat(service.getContent(first.getId())).isEqualTo(FIRST_BYTES);
    assertThat(bucketRepository.findById(bucket.getId())).get()
        .extracting(BucketEntity::getState).isEqualTo(BucketState.SEALED);
    assertThat(service.mediaIteratorInNaturalOrder(bucket)).toIterable()
        .extracting(pair -> pair.getFirst().getId())
        .containsExactly(first.getId(), second.getId());
}
```

Добавить size/count limit, средний текст в ZIP, `bucketIterator`, `getBucketMetadata`, mirror ZIP с одной деградированной репликой.

- [ ] **Step 2: Запустить ZIP tests и подтвердить FAIL**

Run: `./mvnw -pl archive-fs -am -Dtest='ActiveBucketManagerTest,FSArchiveServiceImplTest,FSMediaServiceImplTest' -Dsurefire.failIfNoSpecifiedTests=false test`
Expected: FAIL в ZIP branch.

- [ ] **Step 3: Реализовать bucket lifecycle**

`ActiveBucket` хранит `BucketEntity`, `createdAt/lastWriteAt` и map `storageName -> ZipArchiveOutputStream`. `append` использует `ZipArchiveEntry(FilePathStrategy.entryName(media.getId()))`, `putArchiveEntry`, `write`, `closeArchiveEntry`, `flush`. `closeBucket` закрывает все streams, обновляет состояние и locations; `closeForArchive` вызывается read/rewrite/rebalance. Новый bucket создаётся только после проверки capacity и replica selection. Использовать Commons Compress напрямую, а закрытый iterator — `ArchiveFactory.ZIP`.

`FSArchiveServiceImpl` возвращает immutable copies конфигурации; bucket iterator материализует только metadata, не содержимое.

- [ ] **Step 4: Запустить ZIP tests и подтвердить PASS**

Run: `./mvnw -pl archive-fs -am -Dtest='ActiveBucketManagerTest,FSArchiveServiceImplTest,FSMediaServiceImplTest' -Dsurefire.failIfNoSpecifiedTests=false test`
Expected: `BUILD SUCCESS`.

### Task 6: Таймауты, shutdown и recovery

**Files:**
- Modify: `archive-fs/src/main/java/context/archive/service/bucket/ActiveBucketManager.java`
- Create: `archive-fs/src/main/java/context/archive/service/bucket/ZipRecoveryService.java`
- Test: `archive-fs/src/test/java/context/archive/service/bucket/ZipRecoveryServiceTest.java`
- Modify: `archive-fs/src/test/java/context/archive/service/bucket/ActiveBucketManagerTest.java`

**Interfaces:**
- Produces: `ActiveBucketManager.closeExpired()` для `@Scheduled`, `@PreDestroy closeAll()`.
- Produces: `ZipRecoveryService.recoverActiveBuckets(): void`, вызываемый при startup после готовности repositories.

- [ ] **Step 1: Написать failing time/recovery tests**

```java
final class MutableClock extends Clock {
    private Instant instant = Instant.parse("2026-01-01T00:00:00Z");
    void advanceBy(Duration duration) { instant = instant.plus(duration); }
    @Override public Instant instant() { return instant; }
    @Override public ZoneId getZone() { return ZoneOffset.UTC; }
    @Override public Clock withZone(ZoneId zone) {
        if (!ZoneOffset.UTC.equals(zone)) throw new IllegalArgumentException("UTC only");
        return this;
    }
}
```

`ActiveBucketManager` получает этот `Clock` через конструктор и использует `LocalDateTime.now(clock)`.

```java
@Test
void closesBucketAfterIdleAndMaximumLifetime() {
    manager.append(ARCHIVE_ID, media, CONTENT);
    clock.advanceBy(IDLE_TIMEOUT.plusSeconds(1));
    manager.closeExpired();
    assertThat(bucket.getState()).isEqualTo(BucketState.SEALED);

    BucketEntity second = manager.append(ARCHIVE_ID, other, CONTENT);
    clock.advanceBy(MAX_LIFETIME.plusSeconds(1));
    manager.closeExpired();
    assertThat(second.getState()).isEqualTo(BucketState.SEALED);
}

@Test
void recoversCompleteEntriesAndDropsTruncatedTail() {
    Path recovered = recovery.recover(archiveWithTruncatedLastEntry);
    assertThat(zipEntries(recovered)).containsExactly(COMPLETE_UUID);
}
```

- [ ] **Step 2: Запустить tests и подтвердить FAIL**

Run: `./mvnw -pl archive-fs -am -Dtest='ActiveBucketManagerTest,ZipRecoveryServiceTest' -Dsurefire.failIfNoSpecifiedTests=false test`
Expected: FAIL из-за отсутствия scheduling/recovery.

- [ ] **Step 3: Реализовать время и recovery**

Внедрить `java.time.Clock`; сравнивать `now >= lastWriteAt + idle` и `now >= createdAt + maxLifetime`. Добавить `@Scheduled(fixedDelayString = "${context.archive.fs.bucket-close-check-interval:1s}")` и `@EnableScheduling`.

Recovery читает `ZipArchiveInputStream` последовательно, копирует полностью прочитанные entries в temp `ZipArchiveOutputStream`, заменяет исходник через `ATOMIC_MOVE` или обычный fallback и помечает bucket `SEALED`. Повреждённую реплику без валидного источника помечает `CORRUPT`; отсутствие всех валидных реплик вызывает `IllegalStateException`.

- [ ] **Step 4: Запустить tests и подтвердить PASS**

Run: `./mvnw -pl archive-fs -am -Dtest='ActiveBucketManagerTest,ZipRecoveryServiceTest' -Dsurefire.failIfNoSpecifiedTests=false test`
Expected: `BUILD SUCCESS`.

### Task 7: Maintenance и журнал

**Files:**
- Create: `archive-fs/src/main/java/context/archive/service/maintenance/{InventoryOptions,MaintenanceReport,MaintenanceError}.java`
- Create: `archive-fs/src/main/java/context/archive/service/maintenance/ArchiveMaintenanceService.java`
- Create: `archive-fs/src/main/java/context/archive/service/maintenance/MaintenanceLogger.java`
- Test: `archive-fs/src/test/java/context/archive/service/maintenance/ArchiveMaintenanceServiceTest.java`

**Interfaces:**
- Produces: `MaintenanceReport inventory(UUID, InventoryOptions)`, `rewrite(UUID)`, `rebalance(UUID)`.
- `InventoryOptions` — record с boolean `openArchives`, `verifyContent`, `verifyChecksums`, `deleteOrphans`, `repairMissingReplicas`.

- [ ] **Step 1: Написать failing maintenance tests**

```java
@Test
void inventoryDeletesOnlyManagedOrphansAndLogsOperation() {
    Files.write(storageRoot.resolve(orphanUuid + ".bin"), ORPHAN);
    Files.write(storageRoot.resolve("notes.txt"), KEEP);
    MaintenanceReport report = maintenance.inventory(ARCHIVE_ID,
        new InventoryOptions(false, false, false, true, false));
    assertThat(report.deleted()).isEqualTo(1);
    assertThat(storageRoot.resolve("notes.txt")).exists();
    assertThat(logRepository.findAll()).singleElement()
        .extracting(MaintenanceLogEntity::getStatus).isEqualTo(MaintenanceStatus.SUCCEEDED);
}
```

Отдельные tests: ZIP entry orphan требует `openArchives + deleteOrphans`; checksum помечает `CORRUPT`; repair копирует исправную реплику; rewrite сохраняет bytes/path; rebalance затрагивает только full Storage, сохраняет две разные реплики; ошибки попадают в report/log.

- [ ] **Step 2: Запустить maintenance tests и подтвердить FAIL**

Run: `./mvnw -pl archive-fs -am -Dtest=ArchiveMaintenanceServiceTest -Dsurefire.failIfNoSpecifiedTests=false test`
Expected: compilation failure из-за отсутствующего maintenance API.

- [ ] **Step 3: Реализовать maintenance**

```java
public record InventoryOptions(
    boolean openArchives,
    boolean verifyContent,
    boolean verifyChecksums,
    boolean deleteOrphans,
    boolean repairMissingReplicas
) {}
```

`MaintenanceReport` — immutable class/record со счётчиками `scanned`, `updated`, `deleted`, `repaired`, `skipped` и `List<MaintenanceError>`. Каждая операция выполняется под archive lock; перед ZIP operations вызывается `closeForArchive`. `MaintenanceLogger` создаёт `RUNNING` и отдельной транзакцией завершает `SUCCEEDED/FAILED`.

Inventory различает managed UUID `.bin/.zip` и посторонние файлы. ZIP orphan entries удаляются пересборкой во временный файл с `ATOMIC_MOVE` и обычным fallback. Repair и rebalance сначала копируют и проверяют destination, затем меняют location; rewrite использует `StorageService.replace` с тем же fallback. Rebalance вычисляет actual `Files.size` и завершается на target ratio 0.8 или при отсутствии целей.

- [ ] **Step 4: Запустить maintenance tests и подтвердить PASS**

Run: `./mvnw -pl archive-fs -am -Dtest=ArchiveMaintenanceServiceTest -Dsurefire.failIfNoSpecifiedTests=false test`
Expected: `BUILD SUCCESS`.

### Task 8: Concurrency и сквозная проверка

**Files:**
- Create: `archive-fs/src/test/java/context/archive/service/ArchiveConcurrencyTest.java`
- Modify: `archive-fs/ARCHITECTURE.md`
- Verify: все production files предыдущих tasks.

**Interfaces:**
- Consumes: полный публичный API Tasks 1–7.

- [ ] **Step 1: Написать failing/stress integration test**

```java
@Test
void parallelSavesAndReadsPreserveEveryMedia() throws Exception {
    List<Media> media = IntStream.range(0, 100)
        .mapToObj(i -> Media.builder().id(UUID.randomUUID()).type(MediaType.IMAGE).build())
        .toList();
    try (ExecutorService executor = Executors.newFixedThreadPool(8)) {
        List<Future<?>> saves = media.stream()
            .map(item -> executor.submit(() -> service.saveContent(ARCHIVE_ID, item, content(item.getId()))))
            .toList();
        for (Future<?> save : saves) save.get(30, TimeUnit.SECONDS);
        for (Media item : media) {
            assertThat(service.getContent(item.getId())).isEqualTo(content(item.getId()));
        }
    }
}

private static byte[] content(UUID id) {
    return id.toString().getBytes(StandardCharsets.UTF_8);
}
```

Проверить итоговые `mediaCount`, отсутствие duplicate ZIP entries, checksums, mirror locations, параллельный `closeExpired`, `getContent`, rewrite и rebalance.

- [ ] **Step 2: Запустить concurrency test**

Run: `./mvnw -pl archive-fs -am -Dtest=ArchiveConcurrencyTest -Dsurefire.failIfNoSpecifiedTests=false test`
Expected: PASS; при race получить конкретный stack trace и исправить общую блокировку, не ослабляя assertions.

- [ ] **Step 3: Обновить документацию по фактическим API**

Сверить `archive-fs/ARCHITECTURE.md` с реализованными именами properties, сигнатурами, состояниями и maintenance reports. Исправить только расхождения с кодом; принятые решения не менять без нового согласования.

- [ ] **Step 4: Выполнить модульную проверку**

Run: `./mvnw -pl archive-fs -am test`
Expected: `BUILD SUCCESS`, все unit/integration/concurrency tests PASS.

- [ ] **Step 5: Выполнить полную проверку и очистку**

Run: `./mvnw test`
Expected: `BUILD SUCCESS` для всего реактора.

Run: `git status --short`
Expected: только исходные и запланированные изменения; удалить созданные проверками logs/temp files вне `target`, не трогать чужие файлы.
