package ru.sberbank.bigdata.dffess.vspc.compat;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import ru.sberbank.bigdata.sl.rt.core.App;
import ru.sberbank.bigdata.sl.rt.metadata.domain.Column;
import ru.sberbank.bigdata.sl.rt.metadata.domain.HistType;
import ru.sberbank.bigdata.sl.rt.metadata.domain.Method;
import ru.sberbank.bigdata.sl.rt.metadata.domain.Partition;
import ru.sberbank.bigdata.sl.rt.metadata.domain.Unit;
import ru.sberbank.bigdata.sl.rt.publisher.MergeMode;
import ru.sberbank.bigdata.sl.rt.publisher.dto.SchemaName;
import ru.sberbank.bigdata.sl.rt.publisher.dto.TableInfoFactory;
import ru.sberbank.bigdata.sl.rt.publisher.dto.TablePairInfo;
import ru.sberbank.bigdata.sl.rt.publisher.validation.EntityInfo;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

import static org.apache.spark.sql.functions.*;
import static ru.sberbank.bigdata.dffess.vspc.compat.CompatSupport.fail;
import static ru.sberbank.bigdata.sl.rt.core.Constants.DELETED_FLAG;
import static ru.sberbank.bigdata.sl.rt.core.Constants.END_DT_FIELD_NAME;
import static ru.sberbank.bigdata.sl.rt.core.Constants.PLUS_INFINITY_DT;
import static ru.sberbank.bigdata.sl.rt.core.Constants.START_DT_FIELD_NAME;
import static ru.sberbank.bigdata.sl.rt.publisher.util.PublisherUtils.sectionBy;

// Что ESSA-поправкам нужно знать о публикуемой таблице. Описание строится и кладётся в реестр
// по имени таблицы: внутри публикации RT-FW наши вставки знают только имя таблицы и достают описание оттуда.
public final class CompatTables {

    // Историческая таблица (версии со start_dt/end_dt) или хаб (без дат версии).
    public enum Kind { PERIOD, HUB }

    // Загрузчик, которым ESSA грузила таблицу. Какой у какой таблицы — в constant/EssaLoaders.
    public enum EssaLoader {
        HUB_DIFF(Kind.HUB), HUB_SNP(Kind.HUB), HIST_DIFF(Kind.PERIOD), HIST_MIX(Kind.PERIOD), HIST_SNP(Kind.PERIOD);

        private final Kind kind;

        EssaLoader(Kind kind) {
            this.kind = kind;
        }
    }

    // Описание одной таблицы (с примером значений для исторической таблицы entity_hist).
    public static final class Table {
        private final String code;              // entity_hist
        private final String snpTable;          // usl_<продукт>_snp.entity_hist
        private final String tmpSchema;         // схема наших промежуточных таблиц: usl_<продукт>_stgtmp
        private final EssaLoader loader;        // HIST_SNP
        private final List<String> versionKey;  // ключ версии: [entity_sk, start_dt]
        private final String partitionColumn;   // колонка производной партиции (p1month); у непартиционированных null
        private final Partition partition;      // правило расчёта партиции RT-FW; у непартиционированных null
        private volatile String openPartition;  // партиция открытых версий, считается один раз при первом запросе
        private final String cacheTable;        // кэш закрытий HIST_SNP: usl_<продукт>_stg.loader_cache_<table>
        private final String cacheDraft;        // черновик кэша: usl_<продукт>_stgtmp.loader_cache_<table>
        private final Integer cutDays;          // глубина пересчёта инкремента (дней) для партиционированного хаба

        private Table(String code, String snpTable, String tmpSchema, EssaLoader loader,
                        List<String> versionKey, String partitionColumn, Partition partition, String cacheTable,
                        String cacheDraft, Integer cutDays) {
            this.code = code;
            this.snpTable = snpTable;
            this.tmpSchema = tmpSchema;
            this.loader = loader;
            this.versionKey = versionKey;
            this.partitionColumn = partitionColumn;
            this.partition = partition;
            this.cacheTable = cacheTable;
            this.cacheDraft = cacheDraft;
            this.cutDays = cutDays;
        }

        // Кэш закрытий загрузчика HIST_SNP и его черновик; у остальных загрузчиков null.
        public String cacheTable() { return cacheTable; }
        public String cacheDraft() { return cacheDraft; }

        public String code() { return code; }
        public String snpTable() { return snpTable; }

        // Полное имя таблицы в stgtmp по суффиксу:
        // tmpTable("_compat_open_snp") -> usl_<продукт>_stgtmp.<table>_compat_open_snp.
        public String tmpTable(String suffix) { return tmpSchema + "." + code + suffix; }
        public Kind kind() { return loader.kind; }
        public boolean isPeriod() { return loader.kind == Kind.PERIOD; }
        public boolean isHistSnp() { return loader == EssaLoader.HIST_SNP; }
        public boolean isHubSnp() { return loader == EssaLoader.HUB_SNP; }
        public boolean isPartitioned() { return partitionColumn != null; }

        // Ключ версии: у исторической таблицы — ключ сущности + start_dt, у хаба — просто ключ.
        public List<String> versionKey() { return versionKey; }

        // Ключ сущности: у исторической таблицы — ключ версии без start_dt ([entity_sk]), у хаба — весь PK.
        public List<String> entityKey() {
            if (!isPeriod()) {
                return versionKey;
            }
            List<String> key = new ArrayList<>(versionKey);
            key.remove(START_DT_FIELD_NAME);
            return key;
        }

        // Колонка производной партиции (например, p1month).
        public String partitionColumn() {
            requirePartitioned();
            return partitionColumn;
        }

        // Исходная колонка даты/времени, по которой строится производная партиция.
        public String partitionOriginColumn() {
            requirePartitioned();
            return partition.getOriginColumnCode();
        }

        // Глубина пересчёта инкремента (дней) для партиционированного хаба.
        public int cutDays() {
            if (cutDays == null) {
                throw fail(code + ": глубина инкремента cutDays задаётся только для партиционированных хабов");
            }
            return cutDays;
        }

        // Партиция открытых версий исторической таблицы (end_dt = 9999-12-31): "999912".
        public String openPartition() {
            requirePeriod();
            String value = openPartition;
            if (value == null) {
                value = partitionOf(PLUS_INFINITY_DT);
                openPartition = value;
            }
            return value;
        }

        // В какую партицию RT-FW положит строку с данной датой, например: "2026-10-15" -> "202610".
        public String partitionOf(String dateIso) {
            requirePartitioned();
            Dataset<Row> row = SparkSession.active().range(1)
                .select(lit(dateIso).cast(DataTypes.DateType).as(partition.getOriginColumnCode()));
            return sectionBy(row, Collections.singletonMap(partitionColumn, partition)).first().getAs(partitionColumn);
        }

        // В ESSA таблицы с загрузчиком HistMix на INIT получали ctl_validfrom из start_dt.
        public boolean initVfFromStart() { return loader == EssaLoader.HIST_MIX; }

        private void requirePeriod() {
            if (!isPeriod()) {
                throw fail(code + ": партиция открытых версий есть только у исторических таблиц");
            }
        }

        private void requirePartitioned() {
            if (!isPartitioned()) {
                throw fail(code + ": таблица не партиционирована");
            }
        }
    }

    private static final Map<String, Table> BY_CODE = new ConcurrentHashMap<>();

    private CompatTables() {
    }

    // Строит описание таблицы набора mask и кладёт его в реестр (без глубины инкремента).
    public static Table register(App app, String mask, EssaLoader loader) {
        return register(app, mask, loader, null);
    }

    // Строит описание таблицы набора mask и кладёт его в реестр. loader — загрузчик ESSA для этой таблицы
    // (из EssaLoaders); cutDays — глубина инкремента (дней) для партиционированного хаба, иначе null.
    // Проверяет здесь по JSON-мете только структурный контракт, на который опирается слой compat/ (тип истории,
    // PK, партиции, deleted_flag у HUB_SNP, тип origin у партиционированного хаба): в Hive большей части этого нет,
    // а совпадение типов меты с реальной Hive-схемой snp всё равно контролирует сам RT-FW. Бизнес-колонки и их
    // Spark-типы сверяет PublishPreconditions.alignTypes уже по Hive-схеме snp.
    public static Table register(App app, String mask, EssaLoader loader, Integer cutDays) {
        // 1. Таблица набора в meta и сверка с загрузчиком ESSA.
        TablePairInfo pair = TablePairInfo.fromConsumerList(app.ctx().metadata2().getConsumers(mask));
        ru.sberbank.bigdata.sl.rt.metadata.domain.Table meta = pair.getSnpTable();
        String code = meta.getTableCode();
        if (loader == null) {
            throw fail(mask + " (" + code + "): загрузчик ESSA для таблицы не объявлен — ESSA-поправки не применимы");
        }
        Kind kind = meta.getHistoryType() == HistType.PERIOD
            ? Kind.PERIOD
            : meta.getHistoryType() == HistType.NONE ? Kind.HUB : null;
        if (kind != loader.kind) {
            throw fail(code + ": тип истории в meta " + meta.getHistoryType() + ", а загрузчик ESSA " + loader);
        }

        // 2. Имена таблиц и схем — тем же способом, что у публикатора RT-FW.
        MergeMode mode = loader == EssaLoader.HUB_SNP ? MergeMode.WITH_REWRITE_FULL_SLICE : MergeMode.WITH_REWRITE;
        EntityInfo ei = new EntityInfo(app.ctx().getLogEnv(), mode, meta);
        TableInfoFactory tif = new TableInfoFactory(ei);
        String snpTable = tif.createTableInfo(pair.getSnpSchema()).getQualifiedTableName();
        String tmpSchema = tif.createTableInfo(SchemaName.STGTMP).getDatabaseName();

        // 3. Колонки и все партиции из meta.getColumns(), включая непроизводные Method.NONE (instance_code, p_wo),
        //    которых нет в EntityInfo.getDerivedPartitioningFields().
        Map<String, Column> columnsByLower = new HashMap<>();
        Map<String, Partition> partitions = new LinkedHashMap<>();
        for (Column c : meta.getColumns()) {
            if (c.getColumnCode() != null) {
                columnsByLower.put(c.getColumnCode().toLowerCase(Locale.ROOT), c);
                if (c.getPartition() != null) {
                    partitions.put(c.getColumnCode(), c.getPartition());
                }
            }
        }
        if (loader == EssaLoader.HUB_SNP) {
            checkHubSnpDeletedFlag(code, columnsByLower);
        }

        // 4. Партиции, даты истории и глубина инкремента (одна из 3 проверенных раскладок).
        Map.Entry<String, Partition> part = validatePartition(code, kind, ei, columnsByLower, partitions, cutDays);
        String partitionColumn = part == null ? null : part.getKey();
        Partition partition = part == null ? null : part.getValue();

        // 5. Первичный ключ и ключ сущности (у PERIOD в PK не может быть один только start_dt — иначе
        //    onePerKey и LoaderCache схлопнули бы всю таблицу в одну строку).
        List<String> pk = ei.getPkFields();
        if (pk == null || pk.isEmpty()) {
            throw fail(code + ": пустой первичный ключ в meta — ESSA-поправки не применимы");
        }
        if (kind == Kind.PERIOD && pk.stream().allMatch(START_DT_FIELD_NAME::equals)) {
            throw fail(code + ": пустой ключ сущности (PK " + pk + ") — ESSA-поправки не применимы");
        }

        // 6. Кэш закрытий (только для HIST_SNP) и регистрация в реестре.
        String cacheTable = null;
        String cacheDraft = null;
        if (loader == EssaLoader.HIST_SNP) {
            String cacheName = "loader_cache_" + code;
            cacheTable = tif.createTableInfo(SchemaName.STG).getDatabaseName() + "." + cacheName;
            cacheDraft = tif.createTableInfo(SchemaName.STGTMP).getDatabaseName() + "." + cacheName;
        }
        Table t = new Table(code, snpTable, tmpSchema, loader,
            Collections.unmodifiableList(new ArrayList<>(pk)), partitionColumn, partition, cacheTable, cacheDraft,
            cutDays);
        BY_CODE.put(code, t);
        return t;
    }

    private static void checkHubSnpDeletedFlag(String code, Map<String, Column> columnsByLower) {
        Column deletedCol = columnsByLower.get(DELETED_FLAG);
        if (deletedCol == null) {
            throw fail(code + ": для HUB_SNP в meta отсутствует колонка " + DELETED_FLAG
                + " (физическое удаление не поддерживается)");
        }
        if (!"BOOLEAN".equals(columnType(deletedCol))) {
            throw fail(code + ": для HUB_SNP колонка " + DELETED_FLAG + " в meta имеет тип '"
                + deletedCol.getDataType() + "', ожидается BOOLEAN");
        }
    }

    // Проверяет, что таблица попадает ровно в 1 из 3 проверенных раскладок по части партиций и связанных с ними
    // дат/настроек (start_dt/end_dt у PERIOD, порождающая дата и cutDays у хаба), и возвращает единственную
    // партицию (или null для плоского хаба):
    // 1) историческая (PERIOD): cutDays == null, start_dt/end_dt, 1 партиция BUSINESS_HISTORY MONTH (1) по end_dt;
    // 2) плоский хаб (0 партиций): cutDays == null;
    // 3) партиционированный хаб: 1 партиция BUSINESS_HISTORY MONTH (1) по DATE/TIMESTAMP (имя != origin), cutDays >= 0.
    private static Map.Entry<String, Partition> validatePartition(String code, Kind kind, EntityInfo ei,
            Map<String, Column> columnsByLower, Map<String, Partition> partitions, Integer cutDays) {
        if (kind == Kind.HUB && partitions.isEmpty()) {
            if (cutDays != null) {
                throw fail(code + ": cutDays=" + cutDays + " задан для хаба без партиций");
            }
            return null;
        }
        Map.Entry<String, Partition> single = partitions.size() == 1 ? partitions.entrySet().iterator().next() : null;
        Partition p = single == null ? null : single.getValue();
        boolean monthly = p != null && p.getMethod() == Method.BUSINESS_HISTORY
            && p.getUnit() == Unit.MONTH && Integer.valueOf(1).equals(p.getSize());

        if (kind == Kind.PERIOD) {
            if (cutDays != null) {
                throw fail(code + ": cutDays задаётся только для партиционированных хабов, получено " + cutDays);
            }
            if (!START_DT_FIELD_NAME.equals(ei.getStartDtField()) || !END_DT_FIELD_NAME.equals(ei.getEndDtField())) {
                throw fail(code + ": даты истории " + ei.getStartDtField() + "/" + ei.getEndDtField()
                    + " — ESSA-поправки проверены только на start_dt/end_dt");
            }
            if (!monthly || !END_DT_FIELD_NAME.equals(p.getOriginColumnCode())) {
                throw fail(code + ": партиции " + partitions.keySet()
                    + " — ESSA-поправки проверены только на 1 партиции MONTH (size=1) по end_dt");
            }
            return single;
        }

        // Партиционированный хаб.
        String origin = p == null ? null : p.getOriginColumnCode();
        String originType = origin == null ? "" : columnType(columnsByLower.get(origin.toLowerCase(Locale.ROOT)));
        if (!monthly || origin == null || (!"DATE".equals(originType) && !"TIMESTAMP".equals(originType))) {
            throw fail(code + ": партиции " + partitions.keySet()
                + " — ESSA-поправки для хаба проверены только на 1 партиции BUSINESS_HISTORY MONTH (size=1) "
                + "по DATE/TIMESTAMP");
        }
        if (single.getKey().equalsIgnoreCase(origin)) {
            throw fail(code + ": колонка партиции " + single.getKey() + " не может совпадать с порождающей колонкой " +
                origin);
        }
        if (cutDays == null || cutDays < 0) {
            throw fail(code + ": для партиционированного хаба требуется глубина инкремента cutDays >= 0, получено "
                + cutDays);
        }
        return single;
    }

    private static String columnType(Column c) {
        return c == null || c.getDataType() == null ? "" : c.getDataType().trim().toUpperCase(Locale.ROOT);
    }

    // Описание, которое положил publishChecked. Нет — таблицу публикуют в обход publishChecked, поправки ESSA
    // не применятся, поэтому отказ.
    public static Table byCode(String code) {
        Table t = BY_CODE.get(code);
        if (t == null) {
            throw fail(code + ": публикация не через publishChecked, модель таблицы не зарегистрирована");
        }
        return t;
    }
}
