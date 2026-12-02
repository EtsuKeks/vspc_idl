package ru.sberbank.bigdata.dffess.vspc.compat.hub;

import org.apache.spark.sql.*;
import ru.sberbank.bigdata.dffess.vspc.common.LoadDate;
import ru.sberbank.bigdata.dffess.vspc.compat.CompatTables;
import ru.sberbank.bigdata.sl.rt.logger.core.LogMessage;
import ru.sberbank.bigdata.sl.rt.logger.core.LogType;
import ru.sberbank.bigdata.sl.rt.publisher.dto.SnapshotChanges;
import ru.sberbank.bigdata.sl.rt.publisher.strategy.process.changes.ChangesCalculator;
import ru.sberbank.bigdata.sl.rt.util.RtfwLogger;

import java.sql.Date;
import java.time.LocalDate;
import java.util.*;

import static org.apache.spark.sql.functions.*;
import static ru.sberbank.bigdata.dffess.vspc.compat.CompatSupport.*;
import static ru.sberbank.bigdata.sl.rt.core.Constants.*;
import static ru.sberbank.bigdata.sl.rt.publisher.util.PublisherUtils.*;

// Обёртка над NonHistoricalChangesCalculator RT-FW для HUB_DIFF и HUB_SNP (с партициями и без).
// Сводит дубли снимка к одной строке на ключ, ограничивает зону партиционированного хаба глубиной инкремента,
// защищает старые партиции от перезаписи в renameHdfsDir и выравнивает ctl_validfrom / deleted_flag в diff с ESSA.
public final class HubCompatCalculator implements ChangesCalculator {

    private static final String OLD_VF = "_compat_old_vf";

    private final ChangesCalculator delegate;
    private final CompatTables.Table table;
    private Map<String, String> zone;
    private LocalDate cutOffDate;

    public HubCompatCalculator(ChangesCalculator delegate, CompatTables.Table table) {
        this.delegate = delegate;
        this.table = table;
    }

    @Override
    public Map<String, String> getMinBusinessDateUpdateFilters() {
        if (!table.isPartitioned()) {
            return delegate.getMinBusinessDateUpdateFilters();
        }
        if (zone == null) {
            cutOffDate = LoadDate.localDate().minusDays(table.cutDays());
            String value = table.partitionOf(cutOffDate.toString());
            zone = Collections.singletonMap(table.partitionColumn(), value);
            RtfwLogger.log(new LogMessage("", LogType.TECH_INFO,
                table.code() + ": зона перезаписи " + table.partitionColumn() + " >= " + value
                + " (отсечка " + table.partitionOriginColumn() + " >= " + cutOffDate + ")"));
        }
        return zone;
    }

    @Override
    public Column getMinBusinessDateUpdateFilter() {
        if (!table.isPartitioned()) {
            return delegate.getMinBusinessDateUpdateFilter();
        }
        String pCol = table.partitionColumn();
        return col(pCol).geq(lit(getMinBusinessDateUpdateFilters().get(pCol)));
    }

    @Override
    public SnapshotChanges calculate(Dataset<Row> incr, Dataset<Row> snpAll, List<Map<String, String>> specs) {
        Dataset<Row> rawMod = snpAll;
        Dataset<Row> inc = incr;
        if (table.isPartitioned()) {
            // Считаем дату отсечки инкремента от LoadDate. Для партиционированного хаба отсекаем и снимок
            // (modifiableSnp), и вход (inc): в RT-FW renameHdfsDir стирает целевую партицию целиком, поэтому строка
            // входа старше cutOffDate уничтожила бы историческую партицию или дала дубль с immutableSnp.
            getMinBusinessDateUpdateFilters();
            Column cutOffLit = lit(Date.valueOf(cutOffDate));
            rawMod = snpAll.filter(col(table.partitionOriginColumn()).geq(cutOffLit));
            inc = incr.filter(col(table.partitionOriginColumn()).geq(cutOffLit));
        }
        // Приземляем очищенный снимок один раз: делегат RT-FW, undoValidFrom и merge читают его повторно.
        Dataset<Row> snp = writeWorkTable(table.tmpTable(MOD_SNP),
            onePerKey(rawMod, table.entityKey(), Collections.emptyList(), desc(CTL_LOADING)));

        SnapshotChanges out = delegate.calculate(inc, snp, specs);
        Dataset<Row> inserts = out.getInserts();
        if (table.isHubSnp()) {
            // В ESSA DataLoaderHubSnp на откатной вставке (U, D) ставил deleted_flag = true.
            // В новый snp пойдёт только прямая строка (R, I) — merge отбрасывает все U, так что правка
            // действует только на diff, как и должна.
            Column ud = col(CTL_DO).equalTo(lit(CTL_DO_UNDO))
                .and(col(CTL_ACTION).equalTo(lit(CTL_ACTION_DELETE)));
            inserts = inserts.withColumn(DELETED_FLAG, when(ud, lit(true)).otherwise(col(DELETED_FLAG)));
        }
        return new SnapshotChanges(inserts, undoValidFrom(out.getUpdates(), snp), out.getDeletes());
    }

    // При пустом входе на INCR для HUB_SNP формирует логические удаления (deleted_flag = true) всех активных
    // (deleted_flag = false) строк изменяемой части снимка, чтобы обойти ранний выход RT-FW на пустом входе.
    public static Dataset<Row> logicalDeletesForEmptySlice(CompatTables.Table table) {
        Dataset<Row> snp = SparkSession.active().table(table.snpTable());
        if (table.isPartitioned()) {
            LocalDate cutOff = LoadDate.localDate().minusDays(table.cutDays());
            String cutPart = table.partitionOf(cutOff.toString());
            snp = snp.filter(col(table.partitionColumn()).geq(lit(cutPart))
                .and(col(table.partitionOriginColumn()).geq(lit(Date.valueOf(cutOff)))));
        }
        Dataset<Row> modSnp = onePerKey(snp.filter(not(nullKey(table.entityKey()))),
            table.entityKey(), Collections.emptyList(), desc(CTL_LOADING));
        Dataset<Row> deletes = modSnp
            .filter(col(DELETED_FLAG).equalTo(lit(false)))
            .withColumn(DELETED_FLAG, lit(true))
            .drop(CTL_LOADING, CTL_VALIDFROM);
        return table.isPartitioned() ? deletes.drop(table.partitionColumn()) : deletes;
    }

    // RT-FW ставит ctl_validfrom = now() всем строкам diff. В ESSA (U, U) — старая версия из snp со своим
    // ctl_validfrom: возвращаем его из snp.
    private Dataset<Row> undoValidFrom(Dataset<Row> stamped, Dataset<Row> snp) {
        Column uu = col(CTL_DO).equalTo(lit(CTL_DO_UNDO)).and(col(CTL_ACTION).equalTo(lit(CTL_ACTION_UPDATE)));
        Column[] sel = Arrays.stream(stamped.columns())
            .map(c -> CTL_VALIDFROM.equals(c) ? col(OLD_VF).as(CTL_VALIDFROM) : col(c)).toArray(Column[]::new);
        Dataset<Row> undoFixed = stamped.filter(uu)
            .join(snp.select(cols(table.versionKey(), col(CTL_VALIDFROM).as(OLD_VF))),
                scalaSeq(table.versionKey()), "left")
            .select(sel);
        return stamped.filter(not(uu)).unionByName(undoFixed);
    }
}
