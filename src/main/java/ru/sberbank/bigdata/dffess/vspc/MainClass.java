package ru.sberbank.bigdata.dffess.vspc;

import org.apache.commons.lang3.exception.ExceptionUtils;
import ru.sberbank.bigdata.dffess.vspc.compat.guard.StartupSelfCheck;
import ru.sberbank.bigdata.dffess.vspc.transformations.AddrHTransformation;
import ru.sberbank.bigdata.dffess.vspc.transformations.AddrTransformation;
import ru.sberbank.bigdata.dffess.vspc.transformations.ChgDivHTransformation;
import ru.sberbank.bigdata.dffess.vspc.transformations.DivDivRelationTransformation;
import ru.sberbank.bigdata.dffess.vspc.transformations.DivHTransformation;
import ru.sberbank.bigdata.dffess.vspc.transformations.DivTransformation;
import ru.sberbank.bigdata.dffess.vspc.transformations.DivTypeTransformation;
import ru.sberbank.bigdata.dffess.vspc.transformations.TerrDivTypeTransformation;
import ru.sberbank.bigdata.dffess.vspc.transformations.TimeZoneTransformation;
import ru.sberbank.bigdata.sl.rt.core.App;
import ru.sberbank.bigdata.sl.rt.core.Transformation;
import ru.sberbank.bigdata.sl.rt.core.exceptions.AppException;
import ru.sberbank.bigdata.sl.rt.logger.core.LogMessage;
import ru.sberbank.bigdata.sl.rt.util.RtfwLogger;

import static ru.sberbank.bigdata.sl.rt.core.CoreLogMessageBuilder.CORE_021;
import static ru.sberbank.bigdata.sl.rt.core.CoreLogMessageBuilder.CORE_002;
import static ru.sberbank.bigdata.sl.rt.util.Constants.RTFW_SPAWNED_APP_CODE_ENV;

public class MainClass {

    public static void main(String... args) {
        try {
            // под RtfwLauncher (StartLauncher.sh) терминальное приложение — лаунчер
            App app = App.create("main", args)
                .terminator(System.getenv(RTFW_SPAWNED_APP_CODE_ENV) == null)
                .autoSparkSession(true).build();
            StartupSelfCheck.verifyOrDie(app);
            // как ESSA: новые партиции регистрировать без обхода файлов всех партиций при recoverPartitions - так быстрее при большом числе партиций, пишущихся за многие ctl_loading-и.
            app.getSparkSession().conf().set("spark.sql.hive.gatherFastStats", "false");

            // --- Preload (1 stg-трансформация) ---
            Transformation chgdivh = new ChgDivHTransformation(app);

            // --- Target (8 публикуемых трансформаций) ---
            Transformation addrh = new AddrHTransformation(app);
            Transformation addr = new AddrTransformation(app);
            Transformation divdivrelation = new DivDivRelationTransformation(app);
            Transformation divh = new DivHTransformation(app);
            Transformation div = new DivTransformation(app);
            Transformation divtype = new DivTypeTransformation(app);
            Transformation terrdivtype = new TerrDivTypeTransformation(app);
            Transformation timezone = new TimeZoneTransformation(app);

            // --- Минимальный DAG (транзитивное сокращение по уровням сверху вниз) ---
            // Как проверять глазами в IDE:
            // 1. Уровень 0 (3 корня без addPredecessors: chgdivh, terrdivtype, timezone) стартует сразу —
            //    они не читают stg.* и не ссылаются на чужие локальные init-ключи.
            // 2. Каждый предок внутри addPredecessors(...) объявлен в этом блоке строго ВЫШЕ (визуально доказывает
            //    отсутствие циклов) либо относится к уровню 0.
            // 3. В каждой строке — только реальные входы файла (readTable stg.* и чужие init-сущности из addSk);
            //    опущенные транзитивные входы подписаны цепочкой из имён переменных. У таблиц *_h нет своего *_sk
            //    (ключи в ССК создаёт их хаб), поэтому дочерние таблицы ждут хаб, а не *_h.
            // Уровень 1 (1 target)
            addr.addPredecessors(chgdivh);

            // Уровень 2 (2 target)
            // chgdivh транз. через addr -> chgdivh
            addrh.addPredecessors(addr);
            // chgdivh транз. через addr -> chgdivh
            div.addPredecessors(addr, timezone);

            // Уровень 3 (3 target)
            divdivrelation.addPredecessors(div);
            // chgdivh и addr транз. через div -> addr -> chgdivh
            divh.addPredecessors(div);
            divtype.addPredecessors(div, terrdivtype);

            // Регистрация всех 9 трансформаций (1 preload + 8 target)
            Transformation[] all = {
                chgdivh,
                addrh, addr, divdivrelation, divh, div, divtype, terrdivtype, timezone
            };
            for (Transformation t : all) {
                app.addTransformation(t);
            }

            app.run();

        } catch (StartupSelfCheck.SetupCrash e) {
            LogMessage logMessage = CORE_002(ExceptionUtils.getStackTrace(e));
            RtfwLogger.log(logMessage);
        } catch (Exception e) {
            LogMessage logMessage = CORE_021(ExceptionUtils.getStackTrace(e));
            RtfwLogger.log(logMessage);
            throw new AppException(logMessage);
        }
    }
}