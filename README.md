# vspc_idl

Состав: 8 целевых таблиц (`snp` + `diff` = 16: 4 `HUB_DIFF`, 2 `HIST_DIFF`, 1 `HIST_MIX`, 1 `HIST_SNP`),
промежуточная `stg.chg_div_h` и кэш закрытий `stg.loader_cache_div_type`.

## Код (`src/main/java/.../vspc`)

- `MainClass` — вход: создаёт трансформации и задаёт зависимости, порядок запуска решает RT-FW.
- `transformations/` — расчёт 8 целевых таблиц и `ChgDivHTransformation`; целевые получают ключи ССК (`addSk`) и
  публикуют через `publishChecked`.
- `common/` — общий код трансформаций (`BaseTransformation`, `LoadDate`); `constant/` — имена колонок, таблиц и загрузчиков (`EssaLoaders`).
- `compat/` — слой совместимости с ESSA (единый со всеми мигрированными витринами).

## Слой совместимости (`common/` + `compat/`)

RT-FW считает изменения по своим правилам. У его публикатора нет точек расширения, поэтому в проекте лежит теневая
копия `ProcessingStage` с тремя вставками `COMPAT`; они оборачивают штатные калькуляторы RT-FW. Общий слой `common/`
и `compat/` одинаков на всех мигрированных витринах и закрывает:

- неизменившаяся строка `PERIOD` не даёт новой версии — `PeriodRewriteCompatCalculator`;
- `start_dt` нового и вернувшегося ключа как в ESSA (`1900-01-01` или день после последнего закрытия) — `PeriodRewriteCompatCalculator`, `LoaderCache`;
- закрытие пропавших из источника ключей `HIST_SNP` (`end_dt = LoadDate - 1`) — `BaseTransformation`, `PeriodRewriteCompatCalculator.closedMissing`;
- логическое удаление пропавших ключей `HUB_SNP` (`MergeMode.WITH_REWRITE_FULL_SLICE`, `deleted_flag = false` на входе, обработка пустого входа, `deleted_flag = true` на откатной вставке `(U, D)` в `diff`) — `BaseTransformation`, `HubCompatCalculator`;
- зона перезаписи `PERIOD` (открытые версии, текущий и прошлый месяц) и отсечка глубины инкремента `cutDays` для партиционированных хабов с сохранением нетронутой части пограничного месяца — `PeriodRewriteCompatCalculator`, `HubCompatCalculator`, `MergeCompatCalculator`;
- дубликаты в снимке и во входе сводятся к одной строке на ключ — `CompatSupport.onePerKey`;
- будущие закрытые версии `PERIOD` затираются, закрытые соседки открытых ключей сохраняются — `MergeCompatCalculator`;
- приведение типов по ANSI, выравнивание регистра имён колонок и отказ при несовместимости — `PublishPreconditions.alignTypes`;
- `ctl_validfrom` как в ESSA (`start_dt` на INIT для `HIST_MIX`, старый `ctl_validfrom` на `(U, U)` хабов) — `CompatHooks.enrichInit`, `HubCompatCalculator`;
- проверка версий RT-FW, теневого `ProcessingStage` и параметров CTL на старте — `StartupSelfCheck`.

## Принятые отличия от 3.0

- **Смена открытой версии со `start_dt >= D-1`** (повторный INCR за день, INIT+INCR в один день): ESSA молча снимала промежуточную версию и писала `(R, I) + (U, D)`; RT-FW пишет `(R, U) + (U, U)` (при том же PK) или `(R, D) + (U, I)` (при `start_dt > D-1`). Снимок совпадает.
- **Унаследованные дубли (близнецы) в снимке 3.0:** остаётся одна строка на ключ — с максимальным `ctl_loading`, при равенстве по минимальному хэшу всей строки (`CompatSupport.onePerKey`); лишние дубли молча не переносятся.
- **Полностью пустой вход не-SNP таблиц** (`HUB_DIFF`, `HIST_DIFF`, `HIST_MIX`): RT-FW выходит до расчёта, поэтому унаследованные дубли и будущие партиции очистятся на первой непустой загрузке. Для `HIST_SNP` и `HUB_SNP` пустой срез обрабатывается 1-в-1 с 3.0.
- **Строки с `NULL` в ключе версии** отбрасываются до публикации (требование RT-FW).
- **Воскрешение ключа в `HUB_SNP`** (было `deleted_flag = true`, вернулся с `false`): в ESSA на откатной строке `(U, U)` в `diff` по ошибке ставилось `false`; в 4.0 сохраняется старое `true` из `snp` (`snp` и `(R, U)` совпадают 1-в-1).
- **Пошаговая публикация и повтор с тем же `ctl_loading`:** каждая таблица публикуется в своём шаге (`snp` → `diff`, без общего мувера в конце), холостых пар `(R, U) + (U, U)` у `PERIOD` нет, а при повторе с тем же `ctl_loading` с изменениями партиция `(ctl_loading, ctl_do)` в `diff` перезаписывается целиком, а не дописывается.

## Ресурсы (`src/main/resources`)

- `meta/` — `metadata_usl_vspc_idl_v021_t01_fw_3.16.1.json`: заполнены `lineage` и `archiveProviderEntities`, исправлено имя базы источника.
- `hdfs/rtfw/` — `StartLauncher.sh` стартует `RtfwLauncher` вместо `MainClass` напрямую.
- `ctl/` — `ctl_wait4replica_usl_vspc_idl_v021_fw_3.16.1.yaml`: потоки `USL_VSPC_IDL` (INCR) и `USL_VSPC_IDL_INIT`; параметры ESSA убраны.
- остальное (`sql`, `usl`, `s2t`, `docs`, `devops`) — без изменений против 3.0.
