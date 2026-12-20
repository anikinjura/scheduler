# ТЗ-08. Раздельная приёмка

## Запуск (Linux, офлайн)

Это строгий прогон закреплённых копий. Он не включает loopback HTTPS, Node VM или живой Corteza. Для прямого теста текущей копии см. [руководство](IMPLEMENTATION_TEST_GUIDE.md); приёмку настоящего экземпляра смотрите [отдельно](CORTEZA_RECEIVER.md#настоящая-corteza-в-одноразовой-копии).

Нужны Python 3.10+ с зависимостями scheduler, Git, bubblewrap и libseccomp.
Используйте **две чистые изолированные локальные копии**, без рабочих конфигов:
старую на `f0fa3c08bbd969fddc37cae20be0b8d4a612c6d9` и новую на полном SHA.
Четыре исходных файла harness возьмите из опубликованной точки
`3a02100494317f5e6a3ec955f8c6d5db2f142de7`, например через локальный `git archive`.
`--harness` — папка этих четырёх оригинальных файлов. Кандидат использует
адаптеры из своего checkout и неизменный `run_lab.py`; обёртка передаёт ему
проверенную новую привязку, не меняя оригинальный режим.

```bash
PYTHON=/path/to/lab-venv/bin/python
CANDIDATE_SHA=$(git -C ./candidate rev-parse HEAD)
"$PYTHON" acceptance.py --harness ./frozen/tools/agent-lab \
  --baseline-repo ./baseline --candidate-repo ./candidate \
  --candidate-sha "$CANDIDATE_SHA" --out ./acceptance-001 \
  --test tools/agent-lab/sqlite/test_schema.py \
  --test tools/agent-lab/test_pipeline_contract.py \
  --test tools/agent-lab/test_pipeline_store.py \
  --test tools/agent-lab/test_delivery.py \
  --test tools/agent-lab/edge/test_edge_import.py \
  --test tools/agent-lab/kpi/test_kpi_lab.py \
  --test 'tools/agent-lab/test_receiver.py:ReceiverCase.test_partial_durable_restart_duplicate_conflict,ReceiverCase.test_concurrent_replay,ReceiverCase.test_scope_and_nonconforming,ReceiverCase.test_limits_and_duplicate_keys,ReceiverCase.test_offline_and_crash_recovery,ReceiverCase.test_uncertain_before_and_after_without_repost,ReceiverCase.test_projection_is_separate_and_ttl,ReceiverCase.test_preflight_refuses_nonlab_before_network' \
  --test tools/agent-lab/test_one_agent_db.py \
  --test tools/agent-lab/test_acceptance_synthetic.py
"$PYTHON" acceptance.py --verify ./acceptance-001
```

У `--out` родитель существует, а каталог запуска отсутствует. Он не должен
находиться в исходной копии. Для нового прогона укажите новый каталог. Runner
проверяет полный SHA и чистоту Git до и после, точно три преднамеренных
блокировки исходного Python guard, отсутствие фактического Git update, свой
синтетический конфиг и четыре сценария. В дочерних процессах запись вне
сценария заблокирована файловой изоляцией; сеть на уровне соединения/отправки
запрещена seccomp. Отдельная проба без Python audit hook вызывает штатный
sqlite3 для создания и изменения БД вне разрешённого каталога. Она также
открывает внутри **тот же файл** и независимо проверяет сохранённое значение.

`--test` добавляет исполняемые из закреплённого кандидата unittest-сценарии.
Для смешанного тестового файла можно явно выбрать несетевые тесты:
`--test 'tools/agent-lab/test_receiver.py:ReceiverCase.test_partial_durable_restart_duplicate_conflict,ReceiverCase.test_projection_is_separate_and_ttl'`.
Проверки localhost HTTPS и реальных сетевых хранилищ здесь не запускаются.
Результат включает только фактически выбранные тесты, для которых доказан
ненулевой объём. Синтетическая очередь не представляет боевую нагрузку.
Изменение SHA, неожиданные записи, пропавшие/удвоенные подтверждения или сбой
доказательства останавливают прогон; прежние артефакты не перезаписываются.

Коды: 0 — выбранный офлайн-прогон прошёл; 1 — нарушена проверка; 2 — не хватает
предпосылок для офлайн-прогона. Это **не** решение о Windows, Corteza или выпуске.
`acceptance.json` содержит раздельные результаты, `manifest.json` — проверяемый
инвентарь файлов и контрольные суммы. `--verify` проверяет целостность,
не повторяет прогона и не заверяет авторство. Не публикуйте рабочие журналы:
для отчёта достаточно обезличенного `acceptance.json`, счётчиков и замеров.

## Внешние ворота, не закрываемые runner

- **Windows:** отдельная учётка, отдельные синтетические D/O, профиль Edge отсутствует,
  PowerShell и Планировщик испытаны на реальной машине, в том числе пропущенный
  слот и старт после перезагрузки. Проверить права на SQLite, блокировку, рестарт
  с тем же идентификатором задачи/файлом; не использовать штатные задания.
- **Corteza:** согласовать точный HTTPS endpoint, namespace и отдельную учётку
  до любого запуска. Свежий/пропажа/восстановление/повтор/истечение/неизвестный
  источник/поздний сигнал/чужой объект, потеря квитанции и перезапуск. Раздельно
  зафиксировать SQLite commit, inbox, Telemetry и FINISH целевого workflow,
  затем независимо перечитать карточку состояния. HTTP 200 и локальный mock
  не подтверждают бизнес-эффект в Corteza.
- **Эксплуатация:** измеренный пик, офлайн-догон, дисковые сценарии, обновление
  и откат версии с неизменностью очереди, восстановление из выделенной копии.
  Численные эксплуатационные пределы определяются только отдельными замерами.
- **Стоп:** потеря принятой строки, повтор бизнес-эффекта, тихая ошибка регистрации,
  запись вне согласованного namespace/профиля, утечка или включённый KPI без
  авторитетного источника. Технический маршрут разрешён при явном отключении
  KPI. Боевой выпуск/установка на ПВЗ не входят в ТЗ.

[Зафиксированный объём офлайн-доказательства](acceptance-evidence/SCOPE.md) и [candidate SHA в результате](acceptance-evidence/acceptance.json): не подменяют прогон текущей копии.
