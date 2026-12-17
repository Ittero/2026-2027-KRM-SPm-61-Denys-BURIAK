# Відтворення перевірок та експериментів

[Перший запуск](../README.md) · [Контракти сервісів](architecture.md)

Виконуйте команди цієї сторінки з каталогу `eksport`, як у додатках Б і Д. Під `python` мається на увазі Python 3.10 або новіший. У Windows можна використати `py -3 -X utf8`, у Linux — `python3`. Перевірки використовують `assert`, тому запускайте інтерпретатор без `-O`. Усі адреси сервісів локальні.

## Перерахунок за первинними даними

```sh
python check_results.py
python compare_wait.py
python verify_replica_evidence.py evidence
```

| Частина роботи | Первинні дані | Що відтворює програма |
|---|---|---|
| § 3.3.1 | [Файл із браузера](../eksport/evidence/browser_example/measurements.csv), [протокол](../eksport/evidence/replication/contract.json) | Порядок полів і значення за станціями, підсумки 300 діапазонів |
| § 3.3.2, табл. Д.6 | [18 повторів](../eksport/evidence/retry/retry.json) | Число замовлень після втрати першої відповіді за двох версій клієнта |
| Табл. 3.8, рис. 3.5 | [30 запусків](../eksport/evidence/scale_runs.csv) | Для 1 000 000 записів повне й порційне читання дали однакові 39 989 469 байтів. Медіани пікового RSS становили 300,63 та 20,59 МіБ |
| Табл. 3.11, рис. 3.8 | [Видача завдань](../eksport/evidence/dispatch_runs.csv) | Для 1, 4 та 8 клієнтів зіставлено парні запуски двох режимів. Час у черзі — лише частина повного часу |
| Табл. 3.12, рис. 3.9–3.11 | [18 серій](../eksport/evidence/replicas_trials.csv), [144 замовлення](../eksport/evidence/replicas_jobs.csv) | Медіани пропускної здатності для 1, 2 та 4 виконавців дорівнюють 11,85, 22,02 і 36,58 файла за секунду |
| Табл. 3.13, лістинг Б.2 | [Журнал спроб](../eksport/evidence/replicas_jobs.csv) | Три оцінки середньої абсолютної похибки для 42 спостережень, мс |

У [compare_wait.py](../eksport/compare_wait.py) використано серії з одним виконавцем. У кожному з шести блоків перше завдання відкинуто, оскільки в нього немає попередника. Для кожного контрольного блоку поправки обчислено за рештою п’яти. Останній рядок `MAE 1.223 0.217 0.226` відповідає базовій оцінці, спільній поправці та поправці за позицією. Оцінка спирається на відомий момент завершення попередньої спроби. За нею не можна визначити момент готовності файла під час реєстрації запиту.

## Окремі випробування

| Команда | Що перевіряється |
|---|---|
| `python verify.py` | Чотири діапазони за двох способів читання, зокрема порожня вибірка |
| `python check_failure.py` | Переривання запису з новим або вже наявним цільовим файлом |
| `python audit_contract.py` | 300 діапазонів у чотирьох режимах, 38 порожніх діапазонів і п’ять навмисних спотворень |
| `python test_source.py` | Відмінність порожньої вибірки від недоступного джерела |
| `python test_services.py` | Десять сценаріїв роботи API та відновлення після зупинки процесу |
| `python test_dispatch.py` | Сім перевірок черги, сповіщення та повторного призначення |
| `python test_publication.py --output publication_repeat.json` | Дві відмови до й після фіксації готовності файла |
| `python capture_example.py --output example_repeat` | Свіжий результат 2–7 через HTTP і журнал запиту |
| `python test_retry.py --out retry_repeat` | Три сценарії для двох версій клієнта по три повтори |

Для останньої команди потрібен Node.js. [retry_client.mjs](../eksport/retry_client.mjs) запускає сценарії з [початкової](../eksport/index_original.html) та [чинної](../eksport/index.html) сторінок. Тестова програма моделює форму й сховище вкладки та виконує фактичні HTTP-запити до двох локальних процесів. Після втрати відповіді й оновлення документа для діапазону 2–7 у початковій версії виникало два завдання, в оновленій — одне. Змінені межі 2–8 утворюють інше замовлення. Це тест логіки клієнта в Node.js.

## Повторні вимірювання

Запускайте серії послідовно. Застосовуйте нові імена вихідних файлів і каталогів. Показники часу та пам’яті залежать від комп’ютера, версій середовища та поточного навантаження. Для вимірювання пікового RSS використовуйте Linux або WSL.

```sh
python benchmark.py --output measurements_new.csv
python scale_export.py --output scale_repeat.csv
python measure_http.py --output http_repeat.csv
python measure_queue.py --output queue_repeat.csv
python compare_dispatch.py --output repeat
python measure_replicas.py --output repeat_replicas
python test_publication.py --output repeat_replicas/publication.json
python verify_replica_evidence.py repeat_replicas
```

Перший тест відтворює 60 локальних вимірювань, другий охоплює набори від 250 тисяч до мільйона записів. Скрипти `measure_http.py` і `measure_queue.py` дають відповідно 15 і 75 облікових рядків. У досліді `compare_dispatch.py` перевіряються 156 завантажень. У `measure_replicas.py` один, два та чотири процеси обробляють однакові серії по вісім замовлень. Для кожної конфігурації є шість облікових серій. Остання команда перевіряє також фактичне перекриття спроб. Якщо вузол не забезпечує заданої паралельності, цю обставину варто зафіксувати окремо.

## Рисунки й демонстрація

Щоб побудувати графіки з наявних даних, запустіть наступні команди в окремій копії комплекту. Побудова графіків оновлює PDF і PNG у вказаному каталозі. Потрібна Matplotlib, перевірено з версією 3.10.8.

```sh
python -m pip install matplotlib
python plot_queue.py queue_measurements.csv queue_repeat.pdf
python plot_comparisons.py evidence
python plot_replicas.py evidence
```

Збережені [знімки](../eksport/evidence/browser_example/) ілюструють звичайне замовлення в початковій версії. Для окремого знімання поточної версії з контрольованими паузами потрібні Playwright і Chromium.

```sh
python -m pip install playwright
python -m playwright install chromium
python capture_screens.py --output my_screens
```

Сценарій знімання призупиняє виконання між порціями, тому його час не використовується для оцінювання продуктивності. Початкові середовища окремих серій описано в [environment.txt](../eksport/environment.txt), [dispatch_environment.json](../eksport/evidence/dispatch_environment.json), [replicas_environment.json](../eksport/evidence/replicas_environment.json) і [retry.json](../eksport/evidence/retry/retry.json).
