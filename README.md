# Relational DB R&D

Приватный исследовательский проект: проверить, даёт ли CPU-native адаптивная архитектура реляционного движка измеримые преимущества при одинаковых гарантиях корректности и durability. Не production. Отрицательный результат — полноценный результат.

## Текущий baseline

`kernel/` — самостоятельная C++20 библиотека и SQL CLI: типизированные таблицы, CRUD, SI/MVCC, WAL v5, group commit, checkpoint/recovery, вторичные и составные индексы, диапазоны, агрегаты, ORDER BY/LIMIT, двухтабличные INNER/LEFT JOIN. Пока единый поток WAL и общая блокировка состояния, данные и индексы в RAM, до 65 536 активных ключей. Это функциональный baseline, не доказательство превосходства над PostgreSQL.

Linux, CMake, GCC/Clang с C++20 и __int128:

```sh
cmake -S kernel -B build/kernel -DCMAKE_BUILD_TYPE=Release
cmake --build build/kernel -j
ctest --test-dir build/kernel --output-on-failure
python3 kernel/tests/crash_test.py build/kernel/rdb-cli
mkdir -p /tmp/rdb-baseline-demo
./build/kernel/rdb-cli /tmp/rdb-baseline-demo
```

В CLI — один запрос на строку. Пример:

```sql
CREATE TABLE demo (id BIGINT PRIMARY KEY, n INTEGER, label TEXT);
INSERT INTO demo VALUES (1, 42, 'first');
CREATE INDEX demo_n ON demo (n);
SELECT * FROM demo WHERE n >= 40 ORDER BY n, id LIMIT 10;
```

[Описание SQL, API, формата WAL и ограничений](kernel/README.md). Использовать новую тестовую директорию, формат v5 несовместим с v1–v4. SIGKILL не эквивалентен отключению питания.

## Исследовательские эксперименты

- [EXP-001 v1](experiments/exp001/) / [v2](experiments/exp001/v2/README.md) / [v3](experiments/exp001/v3/README.md) — CPU ownership, transports, open-loop.
- [EXP-002 v1](experiments/exp002/README.md) / [v2](experiments/exp002/v2/README.md) / [v3](experiments/exp002/v3/README.md) / [v4](experiments/exp002/v4/README.md) — full/undo/hybrid MVCC.
- [EXP-003](experiments/exp003/README.md) — concurrency control and publication frontier.
- [EXP-004 v1](experiments/exp004/README.md) / [v2](experiments/exp004/v2/README.md) / [v3](experiments/exp004/v3/README.md) — WAL, checkpoint, durable transactions.
- [Rust page prototype](storage-prototype/) — отдельный ранний эксперимент, не интегрирован в ядро.
- [План R&D](docs/research-plan.md), [первичные данные EXP-001](results/exp001-container/). CI-прогоны и их артефакты остаются в истории GitHub Actions; не все пилотные CSV сохранены в Git.

Исходные версии экспериментов сохраняются для воспроизводимости. CI проверяет корректность и публикует пилотные метрики. Абсолютные TPS на hosted runners не являются сравнительным бенчмарком.

## MVP

[Приватная доска Trello](https://trello.com/b/Pvpvf5Wq/relational-db-rd-mvp): MVP-01…30, критерии приёмки и отложенные задачи. Следующий исследовательский этап после консолидации — воспроизводимый сравнительный benchmark с PostgreSQL, одинаковые SQL-результаты, изоляция/durability и аппаратный бюджет. До подтверждения гипотез не выбирать окончательный storage/concurrency layout.
