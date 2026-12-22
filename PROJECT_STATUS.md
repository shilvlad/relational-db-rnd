# PROJECT_STATUS.md — Relational DB R&D

Срез: 22.12.2026 · main, исходный HEAD `f78a98341ea1b9c0e94ca72d0001bca8aae166ae` (до добавления документации).

## Цель
Проверить, даёт ли адаптивная CPU-native архитектура реляционного движка измеримые преимущества перед PostgreSQL при одинаковых гарантиях. Отрицательный результат допустим; это исследовательская система, не production.

## Текущий baseline
- C++20, типизированные таблицы, CRUD, SI/MVCC, WAL, group commit, checkpoint/recovery, индексы, диапазоны, агрегаты, top-N и двухтабличные JOIN.
- Последний merge [#45](https://github.com/shilvlad/relational-db-rnd/pull/45): оптимизация write path, async checkpoint, streaming SQL и простой PostgreSQL wire protocol.
- Открыт [PR #47](https://github.com/shilvlad/relational-db-rnd/pull/47), ветка mvp/extended-query, SHA 6d1ab7dbb1c399385410e356db835da0957dbc3b: extended protocol, prepared statements, atomic Sync. Не считать его изменения частью main до merge.
- Последние пилоты на SHA PR #47: [comparison](https://github.com/shilvlad/relational-db-rnd/actions/runs/50855356663), [crash](https://github.com/shilvlad/relational-db-rnd/actions/runs/50855356638), [sharded kernel](https://github.com/shilvlad/relational-db-rnd/actions/runs/50855356375), [concurrent](https://github.com/shilvlad/relational-db-rnd/actions/runs/50855356287) success. Это результаты PR, не доказательство полного прохождения всех проверок или superiority.
- Старые README описывают ранние поколения ядра, сверять действующие команды и ограничения с кодом.

## Следующий шаг
1. Проверить PR #47 целиком: точные SQL-результаты, протокол, атомарность Sync, ошибки и CI; затем решить вопрос merge.
2. После согласования — воспроизводимый сравнительный benchmark с PostgreSQL: отдельно чтение, запись, смешанные и конкурентные профили, одинаковые гарантии, throughput/p99/abort и accuracy.
3. По данным выделить реальные bottleneck и обновлять исследовательский план/критерии MVP; не фиксировать storage layout до подтверждения гипотез.
4. Не использовать ценные данные; durability при физическом отключении питания не подтверждена одним SIGKILL.

Источники: main, открытые PR и Actions. Новые бенчмарки в этой итерации не запускались.
