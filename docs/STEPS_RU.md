# Пошаговый запуск NewsLens на 3 ноутбуках (для команды)

Роли:
| Ноутбук | Имя в кластере | Кто |
|---|---|---|
| Windows, 16 ГБ RAM (через WSL2) | `nl-master` | мастер: NameNode, Spark Master, запуск `make …` и приложения |
| ноутбук 2 | `nl-worker1` | воркер |
| ноутбук 3 | `nl-worker2` | воркер |

Делайте шаги **по порядку** и сидите все трое рядом. Шаги 1–6 выполняются один раз.

---

## Шаг 1. Подготовить систему (каждый на своём ноутбуке)

**Windows (мастер):** выполнить всё из [`WINDOWS_WSL.md`](WINDOWS_WSL.md), разделы 1–5.
Дальше **все команды вводятся в окне Ubuntu**, не в PowerShell.

**Mac:**
```bash
xcode-select --install                       # git, make (если ещё нет)
/bin/bash -c "$(curl -fsSL https://raw.githubusercontent.com/Homebrew/install/HEAD/install.sh)"
brew install --cask temurin@11
/usr/libexec/java_home -v 11                 # должен показать путь
```
**Linux:** `sudo apt install -y openjdk-11-jdk-headless git curl perl make netcat-openbsd`

## Шаг 2. Скачать проект (каждый)
```bash
cd ~
git clone https://github.com/kenesovnurbaj-sudo/big-data.git
cd big-data
```

## Шаг 3. Общая сеть
1. Раздача интернета с телефона → подключить все 3 ноутбука.
2. Узнать IP каждого:
   * Windows: в Ubuntu `hostname -I` (должен совпадать с `ipconfig` в PowerShell)
   * Mac: `ipconfig getifaddr en0`
3. С каждого ноутбука пинговать два других: `ping -c 3 <IP>` — ответы должны приходить.
   Нет ответа → выключить файрвол на Mac / проверить правила на Windows (WINDOWS_WSL.md §3).

## Шаг 4. Заполнить `cluster/cluster.env` (один человек, потом всем)
```bash
cp cluster/cluster.env.example cluster/cluster.env
nano cluster/cluster.env
```
Вписать `MASTER_IP` (Windows), `WORKER1_IP`, `WORKER2_IP`. Остальное не трогать.
Затем закоммитить, чтобы у всех был одинаковый файл:
```bash
git add cluster/cluster.env && git commit -m "Cluster IPs" && git push
```
Остальные: `git pull`.

## Шаг 5. Установка (каждый, со своим именем)
```bash
./cluster/setup_node.sh nl-master      # Windows / Ubuntu
./cluster/setup_node.sh nl-worker1     # ноутбук 2
./cluster/setup_node.sh nl-worker2     # ноутбук 3
```
Попросит пароль (sudo), 10–20 минут. Потом:
```bash
echo 'source /opt/newslens/env.sh' >> ~/.bashrc    # Mac: ~/.zshrc
source /opt/newslens/env.sh
ping -c 2 nl-master && ping -c 2 nl-worker1 && ping -c 2 nl-worker2
```

## Шаг 6. Отформатировать HDFS (ТОЛЬКО мастер, ОДИН раз)
```bash
./cluster/format_hdfs.sh
```

## Шаг 7. Запустить кластер (каждый раз)
Сначала мастер, потом воркеры:
```bash
./cluster/start_node.sh
```
Mac: чтобы не уснул — `caffeinate -dimsu &`. Windows: сон «Никогда» при зарядке.

## Шаг 8. Проверить (мастер)
```bash
make check     # в конце: failed: 0
make smoke     # задачи выполнены на nl-master, nl-worker1, nl-worker2
```
Браузер на Windows: http://localhost:9870 (Datanodes = 3), http://localhost:8080 (Workers = 3).

## Шаг 9. Пайплайн (мастер)
```bash
make pipeline          # 10–20 минут
```
Результаты — в `results/` (JSON + графики в `results/figures/`).

## Шаг 10. Эксперимент масштабирования (мастер, заранее до защиты)
```bash
make benchmark-quick   # сначала короткий (~15 мин), чтобы убедиться, что всё работает
make benchmark         # полный (1–2 часа)
```

## Шаг 11. Приложение (мастер)
```bash
make app               # открыть http://localhost:8501
```

## Сохранить результаты в GitHub (мастер)
```bash
git add results/*.json results/benchmarks results/figures
git commit -m "Pipeline and benchmark results" && git push
```

## Конец работы (каждый)
```bash
./cluster/stop_node.sh
```

## В следующий раз
1. Та же раздача. Если IP поменялись → поправить `cluster/cluster.env`, push/pull, на каждом `sudo ./cluster/update_hosts.sh`.
2. `./cluster/start_node.sh` (мастер первым) → `make check`.

Ошибки и их решения: таблица «Troubleshooting» в [`CLUSTER_SETUP.md`](CLUSTER_SETUP.md).
