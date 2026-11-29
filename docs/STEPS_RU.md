# Пошаговый запуск NewsLens на 3 ноутбуках (для команды)

Роли:
| Кто | Ноутбук | Имя в кластере | Что на нём работает |
|---|---|---|---|
| **Улагат** | Windows 10, 16 ГБ → Ubuntu в VirtualBox ([WINDOWS10_VM.md](WINDOWS10_VM.md)) | `nl-master` | **мастер**: NameNode, Spark Master + Worker, запуск `make …` и приложения |
| **Нурбай** | Mac, 8 ГБ | `nl-worker1` | воркер: DataNode + Spark Worker |
| **Дулат** | Windows 11 → Ubuntu в WSL2 ([WINDOWS_WSL.md](WINDOWS_WSL.md)) | `nl-worker2` | воркер: DataNode + Spark Worker |

Мастер — ноутбук с 16 ГБ, потому что на нём одновременно работают служебные процессы,
исполнитель Spark и драйвер (вместе ~8 ГБ). Воркерам хватает 8 ГБ.

Делайте шаги **по порядку** и сидите все трое рядом. Шаги 1–6 выполняются один раз.

---

## Шаг 1. Подготовить систему (каждый на своём ноутбуке)

**Улагат (мастер, Windows 10):** всё из [`WINDOWS10_VM.md`](WINDOWS10_VM.md), разделы 1–4
(Ubuntu в VirtualBox, 10 ГБ памяти, сеть «Сетевой мост»). Дальше **все команды вводятся
в терминале Ubuntu внутри виртуальной машины**.

**Нурбай (Mac):**
```bash
brew install --cask temurin@11
/usr/libexec/java_home -v 11                 # должен показать путь
```
Файрвол: Системные настройки → Сеть → Файрвол → **Выкл.**
(к воркеру тоже подключаются: мастер и другие воркеры передают ему данные).

**Дулат (Windows 11):** всё из [`WINDOWS_WSL.md`](WINDOWS_WSL.md), разделы 1–5
(Ubuntu в WSL2 с режимом `mirrored`). Все команды — в окне Ubuntu.

## Шаг 2. Скачать проект (каждый)
```bash
cd ~
git clone https://github.com/kenesovnurbaj-sudo/Big-data.git big-data
cd big-data
```

## Шаг 3. Общая сеть
1. Раздача интернета с телефона → подключить все 3 ноутбука.
2. Узнать IP каждого:
   * Улагат: в Ubuntu **внутри VM** `hostname -I` — это IP виртуальной машины, его и вписываем
     (не IP самой Windows; адрес `10.0.2.15` значит, что не включён «Сетевой мост»)
   * Нурбай: `ipconfig getifaddr en0`
   * Дулат: в Ubuntu `hostname -I` — должен совпадать с `ipconfig` в PowerShell
3. С каждого ноутбука пинговать два других: `ping -c 3 <IP>` — ответы должны приходить.

## Шаг 4. Заполнить `cluster/cluster.env` (Улагат, потом всем)
```bash
cp cluster/cluster.env.example cluster/cluster.env
nano cluster/cluster.env
```
Вписать:
```
MASTER_IP=<IP виртуальной машины Улагата>
WORKER1_IP=<IP Mac Нурбая>
WORKER2_IP=<IP Дулата>
```
Остальное не трогать (значения памяти уже подобраны под 8 ГБ воркеры).
Сохранить в nano: `Ctrl+O`, Enter, `Ctrl+X`. Затем отправить в GitHub, чтобы у всех был одинаковый файл:
```bash
git add cluster/cluster.env && git commit -m "Cluster IPs" && git push
```
Нурбай и Дулат: `git pull`.

## Шаг 5. Установка (каждый, со своим именем)
```bash
./cluster/setup_node.sh nl-master      # Улагат (VM)
./cluster/setup_node.sh nl-worker1     # Нурбай (Mac)
./cluster/setup_node.sh nl-worker2     # Дулат (WSL2)
```
Попросит пароль (sudo), 10–20 минут. Потом:
```bash
echo 'source /opt/newslens/env.sh' >> ~/.bashrc    # Нурбай (Mac): ~/.zshrc
source /opt/newslens/env.sh
ping -c 2 nl-master && ping -c 2 nl-worker1 && ping -c 2 nl-worker2
```

## Шаг 6. Отформатировать HDFS (ТОЛЬКО Улагат, ОДИН раз)
```bash
./cluster/format_hdfs.sh
```

## Шаг 7. Запустить кластер (каждый раз)
Сначала Улагат, потом Нурбай и Дулат:
```bash
./cluster/start_node.sh
```
Нурбай: чтобы Mac не уснул — `caffeinate -dimsu &`. Улагат и Дулат: сон «Никогда» при зарядке, VM/WSL не закрывать.

## Шаг 8. Проверить (Улагат)
```bash
make check     # в конце: failed: 0
make smoke     # задачи выполнены на nl-master, nl-worker1, nl-worker2
```
Браузер (Firefox внутри VM, или на любом ноутбуке): http://nl-master:9870 (Datanodes = 3),
http://nl-master:8080 (Workers = 3).

## Шаг 9. Пайплайн (Улагат)
```bash
make pipeline          # 10–20 минут
```
Результаты — в `results/` (JSON + графики в `results/figures/`).

## Шаг 10. Эксперимент масштабирования (Улагат, заранее до защиты)
```bash
make benchmark-quick   # сначала короткий (~15 мин), чтобы убедиться, что всё работает
make benchmark         # полный (1–2 часа)
```

## Шаг 11. Приложение (Улагат)
```bash
make app               # открыть http://nl-master:8501 (с любого из трёх ноутбуков)
```

## Сохранить результаты в GitHub (Улагат)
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
2. `./cluster/start_node.sh` (Улагат первым) → `make check`.

Ошибки и их решения: таблица «Troubleshooting» в [`CLUSTER_SETUP.md`](CLUSTER_SETUP.md).
