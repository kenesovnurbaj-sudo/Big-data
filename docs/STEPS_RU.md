# Пошаговый запуск NewsLens на 3 ноутбуках (для команды)

Роли:
| Ноутбук | Имя в кластере | Кто |
|---|---|---|
| Нурбай — Mac | `nl-master` | мастер: NameNode, Spark Master, запуск `make …` и приложения |
| Улагат — Windows 10, 16 ГБ (Ubuntu в VirtualBox, [WINDOWS10_VM.md](WINDOWS10_VM.md)) | `nl-worker1` | воркер |
| Дулат — Windows 11 (Ubuntu в WSL2, [WINDOWS_WSL.md](WINDOWS_WSL.md)) | `nl-worker2` | воркер |

Делайте шаги **по порядку** и сидите все трое рядом. Шаги 1–6 выполняются один раз.

---

## Шаг 1. Подготовить систему (каждый на своём ноутбуке)

**Дулат, Windows 11 (воркер):** выполнить всё из [`WINDOWS_WSL.md`](WINDOWS_WSL.md), разделы 1–5
(Ubuntu в WSL2 с режимом `mirrored`). Все команды — в окне Ubuntu.

**Улагат, Windows 10 (воркер):** выполнить всё из [`WINDOWS10_VM.md`](WINDOWS10_VM.md), разделы 1–4
(Ubuntu в VirtualBox, сетевой адаптер «Сетевой мост»). Дальше **все команды вводятся в терминале
Ubuntu внутри виртуальной машины**. 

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
   * Mac: `ipconfig getifaddr en0`
   * Дулат (Windows 11): в Ubuntu `hostname -I` — должен совпадать с `ipconfig` в PowerShell
   * Улагат (Windows 10): в Ubuntu **внутри VM** `hostname -I` — это IP виртуальной машины, его и вписываем
     (не IP самой Windows; адрес `10.0.2.15` значит, что не включён «Сетевой мост»)
3. С каждого ноутбука пинговать два других: `ping -c 3 <IP>` — ответы должны приходить.
   Нет ответа → на Mac выключить файрвол (Системные настройки → Сеть → Файрвол). **На мастере это
   обязательно**: воркеры подключаются к нему на порты 9000, 7077 и 7078–7110.

## Шаг 4. Заполнить `cluster/cluster.env` (один человек, потом всем)
```bash
cp cluster/cluster.env.example cluster/cluster.env
nano cluster/cluster.env
```
Вписать `MASTER_IP` (Mac), `WORKER1_IP` (VM на Windows), `WORKER2_IP`. Остальное не трогать.
Если на Mac-мастере только 8 ГБ памяти, поставить `DRIVER_MEMORY=2g`.
Затем закоммитить, чтобы у всех был одинаковый файл:
```bash
git add cluster/cluster.env && git commit -m "Cluster IPs" && git push
```
Остальные: `git pull`.

## Шаг 5. Установка (каждый, со своим именем)
```bash
./cluster/setup_node.sh nl-master      # Mac (мастер)
./cluster/setup_node.sh nl-worker1     # Улагат: Ubuntu VM на Windows 10
./cluster/setup_node.sh nl-worker2     # Дулат: Ubuntu WSL2 на Windows 11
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
Mac: чтобы не уснул — `caffeinate -dimsu &`. Windows: сон «Никогда» при зарядке, VM не выключать.

## Шаг 8. Проверить (мастер)
```bash
make check     # в конце: failed: 0
make smoke     # задачи выполнены на nl-master, nl-worker1, nl-worker2
```
Браузер на Mac: http://nl-master:9870 (Datanodes = 3), http://nl-master:8080 (Workers = 3).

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
make app               # открыть http://nl-master:8501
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
