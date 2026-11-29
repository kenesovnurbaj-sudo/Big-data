# Windows laptop as a cluster node (WSL2)

Hadoop/Spark scripts are Linux shell scripts, so on Windows the node runs inside
**WSL2 Ubuntu**. With *mirrored networking* WSL shares the Windows Wi-Fi IP, so the
other laptops reach it exactly like a Mac/Linux node. This works for the **master** too.

Requirements: **Windows 11 22H2 or newer** (mirrored mode). Check: `Win + R` → `winver`.
Windows 10 → see "Plan B" at the end.

## 1. Install WSL2 + Ubuntu (PowerShell as Administrator)
```powershell
wsl --install -d Ubuntu-24.04
```
Reboot if asked, open "Ubuntu" from the Start menu, create a Linux user/password.
Check the version is 2: `wsl -l -v` (VERSION column = 2).

## 2. Mirrored networking + memory for WSL
Create `C:\Users\<your-user>\.wslconfig` (Notepad, "All files", no .txt extension):
```ini
[wsl2]
networkingMode=mirrored
memory=12GB
processors=6
```
In Ubuntu create `/etc/wsl.conf` (so WSL does not overwrite our /etc/hosts):
```bash
sudo tee /etc/wsl.conf >/dev/null <<'EOF'
[network]
generateHosts = false
EOF
```
Restart WSL (PowerShell): `wsl --shutdown`, then open Ubuntu again.
Check: `hostname -I` in Ubuntu shows the **same IP** as `ipconfig` (Wi-Fi) in PowerShell.

## 3. Let the other laptops in (PowerShell as Administrator)
```powershell
Set-NetFirewallHyperVVMSetting -Name '{40E0AC32-46A5-438A-A0B2-2B479E8F2E90}' -DefaultInboundAction Allow
New-NetFirewallRule -DisplayName "NewsLens" -Direction Inbound -Protocol TCP `
  -LocalPort 7077-7110,8080-8081,8501,9000,9864-9870,18080 -Action Allow
```
When connecting to the phone hotspot, choose network type **Private**.

## 4. Linux packages (in Ubuntu)
```bash
sudo apt update
sudo apt install -y openjdk-11-jdk-headless git curl perl make zip unzip netcat-openbsd iputils-ping
```

## 5. Clone INSIDE the Linux filesystem (not /mnt/c)
```bash
cd ~
git clone https://github.com/kenesovnurbaj-sudo/big-data.git
cd big-data
```
Then continue with the common steps (`cluster/cluster.env`, `./cluster/setup_node.sh <alias>` …).

## 6. Daily use
* Open the "Ubuntu" app; all commands run there.
* Do not close WSL with `wsl --shutdown` while the cluster runs.
* Power plan: Settings → System → Power → Sleep **Never** while plugged in.
* Web UIs and Streamlit open in the normal Windows browser: http://localhost:8501, http://nl-master:8080
  (add the 3 aliases to `C:\Windows\System32\drivers\etc\hosts` too if you want the names to work in the Windows browser).

## Plan B — Windows 10 (no mirrored mode)
WSL on Windows 10 sits behind NAT, so other laptops cannot reach it. Use a VirtualBox VM instead:
Ubuntu 24.04 VM, 10 GB RAM, 6 CPUs, **Network → Attached to: Bridged Adapter (Wi-Fi)**.
The VM gets its own IP on the hotspot; use that IP in `cluster.env` and follow the Linux steps inside the VM.
