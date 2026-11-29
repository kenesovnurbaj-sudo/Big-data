# Windows 10 laptop as a cluster node (our master): Ubuntu VM in VirtualBox

On Windows 10, WSL2 sits behind NAT, so the other laptops cannot connect to it.
Instead, run Ubuntu in a VirtualBox VM with a **bridged** network adapter: the VM
gets its own IP on the phone hotspot and behaves like a normal Linux laptop.

Plan ~45 minutes (most of it is downloading).

## 1. Download
* VirtualBox for Windows hosts: https://www.virtualbox.org/wiki/Downloads → install with default options
  (it will briefly disconnect the network while installing the network driver — that is normal).
* Ubuntu 24.04 LTS **Desktop** ISO: https://ubuntu.com/download/desktop (~6 GB)
  (Server ISO also works and is lighter, but Desktop is easier the first time.)

If WSL or Hyper-V is enabled on this laptop and VirtualBox is very slow or refuses to start the VM,
turn Hyper-V off (PowerShell as Administrator), then reboot:
```powershell
bcdedit /set hypervisorlaunchtype off
```
(`bcdedit /set hypervisorlaunchtype auto` turns it back on later.)

## 2. Create the VM
VirtualBox → **New**:
| Setting | Value |
|---|---|
| Name | `nl-worker` |
| ISO image | the Ubuntu ISO; tick **Skip Unattended Installation** off (unattended is fine) |
| Base memory | **10240 MB** (10 GB of the 16 GB) |
| Processors | **6** if Task Manager → Performance → CPU shows ≥ 8 logical processors, otherwise **4** (the master runs the driver next to a 4-core executor) |
| Hard disk | **40 GB**, dynamically allocated |

Before starting it: **Settings → Network → Adapter 1**
* Attached to: **Bridged Adapter**
* Name: the laptop's **Wi-Fi** adapter (e.g. "Intel(R) Wi-Fi 6 AX201")
* Advanced → Promiscuous Mode: **Allow All**

Start the VM and install Ubuntu (normal installation, any username/password).

## 3. Check the network inside the VM
Connect the Windows laptop to the phone hotspot first, then in the VM open **Terminal**:
```bash
hostname -I          # an IP from the hotspot range, e.g. 172.20.10.5 — NOT 10.0.2.15
ping -c 3 <IP of the master Mac>
```
* `10.0.2.15` means the adapter is still NAT → step 2, set Bridged Adapter, restart the VM.
* No ping reply → on the Mac turn the firewall off (System Settings → Network → Firewall).

This VM IP is the one that goes into `cluster/cluster.env` (not the Windows IP).

## 4. Packages and the project (inside the VM)
```bash
sudo apt update
sudo apt install -y openjdk-11-jdk-headless git curl perl make zip unzip netcat-openbsd
git clone https://github.com/kenesovnurbaj-sudo/big-data.git
cd big-data
```
Optional but convenient: Devices → Insert Guest Additions CD → run it, reboot (better screen + shared clipboard).

## 5. Continue with the common steps
`docs/STEPS_RU.md` from step 3, with this VM as `nl-master`. Web UIs open in Firefox inside the VM
(http://nl-master:9870, http://nl-master:8080) or from the other laptops.

## Daily use
* Start VirtualBox → start the VM → connect Windows to the hotspot → in the VM: `hostname -I`
  (if the IP changed: update `cluster/cluster.env`, push, everybody `git pull` + `sudo ./cluster/update_hosts.sh`).
* Windows power settings: sleep **Never** while plugged in; keep the laptop on the charger.
* Do not close the VM window with "Power off" while the cluster runs; stop with `./cluster/stop_node.sh` first.

## If the hotspot refuses the bridged VM
Some phones give only one IP per Wi-Fi MAC address. Symptoms: `hostname -I` shows no hotspot IP.
Fixes, in order: (1) use a different phone as hotspot (iPhone and most Android work), (2) a cheap
Wi-Fi router, (3) an Ethernet cable from the Windows laptop to the router, bridged to the Ethernet adapter.
