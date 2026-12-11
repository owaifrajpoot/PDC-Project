# Windows lab PCs: run on every worker PC.
#   powershell -ExecutionPolicy Bypass -File cluster\run_worker.ps1 -Coord 192.168.1.101:5555 [-Persistent]
# Fault demo: in another window run   taskkill /F /IM marketscale_worker.exe
# (allow TCP port 5555 through Windows Firewall on PC1 first)
param([Parameter(Mandatory=$true)][string]$Coord, [string]$Data = "data\order_products__prior.csv",
      [int]$Threads = 4, [switch]$Persistent)
Set-Location (Split-Path $PSScriptRoot -Parent)
$args2 = @("--coord", $Coord, "--input", $Data, "--threads", $Threads, "--name", $env:COMPUTERNAME)
if ($Persistent) { $args2 += "--persistent" }
.\bin\marketscale_worker.exe @args2
