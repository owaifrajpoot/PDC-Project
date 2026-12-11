# Windows lab PCs: run on PC1.   powershell -ExecutionPolicy Bypass -File cluster\run_coordinator.ps1 -Nodes 3
param([int]$Nodes = 3, [string]$Data = "data\order_products__prior.csv", [int]$Port = 5555,
      [double]$Support = 0.001, [double]$Conf = 0.20, [int]$Chunks = 32)
Set-Location (Split-Path $PSScriptRoot -Parent)
New-Item -ItemType Directory -Force results\runs, ckpt | Out-Null
$stamp = Get-Date -Format "yyyyMMdd_HHmmss"
.\bin\marketscale_coord.exe --input $Data --support $Support --conf $Conf --port $Port --chunks $Chunks `
  --min-workers $Nodes --max-workers $Nodes --hb-timeout 3.0 --out "results\runs\${stamp}_dist" `
  --stats "results\runs\${stamp}_stats.json" --events "results\runs\${stamp}_events.csv" --checkpoint ckpt
