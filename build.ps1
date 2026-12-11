# Build MarketScale on Windows with MSYS2 / MinGW-w64 g++ (UCRT64 or MINGW64 shell on PATH).
#   powershell -ExecutionPolicy Bypass -File build.ps1
$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot
New-Item -ItemType Directory -Force bin | Out-Null
$f = "-O3","-std=c++17","-Wall"
& g++ @f -Wno-unknown-pragmas src/marketscale.cpp -o bin/marketscale_seq.exe
& g++ @f -fopenmp src/marketscale.cpp -o bin/marketscale_omp.exe
& g++ @f -fopenmp src/coordinator.cpp -o bin/marketscale_coord.exe -lws2_32
& g++ @f -fopenmp src/worker.cpp -o bin/marketscale_worker.exe -lws2_32
$proto = "..\CCP_Part1_233532_233586_233606\CS426_New_Project_Prototype\marketscale_seq.cpp"
if (Test-Path $proto) { & g++ -O3 -std=c++17 $proto -lpsapi -o bin/part1_prototype.exe }
Get-ChildItem bin
