param([switch]$RealSdks)
# VEX Complete Verification & Artifact Runner (Steps 0-5)
$ErrorActionPreference = "Stop"

Write-Host "=== [1/4] TLC Exhaustive Model Check (spec/Envelope.tla) ==="
Push-Location "$PSScriptRoot\..\spec"
java -XX:+UseParallelGC -cp "C:\Users\dell\.vscode\extensions\tlaplus.vscode-ide-2026.12.160234\tools\tla2tools.jar" tlc2.TLC -config Envelope.cfg -workers auto Envelope.tla
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
Pop-Location

Write-Host "=== [2/4] Linux Docker Race-Detector Gate (go test -v -race ./...) ==="
docker run --rm -v "${PSScriptRoot}\..\core:/src" -w /src python:3.11-alpine sh -c "apk add --no-cache go gcc musl-dev >/dev/null && go test -v -race ./..."
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

Write-Host "=== [3/4] SymPy/NumPy Lyapunov Stability Proof ==="
python "$PSScriptRoot\..\spec\swarm_stability.py"
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

Write-Host "=== [4/4] End-to-End Benchmarks & 5 Non-Damage Guarantees ==="
python "$PSScriptRoot\..\bench\wiretrap_compat_test.py"; if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
python "$PSScriptRoot\..\bench\swarm_storm_test.py"; if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
python "$PSScriptRoot\..\bench\partition_attestation_test.py"; if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
python "$PSScriptRoot\..\bench\k8s_non_damage_bench.py"; if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

if ($RealSdks) {
    Write-Host "=== [5/5] Real-SDK End-to-End Validation (openai-node, litellm, langgraph, mcp-ts-sdk) ==="
    python "$PSScriptRoot\..\bench\real_sdks\run_real_sdks.py"; if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
}

Write-Host "ALL VEX VERIFICATION GATES PASSED."
