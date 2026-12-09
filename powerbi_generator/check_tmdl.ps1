# Parses the TMDL semantic model with the Tabular library shipped with Power BI Desktop
# (same parser Desktop uses when opening a .pbip).
#   powershell -File check_tmdl.ps1 <definition folder> [<Power BI bin folder>]
param([string]$Definition, [string]$Bin = "E:\PowerBI\bin")

$ErrorActionPreference = "Stop"
# Preload the Tabular dependencies from the Power BI folder (no AssemblyResolve handler: PowerShell
# script-block handlers recurse into a StackOverflow).
$ser = $null
foreach ($n in @("Microsoft.PowerBI.Amo", "Microsoft.PowerBI.Tabular.Json", "Microsoft.PowerBI.Tabular")) {
    $p = Join-Path $Bin "$n.dll"
    if (Test-Path $p) {
        $asm = [Reflection.Assembly]::LoadFrom($p)
        $t = $asm.GetType("Microsoft.AnalysisServices.Tabular.TmdlSerializer")
        if ($t) { $ser = $t }
    }
}
if (-not $ser) { throw "TmdlSerializer not found" }
$m = $ser.GetMethods() | Where-Object { $_.Name -eq "DeserializeDatabaseFromFolder" -and $_.GetParameters().Count -eq 1 } | Select-Object -First 1
try {
    $db = $m.Invoke($null, @($Definition))
} catch {
    $ex = $_.Exception; while ($ex.InnerException) { $ex = $ex.InnerException }
    Write-Output ("TMDL ERROR: " + $ex.Message); exit 1
}
$model = $db.Model
Write-Output ("OK: {0} tables, {1} relationships, {2} measures" -f $model.Tables.Count, $model.Relationships.Count, ($model.Tables | ForEach-Object { $_.Measures.Count } | Measure-Object -Sum).Sum)
foreach ($t in $model.Tables) { foreach ($c in $t.Columns) { if ($c.SortByColumn) { Write-Output ("  sortBy {0}.{1} -> {2}" -f $t.Name, $c.Name, $c.SortByColumn.Name) } } }
