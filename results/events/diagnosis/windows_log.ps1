param($out)
$ErrorActionPreference='SilentlyContinue'
"time,cores_outside_wsl,cpu_speed_pct,cpu_util_pct,temp_k,top" | Out-File $out -Encoding ascii
$prev=@{}; $w=[Diagnostics.Stopwatch]::StartNew(); $t0=$w.Elapsed.TotalSeconds
$end=(Get-Date).AddMinutes(150)
while((Get-Date) -lt $end -and -not (Test-Path "$out.stop")){
  $c=(Get-Counter '\Processor Information(_Total)\% Processor Performance','\Processor Information(_Total)\% Processor Utility','\Thermal Zone Information(\_TZ.THRM)\Temperature' -SampleInterval 4).CounterSamples
  $cur=@{}; $use=@{}; $sum=0
  foreach($p in Get-Process){ if($p.ProcessName -like 'vmmem*' -or $p.Id -eq 0 -or $null -eq $p.CPU){continue}; $cur[$p.Id]=$p.CPU; if($prev.ContainsKey($p.Id)){ $d=$p.CPU-$prev[$p.Id]; if($d -gt 0){$sum+=$d; $use[$p.ProcessName]+=$d} } }
  $t=$w.Elapsed.TotalSeconds; $dt=$t-$t0; $t0=$t
  if($prev.Count){ $top=($use.GetEnumerator()|Sort-Object Value -Descending|Select-Object -First 2|ForEach-Object{"$($_.Key) $([math]::Round($_.Value/$dt,2))"}) -join '; '
   "{0},{1:N2},{2:N0},{3:N0},{4:N0},{5}" -f [DateTimeOffset]::Now.ToUnixTimeSeconds(),($sum/$dt),$c[0].CookedValue,$c[1].CookedValue,$c[2].CookedValue,$top | Out-File $out -Append -Encoding ascii }
  $prev=$cur }
