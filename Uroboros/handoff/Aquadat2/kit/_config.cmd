@rem ===== Edit these before running (used by every step) =====
@rem PLANT   : plant_id   (1=BK, 2=MS)
@rem STTYPE  : stationtype_code of the old Data call (RWS / TPS / CDS ...)
@rem DAY     : yyyyMMdd  (empty = yesterday)
@rem DELAY_MS: pause between requests (be gentle with PROD)
@set "PLANT=2"
@set "STTYPE=RWS"
@set "DAY="
@set "DELAY_MS=300"
@rem Optional host override:  set "AQ2_BASE=https://aquadat2.mwa.co.th"
@if "%DAY%"=="" for /f %%d in ('powershell -NoProfile -Command "(Get-Date).AddDays(-1).ToString('yyyyMMdd',[cultureinfo]::InvariantCulture)"') do @set "DAY=%%d"
