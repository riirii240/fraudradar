# FraudRadar MA - installation et verification sous Windows
# Lancer depuis le dossier du projet :
#   powershell -ExecutionPolicy Bypass -File .\setup_windows.ps1

Set-Location $PSScriptRoot
function Ok($m)   { Write-Host "[OK]  $m" -ForegroundColor Green }
function Ko($m)   { Write-Host "[!!]  $m" -ForegroundColor Red }
function Info($m) { Write-Host "      $m" }

Write-Host "`n=== 1. Python ===" -ForegroundColor Cyan
$py = (Get-Command python -ErrorAction SilentlyContinue)
if (-not $py) { Ko "python introuvable dans le PATH"; exit 1 }
Ok (python --version)

Write-Host "`n=== 2. PySpark ===" -ForegroundColor Cyan
python -c "import pyspark" 2>$null
if ($LASTEXITCODE -ne 0) {
    Info "Installation de pyspark (quelques minutes, ~400 Mo)..."
    python -m pip install pyspark
}
$v = python -c "import pyspark; print(pyspark.__version__)"
if ($LASTEXITCODE -eq 0) { Ok "pyspark $v" } else { Ko "pyspark n'a pas pu etre installe"; exit 1 }

Write-Host "`n=== 3. Java 17/21, winutils, driver MySQL (detection par config.py) ===" -ForegroundColor Cyan
python -c "import os, config; print('JAVA_HOME   =', os.environ.get('JAVA_HOME')); print('HADOOP_HOME =', os.environ.get('HADOOP_HOME')); print('MYSQL_JAR   =', config.MYSQL_JAR, '(trouve)' if os.path.exists(config.MYSQL_JAR) else '(ABSENT)')"

Write-Host "`n=== 4. Test Spark (sans MySQL) ===" -ForegroundColor Cyan
$env:FRAUDRADAR_NO_MYSQL = "1"
python -c "import config; s = config.get_spark('test'); print('SPARK OK', s.range(5).count(), '- Java', s.sparkContext._jvm.java.lang.System.getProperty('java.version')); s.stop()"
if ($LASTEXITCODE -eq 0) { Ok "Spark demarre correctement" } else { Ko "Spark ne demarre pas : envoyer une capture de l'erreur ci-dessus"; exit 1 }
Remove-Item Env:FRAUDRADAR_NO_MYSQL

Write-Host "`n=== Termine ===" -ForegroundColor Cyan
Info "Si MYSQL_JAR est (ABSENT) : telecharger mysql-connector-j (Platform Independent) sur"
Info "dev.mysql.com/downloads/connector/j et copier le .jar dans le dossier jars\ du projet."
Info "Ensuite : demarrer MySQL dans XAMPP, importer sql\schema.sql, puis python run_batch.py"
