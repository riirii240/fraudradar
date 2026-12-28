"""
FraudRadar MA - configuration commune a tous les scripts.

A ADAPTER sur votre machine :
    MYSQL_JAR  : chemin du driver mysql-connector-j (comme au TP5)
    JDBC_*     : base, utilisateur, mot de passe XAMPP
Mode sans MySQL (pour tester vite) : definir la variable d'environnement FRAUDRADAR_NO_MYSQL=1
-> les tables sont alors lues/ecrites en Parquet dans data/warehouse/.
"""
import os
import sys

import glob

ROOT = os.path.dirname(os.path.abspath(__file__))

# --- environnement Python / Windows (TP1, TP6) -------------------------------------------
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


def _detecter_java():
    """Spark 4 exige Java 17 ou 21 : on cherche un JDK 21/17 installe et on le met dans JAVA_HOME."""
    def version(home):  # lit JAVA_VERSION="21.0.x" dans le fichier 'release' du JDK
        try:
            with open(os.path.join(home, "release"), encoding="utf-8", errors="ignore") as f:
                for ligne in f:
                    if ligne.startswith("JAVA_VERSION="):
                        return int(ligne.split('"')[1].split(".")[0])
        except (OSError, ValueError, IndexError):
            return 0
        return 0

    if version(os.environ.get("JAVA_HOME", "")) >= 17:
        return
    bases = [r"C:\Program Files\Eclipse Adoptium", r"C:\Program Files\Java", r"C:\Program Files\Microsoft",
             r"C:\Program Files\Zulu", r"C:\Java", os.path.expanduser(r"~\.jdks")]
    for version_cible in ("21", "17"):
        trouves = sorted(p for b in bases for p in glob.glob(os.path.join(b, f"*{version_cible}*"))
                         if os.path.exists(os.path.join(p, "bin", "java.exe")) and version(p) in (0, int(version_cible)))
        if trouves:
            os.environ["JAVA_HOME"] = trouves[-1]
            os.environ["PATH"] = os.path.join(trouves[-1], "bin") + os.pathsep + os.environ["PATH"]
            return


if os.name == "nt":
    _detecter_java()
    # winutils : C:\winutils s'il existe (TP1), sinon le dossier hadoop\ fourni avec le projet
    if not os.path.exists(os.path.join(os.environ.get("HADOOP_HOME", "C:\\winutils"), "bin", "winutils.exe")):
        os.environ["HADOOP_HOME"] = os.path.join(ROOT, "hadoop")
    os.environ.setdefault("HADOOP_HOME", "C:\\winutils")
    os.environ["PATH"] = os.path.join(os.environ["HADOOP_HOME"], "bin") + os.pathsep + os.environ["PATH"]

RAW = os.path.join(ROOT, "data", "raw")
WAREHOUSE = os.path.join(ROOT, "data", "warehouse")
MODELS = os.path.join(ROOT, "models")
FEATURES_PATH = os.path.join(WAREHOUSE, "features_transactions")
MODEL_PATH = os.path.join(MODELS, "rf_fraude")

# --- MySQL (TP5) --------------------------------------------------------------------------
USE_MYSQL = os.environ.get("FRAUDRADAR_NO_MYSQL", "0") != "1"
def _detecter_jar():
    """Cherche mysql-connector-j*.jar dans jars\\ du projet, puis dans C:\\spark (TP5)."""
    for motif in [os.path.join(ROOT, "jars", "mysql-connector*.jar"), "C:/spark/*/jars/mysql-connector*.jar",
                  "C:/spark/jars/mysql-connector*.jar"]:
        trouves = sorted(glob.glob(motif))
        if trouves:
            return trouves[-1].replace("\\", "/")
    return "C:/spark/spark-4.2.0-bin-hadoop3/jars/mysql-connector-j-26.10.0.jar"


MYSQL_JAR = os.environ.get("MYSQL_JAR") or _detecter_jar()
JDBC_URL = os.environ.get("JDBC_URL", "jdbc:mysql://localhost:3306/fraudradar"
                          "?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC&rewriteBatchedStatements=true")
JDBC_PROPS = {"user": os.environ.get("JDBC_USER", "root"), "password": os.environ.get("JDBC_PASSWORD", ""),
              "driver": os.environ.get("JDBC_DRIVER", "com.mysql.cj.jdbc.Driver")}

# --- seuils metier -------------------------------------------------------------------------
SEUIL_CONTROLE = 5000.0   # au-dela, controle renforce -> le fractionnement vise juste en dessous
HEURES_NUIT = (0, 5)      # [0h, 5h[
SEUIL_ESPECES_JOUR = 5000.0        # CGI art. 11-II (repere fiscal, par jour)
SEUIL_ESPECES_OPERATION = 20000.0  # CGI art. 193 (repere fiscal, par transaction)
SEUIL_ML = 0.5            # probabilite du Random Forest a partir de laquelle la couche ML alerte


def get_spark(app_name, master="local[*]", shuffle_partitions=8):
    from pyspark.sql import SparkSession
    b = (SparkSession.builder.appName(app_name).master(master)
         .config("spark.sql.shuffle.partitions", shuffle_partitions)
         .config("spark.driver.memory", "3g")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.python.worker.faulthandler.enabled", "true")
         .config("spark.ui.showConsoleProgress", "false")
         # contournement Windows sans hadoop.dll (TP6)
         .config("spark.hadoop.io.native.lib.available", "false")
         .config("spark.hadoop.io.nativeio.native.lib.available", "false"))
    if USE_MYSQL and os.path.exists(MYSQL_JAR):
        b = b.config("spark.driver.extraClassPath", MYSQL_JAR)
    elif USE_MYSQL:
        print(f"ATTENTION : driver MySQL introuvable ({MYSQL_JAR}).\n"
              "Copier mysql-connector-j-x.x.x.jar dans le dossier jars\\ du projet.")
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def read_table(spark, table):
    """Lit une table MySQL (JDBC) ou, en mode sans MySQL, sa copie Parquet."""
    from pyspark.sql.types import DecimalType
    if USE_MYSQL:
        df = spark.read.jdbc(url=JDBC_URL, table=table, properties=JDBC_PROPS)
    else:
        df = spark.read.parquet(os.path.join(WAREHOUSE, table))
    # DECIMAL MySQL -> double : sinon les RDD recoivent des decimal.Decimal Python (TypeError avec les float)
    for f in df.schema.fields:
        if isinstance(f.dataType, DecimalType):
            df = df.withColumn(f.name, df[f.name].cast("double"))
    return df


def write_table(df, table, mode="overwrite"):
    """Ecrit un DataFrame dans MySQL (table de resultats) ou en Parquet."""
    if USE_MYSQL:
        from pyspark.sql.types import TimestampType
        # MariaDB 10.4 (XAMPP) refuse 2 colonnes TIMESTAMP sans valeur par defaut :
        # en TIMESTAMP_NTZ, Spark 4 cree des colonnes DATETIME a la place
        for f in df.schema.fields:
            if isinstance(f.dataType, TimestampType):
                df = df.withColumn(f.name, df[f.name].cast("timestamp_ntz"))
        (df.write.mode(mode).option("truncate", "true")
           .jdbc(url=JDBC_URL, table=table, properties=JDBC_PROPS))
    else:
        df.write.mode(mode).parquet(os.path.join(WAREHOUSE, table))
    print(f"  -> table '{table}' ecrite ({'MySQL' if USE_MYSQL else 'Parquet'}, mode={mode})")


def execute_sql(spark, *statements):
    """Execute des ordres SQL bruts (TRUNCATE...) dans MySQL via le driver JDBC de la JVM."""
    if not USE_MYSQL:
        return
    jvm = spark.sparkContext._jvm
    jvm.java.lang.Class.forName(JDBC_PROPS["driver"])
    conn = jvm.java.sql.DriverManager.getConnection(JDBC_URL, JDBC_PROPS["user"], JDBC_PROPS["password"])
    try:
        st = conn.createStatement()
        for s in statements:
            st.execute(s)
        st.close()
    finally:
        conn.close()


def titre(txt):
    print("\n" + "=" * 70 + f"\n{txt}\n" + "=" * 70)