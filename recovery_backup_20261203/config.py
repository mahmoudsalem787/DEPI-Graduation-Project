"""إعدادات Spark: Kafka + Delta + ADLS Gen2 (abfss://) أو lake محلي للتجربة."""
import os
from pathlib import Path

from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parents[1] / ".env")

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
STARTING_OFFSETS = os.getenv("STARTING_OFFSETS", "earliest")
LAKE_MODE = os.getenv("LAKE_MODE", "local").lower()
MAX_OFFSETS_PER_TRIGGER = max(1, int(os.getenv("SPARK_MAX_OFFSETS_PER_TRIGGER", "2000")))
ACCOUNT = os.getenv("AZURE_STORAGE_ACCOUNT", "")
LOCAL_LAKE = os.path.abspath(os.getenv("LOCAL_LAKE_PATH", "./lake"))

KAFKA_PKG = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1"
AZURE_PKG = "org.apache.hadoop:hadoop-azure:3.3.4"
TS_FORMAT = "yyyy-MM-dd HH:mm:ss"


def lake_path(container: str, name: str) -> str:
    if LAKE_MODE == "azure":
        return f"abfss://{container}@{ACCOUNT}.dfs.core.windows.net/{name}"
    return f"{LOCAL_LAKE}/{container}/{name}"


def checkpoint(name: str) -> str:
    return lake_path("checkpoints", name)


def client_secret() -> str:
    """السر من .env أو من Azure Key Vault (بعد az login). مفيش مفاتيح في الكود."""
    secret = os.getenv("AZURE_CLIENT_SECRET")
    if secret:
        return secret
    vault = os.getenv("KEYVAULT_NAME")
    if not vault:
        raise RuntimeError("حط AZURE_CLIENT_SECRET أو KEYVAULT_NAME في .env")
    from azure.identity import DefaultAzureCredential
    from azure.keyvault.secrets import SecretClient

    client = SecretClient(f"https://{vault}.vault.azure.net", DefaultAzureCredential())
    return client.get_secret(os.getenv("KEYVAULT_SECRET_NAME", "spark-client-secret")).value


def azure_hadoop_conf() -> tuple[dict, dict]:
    """Return non-secret Hadoop settings separately from the credential values."""
    host = f"{ACCOUNT}.dfs.core.windows.net"
    key = os.getenv("AZURE_STORAGE_ACCOUNT_KEY")
    if key:  # fallback لو الـ Service Principal مش متاح
        return {}, {f"fs.azure.account.key.{host}": key}
    tenant = os.environ["AZURE_TENANT_ID"]
    return ({
        f"spark.hadoop.fs.azure.account.auth.type.{host}": "OAuth",
        f"spark.hadoop.fs.azure.account.oauth.provider.type.{host}":
            "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider",
        f"spark.hadoop.fs.azure.account.oauth2.client.id.{host}": os.environ["AZURE_CLIENT_ID"],
        f"spark.hadoop.fs.azure.account.oauth2.client.endpoint.{host}":
            f"https://login.microsoftonline.com/{tenant}/oauth2/token",
    }, {f"fs.azure.account.oauth2.client.secret.{host}": client_secret()})


def build_spark(app_name="netobs"):
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.appName(app_name).master("local[3]")
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "2g"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.streaming.stopGracefullyOnShutdown", "true")
        .config("spark.ui.showConsoleProgress", "false")
    )
    extra = [KAFKA_PKG]
    secret_hadoop_conf = {}
    if LAKE_MODE == "azure":
        extra.append(AZURE_PKG)
        safe_hadoop_conf, secret_hadoop_conf = azure_hadoop_conf()
        for k, v in safe_hadoop_conf.items():
            builder = builder.config(k, v)
    spark = configure_spark_with_delta_pip(builder, extra_packages=extra).getOrCreate()
    # Spark's builder settings are copied to spark-submit arguments, so inject
    # secrets into the live local Hadoop configuration after the JVM starts.
    for key, value in secret_hadoop_conf.items():
        spark.sparkContext._jsc.hadoopConfiguration().set(key, value)
    spark.sparkContext.setLogLevel("WARN")
    return spark
