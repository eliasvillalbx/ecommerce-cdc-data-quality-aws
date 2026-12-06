import os
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType
from pyspark.sql.window import Window


def create_spark_session() -> SparkSession:
    """Inicializa la sesión de Spark para el pipeline incremental CDC."""
    return (
        SparkSession.builder.appName("Ecommerce_CDC_Upsert_Pipeline")
        .config("spark.sql.parquet.int96RebaseModeInWrite", "CORRECTED")
        .getOrCreate()
    )


def get_orders_schema() -> StructType:
    """Define el esquema estricto evitando inferSchema."""
    return StructType([
        StructField("order_id", StringType(), False),
        StructField("customer_id", StringType(), False),
        StructField("amount", DoubleType(), False),
        StructField("status", StringType(), False),
        StructField("updated_at", StringType(), False),
    ])


def validate_data_quality(df: DataFrame) -> None:
    """
    Data Quality Gate: detiene el pipeline si el lote entrante viola reglas críticas.
    En AWS Glue, esta excepción dispara alertas automáticas vía EventBridge / SNS.
    """
    valid_statuses = ["PENDING", "PAID", "SHIPPED", "DELIVERED", "CANCELLED"]

    invalid_count = df.filter(
        F.col("order_id").isNull()
        | F.col("customer_id").isNull()
        | (F.col("amount") <= 0)
        | (~F.col("status").isin(valid_statuses))
        | F.col("updated_at").isNull()
    ).count()

    if invalid_count > 0:
        raise ValueError(
            f"DATA QUALITY FAILURE: Se detectaron {invalid_count} registros corruptos en el lote. Pipeline abortado."
        )
    print("   -> Data Quality Check: PASSED (0 registros corruptos)")


def run_cdc_upsert(spark: SparkSession, incoming_batch_path: str, master_table_path: str) -> None:
    print(f"\n--- Procesando lote incremental: {incoming_batch_path} ---")
    schema = get_orders_schema()

    # 1. Leer lote entrante con esquema explícito
    df_incoming = (
        spark.read.schema(schema)
        .json(incoming_batch_path)
        .withColumn("updated_at", F.to_timestamp("updated_at"))
        .withColumn("processed_at", F.current_timestamp())
    )

    # 2. Ejecutar compuerta de calidad de datos
    validate_data_quality(df_incoming)

    # 3. Verificar si ya existe la tabla maestra en el Data Lake
    if os.path.exists(master_table_path) and len(os.listdir(master_table_path)) > 0:
        print("   -> Tabla maestra existente encontrada. Ejecutando MERGE (Upsert)...")
        df_existing = spark.read.parquet(master_table_path)

        # Unimos registros históricos con los nuevos/actualizados
        df_combined = df_existing.unionByName(df_incoming)

        # Deduplicamos quedándonos con el registro de mayor 'updated_at' por order_id
        window_spec = Window.partitionBy("order_id").orderBy(F.col("updated_at").desc())
        df_upserted = (
            df_combined.withColumn("row_num", F.row_number().over(window_spec))
            .filter(F.col("row_num") == 1)
            .drop("row_num")
        )
    else:
        print("   -> Primera ejecución (Carga inicial). Creando tabla maestra...")
        df_upserted = df_incoming

    # 4. Escribir en ruta temporal y reemplazar tabla maestra (evita error de leer y escribir la misma ruta en Spark)
    temp_path = f"{master_table_path}_temp"
    df_upserted.write.mode("overwrite").parquet(temp_path)

    # Leemos desde temp y escribimos limpio en master_table_path
    spark.read.parquet(temp_path).write.mode("overwrite").parquet(master_table_path)

    print("   -> Estado actual de la tabla maestra:")
    df_final = spark.read.parquet(master_table_path).orderBy("order_id")
    df_final.show(truncate=False)


if __name__ == "__main__":
    MASTER_PATH = "data/lakehouse/orders_master"
    DAY_1_BATCH = "data/incoming/day_1/orders.json"
    DAY_2_BATCH = "data/incoming/day_2/orders.json"

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    try:
        # Simulamos ejecución del Día 1 (Carga inicial: 3 pedidos)
        run_cdc_upsert(spark, DAY_1_BATCH, MASTER_PATH)

        # Simulamos ejecución del Día 2 (Upsert: actualiza ORD-1001 y ORD-1002, inserta ORD-1004 y ORD-1005)
        run_cdc_upsert(spark, DAY_2_BATCH, MASTER_PATH)
    finally:
        spark.stop()