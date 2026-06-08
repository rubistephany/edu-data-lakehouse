from pyspark.sql import SparkSession

# Inicializar sesión de Spark con soporte para Delta Lake
spark = SparkSession.builder \
    .appName("EduData_Bronze") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

# 1. Lectura del CSV Raw
df_raw = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("data/input/matriculas_raw.csv")
)

# 2. Guardar en capa Bronze (Formato Delta)
df_raw.write.format("delta").mode("overwrite").save("data/bronze/matriculas_delta")

print("Capa Bronze completada con éxito.")
