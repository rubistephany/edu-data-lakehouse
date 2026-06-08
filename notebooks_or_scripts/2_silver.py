from pyspark.sql import SparkSession
import pyspark.sql.functions as F

spark = SparkSession.builder \
    .appName("EduData_Silver") \
    .getOrCreate()

# 1. Leer de Bronze
df_bronze = spark.read.format("delta").load("data/bronze/matriculas_delta")

# Corregir espacios en los nombres de las columnas
df_bronze = df_bronze.withColumnRenamed("id matricula", "id_matricula")

# Convertir fecha a tipo DATE (Regla 4)
df_bronze = df_bronze.withColumn("fecha", F.to_date(F.col("fecha"), "yyyy-MM-dd"))

# 2. Filtro de Cuarentena (Regla 2: Importe <= 0, Regla 3: Edad < 18)
df_invalid = df_bronze.filter(
    (F.col("importe") <= 0) | (F.col("edad") < 18)
)

# 3. Filtro de Válidos (Importe > 0 Y Edad >= 18) + Eliminar duplicados por ID (Regla 1)
df_valid = df_bronze.filter(
    (F.col("importe") > 0) & (F.col("edad") >= 18)
).dropDuplicates(["id_matricula"])

# 4. Guardar en capa Silver
df_valid.write.format("delta").mode("overwrite").save("data/silver/matriculas_clean")
df_invalid.write.format("delta").mode("overwrite").save("data/silver/matriculas_cuarentena")

print("Capa Silver completada. Datos limpios y cuarentena generados.")
