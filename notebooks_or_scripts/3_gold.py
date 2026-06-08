from pyspark.sql import SparkSession
import pyspark.sql.functions as F

spark = SparkSession.builder \
    .appName("EduData_Gold") \
    .getOrCreate()

# 1. Leer de Silver (solo limpios)
df_silver = spark.read.format("delta").load("data/silver/matriculas_clean")

# 2. Agregación: Matriculaciones por curso y fecha (KPIs)
df_gold = (
    df_silver.groupBy("fecha", "curso")
    .agg(
        F.count("*").alias("total_alumnos"),
        F.sum("importe").alias("total_ingresos")
    )
)

# 3. Guardar en capa Gold
df_gold.write.format("delta").mode("overwrite").save("data/gold/ingresos_por_curso")

# Mostrar resultado final en consola
df_gold.show()

print("Capa Gold completada. KPIs generados.")
