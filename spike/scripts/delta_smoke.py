from pyspark.sql import SparkSession

spark = SparkSession.builder.master("local[2]").appName("smoke").getOrCreate()
p = "s3a://lake/spike/t"
spark.range(1000).selectExpr("id", "cast(id as string) v").write.format("delta").mode(
    "overwrite"
).save(p)
n1 = spark.read.format("delta").load(p).count()
spark.sql(
    f"MERGE INTO delta.`{p}` t USING (SELECT id, 'm' v FROM range(500,1500)) s ON t.id=s.id "
    "WHEN MATCHED THEN UPDATE SET v=s.v WHEN NOT MATCHED THEN INSERT *"
)
n2 = spark.read.format("delta").load(p).count()
h = spark.sql(f"DESCRIBE HISTORY delta.`{p}`").select("version", "operation").collect()
print("COUNTS", n1, n2, "HISTORY", h)
assert n1 == 1000 and n2 == 1500 and len(h) == 2
print("SMOKE OK")
