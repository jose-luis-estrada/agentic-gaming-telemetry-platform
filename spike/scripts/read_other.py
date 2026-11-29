from pyspark.sql import SparkSession

spark = SparkSession.builder.master("local[1]").enableHiveSupport().getOrCreate()
spark.sql("show tables in default").show()
print("ROWS", spark.sql("select count(*) from default.spike_inc").collect())
