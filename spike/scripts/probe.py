from pyspark.sql import SparkSession

s = SparkSession.builder.master("local[1]").enableHiveSupport().getOrCreate()
q = "select id, v from delta.`s3a://lake/spike/t`"
for name, sql in [
    ("crt", f"create or replace table default.p1 using delta as {q}"),
    ("ct", f"create table default.p2 using delta as {q}"),
]:
    try:
        s.sql(sql)
        print("PROBE", name, "OK")
    except Exception as e:
        print("PROBE", name, "FAIL", str(e)[:150].replace("\n", " "))
print("PROBE tables", [r.tableName for r in s.sql("show tables in default").collect()])
