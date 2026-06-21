import sys
from awsglue.utils import getResolvedOptions
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import IntegerType

args = getResolvedOptions(sys.argv, ['INPUT_PATH', 'OUTPUT_BUCKET'])
input_path    = args['INPUT_PATH']
output_bucket = args['OUTPUT_BUCKET']
file_name     = input_path.split('/')[-1].replace('.csv', '')
output_path   = f's3://{output_bucket}/{file_name}_tmp/'

spark = SparkSession.builder.getOrCreate()

df = (spark.read
           .option('header', 'true')
           .option('inferSchema', 'false')
           .csv(input_path))

df = df.na.drop(how='all')
df = df.dropDuplicates()

# Name cleaning
df = df.withColumn('name', initcap(trim(regexp_replace(col('name'), '[^A-Za-z ]', ''))))

# Email cleaning
df = df.withColumn('email', lower(trim(col('email'))))

# Phone cleaning — step 1: strip non-digits
df = df.withColumn('phone', regexp_replace(col('phone'), '[^0-9]', ''))
# Phone cleaning — step 2: keep last 10 digits
df = df.withColumn('phone', substring(col('phone'), -10, 10))

# Salary cleaning — step 1: strip symbols
df = df.withColumn('salary', regexp_replace(col('salary'), '[^0-9]', ''))
# Salary cleaning — step 2: empty to null
df = df.withColumn('salary', when(col('salary') == '', None).otherwise(col('salary')))
# Salary cleaning — step 3: cast to integer
df = df.withColumn('salary', col('salary').cast(IntegerType()))

# DOB cleaning — try 4 date formats
df = df.withColumn('dob', coalesce(
    to_date(col('dob'), 'M/d/yyyy'),
    to_date(col('dob'), 'MM/dd/yyyy'),
    to_date(col('dob'), 'dd-MM-yyyy'),
    to_date(col('dob'), 'yyyy-MM-dd')))

# Validation
df = df.filter(col('email').rlike(r'^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$'))
df = df.filter(length(col('phone')) == 10)
df = df.filter(col('salary').isNotNull())
df = df.filter(col('dob').isNotNull())

# Write output
(df.coalesce(1)
   .write
   .mode('overwrite')
   .option('header', 'true')
   .csv(output_path))

print(f'Data cleaned successfully.')
print(f'Output Path : {output_path}')
