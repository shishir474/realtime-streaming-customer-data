import logging
from os import name

from cassandra.cluster import Cluster
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, expr
from pyspark.sql.types import StructType, StructField, StringType


def create_keyspace(session):
    session.execute("""
            CREATE KEYSPACE IF NOT EXISTS spark_streams 
            WITH REPLICATION = {'class': 'SimpleStrategy', 'replication_factor': '1'};
    """)
    print('keyspace created successfully!')


def create_table(session):
    session.execute("""
        CREATE TABLE IF NOT EXISTS spark_streams.created_users (
            id UUID PRIMARY KEY,
            first_name TEXT,
            last_name TEXT,
            gender TEXT,
            address TEXT,
            postcode TEXT,
            email TEXT,
            username TEXT,
            registered_date TEXT,
            phone TEXT,
            picture TEXT
        );
    """)

    print('table created successfully!')


def insert_data(session, **kwargs):
    id = kwargs.get('id')
    first_name = kwargs.get('first_name')
    last_name = kwargs.get('last_name')
    gender = kwargs.get('gender')
    address = kwargs.get('address')
    postcode = kwargs.get('postcode')
    email = kwargs.get('email')
    username = kwargs.get('username')
    registered_date = kwargs.get('registered_date')
    phone = kwargs.get('phone')
    picture = kwargs.get('picture')

    try:
        session.execute("""
            INSERT INTO spark_streams.created_users (id, first_name, last_name, gender, address, postcode, email, username, registered_date, phone, picture)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)     
        """, (id, first_name, last_name, gender, address, postcode, email, username, registered_date, phone, picture))

        logging.info(f"Data inserted successfully for {first_name} {last_name}")
    except Exception as e:
        logging.error(f"Could not insert data due to: {e}")


def connect_to_kafka(spark):
    spark_df = None
    try:
        # read the datastream from kafka
        spark_df = spark.readStream \
        .format('kafka') \
        .option('kafka.bootstrap.servers', 'kafka:9092') \
        .option('subscribe', 'users_created') \
        .option('startingOffsets', 'earliest') \
        .load()

        logging.info("spark dataframe created successfully!")
    except Exception as e:
        logging.error(f"Spark dataframe could not be created due to: {e}")

    if spark_df is None:
        raise RuntimeError("❌ Failed to create Spark DataFrame — check Kafka connection and Spark packages")

    return spark_df



def create_spark_connection():
    # returns SparkSession object
    # need 2 external packages(spark-cassandra-connecter to connect spark with cassandra & spark-sql-kafka to connect spark and kafka)

    spark = None

    # "com.datastax.spark:spark-cassandra-connector_2.13:3.5.1,"
    # "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1"

    try:
        spark = (SparkSession.builder
         .appName("streaming_data")
         .config("spark.jars.packages",
                 "com.datastax.spark:spark-cassandra-connector_2.12:3.5.1,"
                 "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1"
                 ) # maven coordinates (groupId:artifactId;version)
         .config("spark.cassandra.connection.host", 'cassandra-1') # 127.0.0.1
         .getOrCreate())

        spark.sparkContext.setLogLevel("ERROR")
        logging.info("Spark connection created sucessfully!")


    except Exception as e:
        logging.error(f"Could not create spark session due to: {e}")

    return spark


def cassandra_connection():
    # once we are connected to cassandra, create keyspace, tables etc
    # from there we create a connection to spark
    session = None

    try:
        # creating connection to cassandra cluster
        cluster = Cluster(['cassandra-1']) # localhost
        session = cluster.connect()

    except Exception as e:
        logging.error(f"Could not connect to Cassandra cluster due to: {e}")

    return session

def create_selection_df_from_kafka(kafkaStreamDF):
    # VALUES (id, first_name, last_name, gender, address, postcode, email, username, registered_date, phone, picture)
    schema = StructType([
        StructField("first_name", StringType(), True),
        StructField("last_name", StringType(), True),
        StructField("gender", StringType(), True),
        StructField("address", StringType(), True),
        StructField("postcode", StringType(), True),
        StructField("email", StringType(), True),
        StructField("username", StringType(), True),
        StructField("registered_date", StringType(), True),
        StructField("phone", StringType(), True),
        StructField("picture", StringType(), True)
    ])

    # since 'value' contains a json payload, parsing it using the above defined schema
    processedDF = (kafkaStreamDF.selectExpr("CAST(value as STRING)")
     .select(from_json(col("value"), schema).alias("data")).select("data.*"))

    # adding unique id's for each user
    processedDF = processedDF.withColumn("id",expr("uuid()"))

    return processedDF

if __name__ == "__main__":

    # 1. Create a Spark Session
    spark = create_spark_connection()

    if spark is not None:
        # 2. Read the data stream from Kafka
        kafkaStreamDF = connect_to_kafka(spark)

        if kafkaStreamDF is None:
            raise RuntimeError("❌ Failed to create Kafka DataFrame — check Kafka connection and Spark packages")

        # 3. Process the data
        # Kafka data is returned with default columns, including 'key' and 'value' in binary format.
        # Cast 'key' and 'value' to string for processing/display.
        processedDF = create_selection_df_from_kafka(kafkaStreamDF)
        # processedDF.writeStream.format("console").start()

        # 4. creating cassandra connection
        session = cassandra_connection()

        if session is not None:
            create_keyspace(session)
            create_table(session)
            # insert_data(session)

            logging.info("Streaming started successfully!")

            # 4. Defined the output sink and start the streaming query: write to cassandra
            streaming_query = processedDF.writeStream \
                .format("org.apache.spark.sql.cassandra") \
                .option("checkpointLocation", "/tmp/checkpoint") \
                .option("keyspace", "spark_streams") \
                .option("table", "created_users") \
                .start()

            streaming_query.awaitTermination()