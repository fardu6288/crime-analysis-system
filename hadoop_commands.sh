
# HADOOP COMMANDS TO RUN MAPREDUCE JOB:

# 1. Start Hadoop services
start-dfs.sh
start-yarn.sh

# 2. Create HDFS directory
hadoop fs -mkdir -p /user/crime_data/input

# 3. Upload data to HDFS
hadoop fs -put combined_crime_data.csv /user/crime_data/input/

# 4. Run MapReduce job
hadoop jar $HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming-*.jar \
    -input /user/crime_data/input/combined_crime_data.csv \
    -output /user/crime_data/output \
    -mapper crime_mapper.py \
    -reducer crime_reducer.py \
    -file crime_mapper.py \
    -file crime_reducer.py

# 5. View results
hadoop fs -cat /user/crime_data/output/part-00000

# 6. Download results
hadoop fs -get /user/crime_data/output/part-00000 ./hadoop_results.txt
