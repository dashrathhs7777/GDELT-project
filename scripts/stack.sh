#!/usr/bin/env bash
# Local big-data stack without Docker or root: JDK 17, Hadoop (HDFS + MapReduce),
# Kafka (KRaft) and Cassandra as plain tarballs under $GP_HOME, one node each.
#
#   scripts/stack.sh install        download + unpack everything (about 2 GB)
#   scripts/stack.sh hdfs-start     format (first time) and start NameNode + DataNode
#   scripts/stack.sh hdfs-stop
#   scripts/stack.sh kafka-start | kafka-stop
#   scripts/stack.sh cassandra-start | cassandra-stop
#   scripts/stack.sh status
#   source scripts/stack.sh env     put java/hdfs/hadoop/kafka on PATH in this shell
#
# Tools live outside the project because its path contains a space, which Hadoop's
# shell scripts do not survive.
GP_HOME="${GP_HOME:-$HOME/.local/share/gdelt-pulse}"
JDK_V=17; HADOOP_V=3.4.2; KAFKA_V=4.3.2; CASS_V=5.0.9
export JAVA_HOME="$(ls -d "$GP_HOME"/jdk-17* 2>/dev/null | head -1)"
export HADOOP_HOME="$GP_HOME/hadoop-$HADOOP_V"
export HADOOP_CONF_DIR="$GP_HOME/conf/hadoop"
export HADOOP_LOG_DIR="$GP_HOME/logs/hadoop"
export HADOOP_PID_DIR="$GP_HOME/run"
export KAFKA_HOME="$GP_HOME/kafka_2.13-$KAFKA_V"
export CASSANDRA_HOME="$GP_HOME/apache-cassandra-$CASS_V"
export HDFS_URI="hdfs://localhost:9000"
export PATH="$GP_HOME/venv/bin:$JAVA_HOME/bin:$HADOOP_HOME/bin:$KAFKA_HOME/bin:$CASSANDRA_HOME/bin:$PATH"
# Small heaps: this runs beside a desktop session on a 7 GB laptop.
export HADOOP_HEAPSIZE_MAX=384m
export KAFKA_HEAP_OPTS="-Xmx384m -Xms128m"
export MAX_HEAP_SIZE=768M HEAP_NEWSIZE=128M

install() {
  mkdir -p "$GP_HOME" && cd "$GP_HOME" || exit 1
  [ -n "$JAVA_HOME" ] || curl -sL "https://api.adoptium.net/v3/binary/latest/$JDK_V/ga/linux/x64/jdk/hotspot/normal/eclipse" | tar xz
  [ -d "hadoop-$HADOOP_V" ] || curl -sL "https://dlcdn.apache.org/hadoop/common/hadoop-$HADOOP_V/hadoop-$HADOOP_V-lean.tar.gz" | tar xz
  [ -d "kafka_2.13-$KAFKA_V" ] || curl -sL "https://dlcdn.apache.org/kafka/$KAFKA_V/kafka_2.13-$KAFKA_V.tgz" | tar xz
  [ -d "apache-cassandra-$CASS_V" ] || curl -sL "https://dlcdn.apache.org/cassandra/$CASS_V/apache-cassandra-$CASS_V-bin.tar.gz" | tar xz
  # Spark's Kafka connector and its two dependencies (versions match PySpark 4.0.1)
  mkdir -p jars && M=https://repo1.maven.org/maven2
  for u in org/apache/spark/spark-sql-kafka-0-10_2.13/4.0.1/spark-sql-kafka-0-10_2.13-4.0.1.jar \
           org/apache/spark/spark-token-provider-kafka-0-10_2.13/4.0.1/spark-token-provider-kafka-0-10_2.13-4.0.1.jar \
           org/apache/kafka/kafka-clients/3.9.1/kafka-clients-3.9.1.jar \
           org/apache/commons/commons-pool2/2.12.0/commons-pool2-2.12.0.jar; do
    [ -f "jars/$(basename "$u")" ] || curl -sfL -o "jars/$(basename "$u")" "$M/$u"
  done
  echo "installed under $GP_HOME; python deps: pip install -r requirements.txt"
}

write_conf() {
  mkdir -p "$HADOOP_CONF_DIR" "$HADOOP_LOG_DIR"
  cp -n "$HADOOP_HOME"/etc/hadoop/* "$HADOOP_CONF_DIR"/ 2>/dev/null
  cat > "$HADOOP_CONF_DIR/core-site.xml" <<XML
<configuration>
  <property><name>fs.defaultFS</name><value>$HDFS_URI</value></property>
  <property><name>hadoop.tmp.dir</name><value>$GP_HOME/hdfs-data</value></property>
</configuration>
XML
  cat > "$HADOOP_CONF_DIR/hdfs-site.xml" <<XML
<configuration>
  <property><name>dfs.replication</name><value>1</value></property>
  <property><name>dfs.namenode.rpc-bind-host</name><value>127.0.0.1</value></property>
  <property><name>dfs.namenode.http-address</name><value>127.0.0.1:9870</value></property>
  <property><name>dfs.datanode.address</name><value>127.0.0.1:9866</value></property>
  <property><name>dfs.datanode.http.address</name><value>127.0.0.1:9864</value></property>
  <property><name>dfs.datanode.ipc.address</name><value>127.0.0.1:9867</value></property>
</configuration>
XML
  cat > "$HADOOP_CONF_DIR/mapred-site.xml" <<XML
<configuration>
  <!-- LocalJobRunner: real MapReduce over HDFS, map tasks in parallel threads, no YARN daemons -->
  <property><name>mapreduce.framework.name</name><value>local</value></property>
  <property><name>mapreduce.local.map.tasks.maximum</name><value>4</value></property>
</configuration>
XML
}

case "$1" in
  env) ;;
  install) install ;;
  hdfs-start)
    write_conf
    [ -d "$GP_HOME/hdfs-data/dfs/name" ] || hdfs namenode -format -nonInteractive >/dev/null 2>&1
    hdfs --daemon start namenode && hdfs --daemon start datanode
    hdfs dfsadmin -safemode wait >/dev/null 2>&1; hdfs dfsadmin -report 2>/dev/null | head -8 ;;
  hdfs-stop) write_conf; hdfs --daemon stop datanode; hdfs --daemon stop namenode ;;
  kafka-start)
    cfg="$GP_HOME/conf/kafka.properties"; mkdir -p "$GP_HOME/conf" "$GP_HOME/logs"
    if [ ! -f "$cfg" ]; then
      # data under $GP_HOME; listen on localhost only (the default binds every interface)
      sed -e "s#^log.dirs=.*#log.dirs=$GP_HOME/kafka-data#" \
          -e "s#^listeners=.*#listeners=PLAINTEXT://localhost:9092,CONTROLLER://localhost:9093#" \
          "$KAFKA_HOME/config/server.properties" > "$cfg"
      kafka-storage.sh format --standalone -t "$(kafka-storage.sh random-uuid)" -c "$cfg" >/dev/null
    fi
    LOG_DIR="$GP_HOME/logs/kafka" kafka-server-start.sh -daemon "$cfg" ;;
  kafka-stop) kafka-server-stop.sh ;;
  cassandra-start)
    mkdir -p "$GP_HOME/logs/cassandra"  # stderr to a file: an inherited terminal would never close
    CASSANDRA_LOG_DIR="$GP_HOME/logs/cassandra" cassandra -p "$GP_HOME/cassandra.pid" \
      >/dev/null 2>>"$GP_HOME/logs/cassandra/start.log" ;;
  cassandra-stop) [ -f "$GP_HOME/cassandra.pid" ] && kill "$(cat "$GP_HOME/cassandra.pid")" ;;
  status) jps -l 2>/dev/null | grep -v Jps || echo "no JVM services running" ;;
  *) echo "usage: stack.sh install|hdfs-start|hdfs-stop|kafka-start|kafka-stop|cassandra-start|cassandra-stop|status|env" ;;
esac
