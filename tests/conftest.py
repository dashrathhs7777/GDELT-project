"""Test-wide setup.

Tests read small local files. If the shell has run `source scripts/stack.sh env`, HADOOP_CONF_DIR
points Spark at HDFS as its default file system, so a plain local path would be looked up in HDFS
(and fail with "Connection refused" when HDFS is stopped). Drop it before any Spark JVM starts.
"""
import os

os.environ.pop("HADOOP_CONF_DIR", None)
