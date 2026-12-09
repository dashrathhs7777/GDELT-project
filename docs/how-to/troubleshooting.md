# How to fix the problems we have hit

| Symptom | Cause | Fix |
| --- | --- | --- |
| Windows partition disappears; `volume is dirty and "force" flag is not set` | NTFS has errors (often after Windows fast startup or an unclean shutdown); Linux refuses to write | Boot Windows, run `chkdsk C: /f` (or the data drive) and shut down fully (Shift + Shut down). Meanwhile read it with `udisksctl mount -b /dev/nvme0n1p3 -o ro`. Work from `~/dev/gdelt-pulse` on ext4 |
| Spark tests: `Connection refused localhost:9000` | `stack.sh env` set `HADOOP_CONF_DIR` while HDFS is stopped | Already handled by `tests/conftest.py`; elsewhere `unset HADOOP_CONF_DIR` or start HDFS |
| Spark job dies: `Disk quota exceeded` | Shuffle spill went to RAM-backed `/tmp` | Scratch is `$GP_HOME/spark-tmp` (`get_spark`); keep it on disk |
| Process killed, laptop freezes | Out of memory: too many JVMs at once | One group at a time: HDFS + Spark, *or* Kafka + Cassandra + Streaming. `GP_SPARK_MEM=1500m GP_SPARK_MASTER=local[2]` |
| MLlib: `Labels MUST NOT be Null or NaN` | pandas NaN reached Spark as NaN, not NULL | `to_spark_panel` replaces NaN with NULL (fixed) |
| Streamed day does not match batch | GDELT reports up to 7 days late | Compare only days whose next 7 daily files were replayed |
| `git push`: `could not read Username` | No GitHub credentials | `gh auth login` (GitHub.com, HTTPS, browser), then `git push` |
| Download stops part-way | Network | Rerun the same command; it skips files already verified |
