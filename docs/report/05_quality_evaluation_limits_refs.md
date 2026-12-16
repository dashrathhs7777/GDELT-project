## 6. Data Quality, Bias and Ethics

### 6.1 GDELT measures reporting, not reality

The GDELT 1.0 event archive is produced by automated machine coding of news reports into the CAMEO taxonomy (Leetaru and Schrodt, 2013). Each record therefore describes what a set of media outlets reported, as interpreted by a coding system, and not what physically occurred. Throughout this report the term "event" means "reported event", and every quantity derived from the archive, whether a protest count, a conflict share or a cooperation share, is a statement about media attention filtered through an automated coder. This framing governs both the analysis and the claims that may legitimately be made from it.

### 6.2 Sources of bias and error

**Coverage bias.** Media attention is unevenly distributed. Countries with large English-language and international press presence generate far more records than countries with sparse or restricted media, regardless of the underlying level of social activity. Attention is also event-driven: a single dramatic episode can attract disproportionate coverage for weeks and then fade ("media fatigue"), a phenomenon discussed on the GDELT project blog in the context of the Nepal earthquake. Absolute counts across countries are therefore not comparable, and apparent trends may reflect shifts in coverage rather than shifts in behaviour.

**Translation and coding error.** The CAMEO coder works from text that may be machine translated, and it must resolve actor names, verbs and locations automatically. Misassigned actors, misread event verbs, wrong geolocation and incorrect event roots are all expected. Such errors are not random with respect to country or language, so they may introduce systematic distortion in addition to noise. We do not have ground-truth labels with which to quantify the error rate and do not claim to measure it.

**Duplicate events.** The same real-world episode is frequently reported by many outlets and may appear as several records; the archive also contains repeated records across daily files. The Spark pipeline removes exact duplicates on `GLOBALEVENTID` (`dropDuplicates` in `clean_aggregate.py`). This removes only identical identifiers and does not collapse distinct records describing the same episode. The `NumMentions` and `NumArticles` fields record how widely an event was reported and are retained as potential weights, but they are not used to deduplicate semantically.

**Geography.** The pipeline assigns each event to `ActionGeo_CountryCode`, the country where the action is located, and discards records where it is missing or empty. Events with unresolved location are therefore excluded, which may under-represent regions where geolocation is harder. The number of rows dropped by this filter is a quality metric to be reported (Section 7).

### 6.3 The news-volume confound and normalization

The central confound is that the number of recorded events of any type grows and shrinks with total news volume. A rise in raw protest counts in a country-month may reflect only an increase in overall reporting. To separate the two, the aggregation step computes `total_events` per country-month and expresses each category as a share (`protest_share`, `conflict_share`, `cooperation_share`), that is, category count divided by total events for the same country and month. Shares answer a different question from counts: they describe the composition of reported activity, not its absolute level.

Normalization is not a complete remedy. Shares are themselves affected by compositional effects (a surge in one category lowers the shares of the others), by small denominators in low-coverage countries (which yield volatile shares), and by the possibility that coverage shifts are themselves category-specific, for example conflict being covered more intensively than cooperation. The analysis therefore reports raw counts and shares side by side, and treats low-volume country-months with caution, for instance through a minimum-volume threshold (chosen after inspecting the distribution: a week is scored only with at least 1,000 events, and a place needs 12 such weeks; at a 200-event cutoff the top "anomalies" were Grenada and Luxembourg, see `docs/project/decision-log.md`).

### 6.4 Temporal leakage and the chronological split

The forecasting task predicts a country's next-month value from information available up to the current month. A random train/test split would place later months in the training set and earlier months in the test set, allowing the model to exploit information from the future relative to the observations it is evaluated on. Because the series are autocorrelated and affected by shared global shocks, such a split would produce optimistic and invalid error estimates. We therefore use a chronological holdout: all months before a cutoff are used for training and all months at or after the cutoff for testing (`time_split` in `models/baseline.py`). All features are lagged so that the feature vector for month *t* uses only data from months up to *t*−1 (checked by `tests/test_models.py::test_features_look_backwards_only`). Any normalization statistic, such as a country mean or scaling factor, must be computed on the training period only and then applied to the test period. The implemented evaluation works by week rather than month and uses a rolling origin: for each test week every model is refitted on all earlier weeks and predicts that week only (`models/m1_gbm.py`).

### 6.5 Ethical framing

Three commitments follow from the above. First, outputs are described as reported events and are never presented as ground truth about the level of unrest or violence in a place. Second, the model is exploratory: it estimates statistical associations in reported data and does not support causal claims or policy conclusions, so no result in this work should be read as evidence that a given intervention would raise or lower unrest. Any scenario view in the dashboard is labelled accordingly. Third, the data describe public news-derived records about states, groups and countries, and the analysis operates at country-month level, which limits the risk of identifying individuals. Rankings of countries by "conflict" or "unrest" should be accompanied by the coverage caveats above, since they may reinforce misleading impressions about regions that are simply reported differently.

## 7. Evaluation Plan and Benchmark Methodology

All numbers in this section are placeholders. No benchmark has yet been executed (the repository's `docs/results/benchmarks.md` contains only an empty template), and every figure will be filled from measured runs.

### 7.1 Data and processing measurements

For each input slice we will record: the date span and number of daily files; the compressed size on disk and the uncompressed size; the raw row count (`raw_n`, the count taken before cleaning); the row count after deduplication and filtering, with the number removed by each rule (duplicate identifiers, invalid date, missing country); the number of distinct country-months in the aggregate; the number of input and shuffle partitions; the size of the Parquet outputs for the interim events and the processed country-month tables; and wall-clock runtime of each stage. Row counts will be reported as measured, and no row count will be quoted before it is observed.

### 7.2 MapReduce versus Spark with equal semantics

The comparison is meaningful only if both engines compute the same result. The Spark job deduplicates on `GLOBALEVENTID`, drops records with an invalid date or empty country, and aggregates by country and month. The current MapReduce mapper does not deduplicate (Section 8), so before benchmarking it must be brought to the same semantics, either by adding a dedup step or by deduplicating the input beforehand for both engines. We will verify equivalence by comparing the two outputs, cell by cell, on country-month totals and per-group counts, and will report any discrepancy before reporting timings. Where the MapReduce job uses a combiner, the Spark job and the MapReduce job should be compared with and without it so that the effect of local pre-aggregation is visible. Both jobs read from the same HDFS location on the same cluster configuration, with comparable resource allocation.

### 7.3 Scaling, caching and repetition

To observe behaviour as the input grows, we will run the pipeline on nested slices of 1x, 2x and 4x the base number of days, where the base size is TBD according to what the available hardware can process. We will report runtime, throughput (rows per second) and the shuffle volume if available, and examine whether runtime grows approximately linearly, super-linearly or flattens as fixed start-up costs are amortized. Each configuration will be run at least [TBD, minimum three] times. We distinguish a cold run (fresh containers, empty operating system and Spark caches, no persisted data) from a warm run (data already read once), and report both, together with the median and the range rather than a single best value. The Spark job's `clean()` function currently issues a `count()` before writing; since the DataFrame is not cached, the source is scanned more than once, and this overhead is deliberately included in the baseline measurement and then re-measured after introducing `cache()` or a single-pass accumulator, so that the effect is reported rather than hidden. Hardware, memory limits, number of cores and software versions will be stated beside every table.

### 7.4 Model metrics

The forecasting target is the next-month value, for example `protest_share`, per country. Candidate models are the persistence baseline (next month equals this month, `persistence_baseline`) and models using lagged features: ridge regression and gradient-boosted trees (M1, LightGBM), with two further baselines, the mean of the last four weeks and the place's own median of all earlier weeks. Both are evaluated on the chronological holdout. The primary metrics are mean absolute error (MAE) and root mean squared error (RMSE) on the test months. The headline claim is the relative change in error against persistence, expressed as a ratio of model error to baseline error; a ratio below one indicates improvement. Because pooled errors are dominated by countries with volatile or high-volume series, we additionally report per-country MAE and RMSE and the number and proportion of countries where the model beats the baseline. Where the sample permits, we will give an uncertainty estimate, for example a bootstrap over country-months, noting that observations are serially dependent so such intervals are approximate [verify method]. If persistence is not beaten, this is reported as a result.

### 7.5 Template results tables

**Table 1. Data volume and cleaning (per slice).**

| Slice | Days | Compressed MB | Raw rows | After dedup | After filters | Place-days | Output |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 6 months (measured) | 182 | about 1,500 | 23,395,578 | 23,395,578 | 22,399,030 | 40,419 | gold tables a few MB |
| 12 months | not run | | | | | | |
| 24 months | not run (download blocked from the build sandbox; run `scripts/pilot_download.py --end 2025-12-31` locally) | | | | | | |

**Table 2. Engine runtime (single runs, warm, one node; `docs/results/benchmarks.md`).**

| Slice | Engine | Task | Seconds | Rows/s | Output matches |
| --- | --- | --- | ---: | ---: | --- |
| 6 months | MapReduce (LocalJobRunner) | count by place, month, kind | 94.2 | about 248,000 | 5,858 keys, 0 differ |
| 6 months | Spark `local[4]` | same count | 87.5 | about 267,000 | 5,858 keys, 0 differ |
| 6 months | pandas, one core | place-day counts | 90.5 | about 258,000 | 40,419 rows, 0 differ |

The scaling series (larger slices, repeated cold and warm runs, more cores or nodes) is still to do; see `docs/explanation/proposal.md`, section 2.1.

**Table 3. Next-week share forecast, mean absolute error in percentage points (rolling origin over the last 8 weeks from 2024-05-06; 89 places; `docs/results/m1_model.md`).**

| Method | Protest | Conflict | Cooperation | Conflict MAE / persistence |
| --- | ---: | ---: | ---: | ---: |
| Same as last week | 0.48 | 2.37 | 4.11 | 1.00 |
| Mean of last 4 weeks | 0.43 | 2.17 | 3.83 | 0.92 |
| Own median of earlier weeks | 0.39 | 2.14 | 3.80 | 0.90 |
| Ridge, same features | 0.49 | 2.14 | 3.60 | 0.90 |
| M1: gradient-boosted trees | 0.43 | 2.14 | 3.67 | 0.91 |

M1 beats all three baselines only for cooperation, and there the paired sign test against the best baseline is not significant; for protest the place's own median is best. With 25 usable weeks this checks the method, it is not the verdict; the 2-year slice is needed for that.

## 8. Limitations and Threats to Validity

### 8.1 Known implementation gaps

The following gaps were identified by inspecting the repository and are stated here so that results are not over-interpreted. Each should be resolved or explicitly reported before final measurements.

1. **Unequal MapReduce and Spark semantics.** `mapreduce/mapper.py` does not deduplicate on `GLOBALEVENTID` and does not use a combiner, whereas the Spark job deduplicates. Without correction, the engines produce different counts and the runtime comparison is not like for like. The absence of a combiner also inflates shuffle volume for MapReduce.
2. **Uncached count in `clean()`.** The function counts the raw rows and subsequently writes the cleaned data without caching, so the input is read and parsed more than once. Measured Spark runtimes will include this overhead unless it is fixed.
3. **No YARN in the Compose file.** `infra/docker-compose.yml` defines no ResourceManager or NodeManager, so Hadoop MapReduce cannot run as a YARN application in this stack; jobs would fall back to the local runner, which does not exercise distributed execution. This weakens any claim about cluster-scale MapReduce behaviour [verify against the final compose file].
4. **Single DataNode.** With one DataNode the HDFS replication factor is effectively 1, so the stack demonstrates neither fault tolerance nor data-locality benefits, and storage results should not be generalized to a replicated production cluster.
5. **Cassandra loader.** The serving loader creates its keyspace with `SimpleStrategy` and replication factor 1, and inserts rows one at a time. This is adequate for a demonstration but is not a production-grade replication strategy, and the insert path is not representative of bulk-load performance; batching or the Spark Cassandra connector would be needed for a throughput claim.
6. **Possible schema index error.** `pipeline/schema.py` maps `Actor1CountryCode` to column 6 and `Actor2CountryCode` to column 16. From our reading of the GDELT 1.0 event layout, Actor1Name appears at index 6 and the country code at index 7, and likewise 17 for Actor 2 [verify against the official codebook]. The headline analysis uses `ActionGeo_CountryCode` (index 51), which is not affected, but any analysis based on actor country would be wrong until corrected. The file's own TODO notes that the column list has not yet been confirmed.
7. **Untested infrastructure.** The Docker images and service configuration (HDFS, Hive, Kafka, Cassandra, Spark and Streamlit) have not been run end to end at the time of writing. Statements about the architecture describe design intent, not demonstrated behaviour, until verified.
8. **Runtime version mismatch.** The development environment uses Java 23, while Spark 3.5 officially supports earlier long-term-support Java versions (8, 11 and 17) [verify]. Running on an unsupported JVM may cause failures or behavioural differences, and the container image should pin a supported Java version.

### 8.2 Threats to validity

**Construct validity.** The measured quantity is automatically coded news reporting, which is only a proxy for protest, conflict and cooperation. The grouping of CAMEO root codes into three categories (14 for protest; 15 to 20 for conflict and force; 03 to 08 for cooperation) is a design choice, and results may change under other groupings. The remaining roots fall into "other" and are excluded from the group shares but included in `total_events`.

**Internal validity.** Normalization by total volume reduces but does not eliminate the coverage confound. Observed associations may be driven by unobserved factors, and no causal identification is attempted. Duplicate and near-duplicate reports remain, and changes in GDELT's own sources or coding between periods could create artificial breaks.

**External validity.** The results apply to the selected date span and to the source mix of GDELT 1.0; they need not generalize to other periods, to GDELT 2.0, or to other event datasets. Findings from a small number of countries should not be extrapolated to all.

**Statistical validity.** A single chronological split gives one estimate of out-of-sample error and may be sensitive to the cutoff date and to unusual events in the test window. Rolling-origin evaluation would be more informative if time permits. Time series are autocorrelated, so naive significance tests would overstate confidence. Hyperparameter choices must not use test data.

**Benchmark validity.** Runtimes on a single laptop or a containerized single-node setup do not predict performance on a real cluster. Container resource limits, background load, disk caching and the small scale may dominate the results. For this reason we report relative behaviour under controlled conditions, with repetition, and avoid absolute performance claims.

## 9. Conclusion

This project asks how reported protest, conflict and cooperation change across countries and months in a real slice of the GDELT 1.0 daily event archive, and builds a pipeline across HDFS, Hadoop MapReduce, Spark, Hive, Kafka, Cassandra and Streamlit to answer it. The quality discussion establishes the interpretive boundary: GDELT records reported events, subject to coverage bias, translation and coding error and duplication, and raw counts are confounded by news volume. Normalizing category counts by total volume, using lagged features, and evaluating forecasts on a chronological holdout against a persistence baseline are the principal methodological safeguards. The evaluation plan specifies what will be measured, how MapReduce and Spark are to be compared under equal semantics, how scaling and caching will be examined, and how model error will be reported overall and per country. The limitations section records implementation gaps that must be resolved before any measurement is credited. Single-node benchmarks and a first model comparison have now been measured on a half-year slice (Tables 1 to 3); the scaling experiment and the multi-year model run remain to be done, so the report makes no claim about speed-up or forecasting skill. The work is exploratory and descriptive, and its outputs must not be read as ground truth about events or as causal evidence about policy.

## 10. References

Armbrust, M., Das, T., Torres, J., Yavuz, B., Zhu, S., Xin, R., Ghodsi, A., Stoica, I. and Zaharia, M. (2018) 'Structured Streaming: A declarative API for real-time applications in Apache Spark', *Proceedings of the 2018 International Conference on Management of Data (SIGMOD)* [verify pages].

Armbrust, M., Xin, R. S., Lian, C., Huai, Y., Liu, D., Bradley, J. K., Meng, X., Kaftan, T., Franklin, M. J., Ghodsi, A. and Zaharia, M. (2015) 'Spark SQL: Relational data processing in Spark', *Proceedings of the 2015 ACM SIGMOD International Conference on Management of Data*.

Brewer, E. A. (2000) 'Towards robust distributed systems', keynote at the ACM Symposium on Principles of Distributed Computing (PODC) [verify; the CAP conjecture]. See also Gilbert, S. and Lynch, N. (2002) 'Brewer's conjecture and the feasibility of consistent, available, partition-tolerant web services', *ACM SIGACT News*, 33(2) [verify pages].

Chang, F., Dean, J., Ghemawat, S., Hsieh, W. C., Wallach, D. A., Burrows, M., Chandra, T., Fikes, A. and Gruber, R. E. (2006) 'Bigtable: A distributed storage system for structured data', *Proceedings of the 7th USENIX Symposium on Operating Systems Design and Implementation (OSDI)*.

Dean, J. and Ghemawat, S. (2004) 'MapReduce: Simplified data processing on large clusters', *Proceedings of the 6th USENIX Symposium on Operating Systems Design and Implementation (OSDI)*.

DeCandia, G., Hastorun, D., Jampani, M., Kakulapati, G., Lakshman, A., Pilchin, A., Sivasubramanian, S., Vosshall, P. and Vogels, W. (2007) 'Dynamo: Amazon's highly available key-value store', *Proceedings of the 21st ACM Symposium on Operating Systems Principles (SOSP)*.

Ghemawat, S., Gobioff, H. and Leung, S.-T. (2003) 'The Google File System', *Proceedings of the 19th ACM Symposium on Operating Systems Principles (SOSP)*.

Kreps, J., Narkhede, N. and Rao, J. (2011) 'Kafka: A distributed messaging system for log processing', *Proceedings of the NetDB Workshop* [verify].

Lakshman, A. and Malik, P. (2010) 'Cassandra: A decentralized structured storage system', *ACM SIGOPS Operating Systems Review*, 44(2).

Leetaru, K. and Schrodt, P. A. (2013) 'GDELT: Global Data on Events, Location and Tone, 1979-2012', paper presented at the International Studies Association Annual Convention, San Francisco [verify].

Shvachko, K., Kuang, H., Radia, S. and Chansler, R. (2010) 'The Hadoop Distributed File System', *Proceedings of the 26th IEEE Symposium on Mass Storage Systems and Technologies (MSST)*.

Thusoo, A., Sarma, J. S., Jain, N., Shao, Z., Chakka, P., Anthony, S., Liu, H., Wyckoff, P. and Murthy, R. (2009) 'Hive: A warehousing solution over a map-reduce framework', *Proceedings of the VLDB Endowment*, 2(2).

Zaharia, M., Chowdhury, M., Franklin, M. J., Shenker, S. and Stoica, I. (2010) 'Spark: Cluster computing with working sets', *Proceedings of the 2nd USENIX Workshop on Hot Topics in Cloud Computing (HotCloud)*.

Zaharia, M., Chowdhury, M., Das, T., Dave, A., Ma, J., McCauley, M., Franklin, M. J., Shenker, S. and Stoica, I. (2012) 'Resilient distributed datasets: A fault-tolerant abstraction for in-memory cluster computing', *Proceedings of the 9th USENIX Symposium on Networked Systems Design and Implementation (NSDI)*.

### Official documentation and data sources

- Apache Hadoop: https://hadoop.apache.org/
- Apache Spark: https://spark.apache.org/
- Apache Hive: https://hive.apache.org/
- Apache Kafka: https://kafka.apache.org/
- Apache Cassandra: https://cassandra.apache.org/
- GDELT data and documentation: https://www.gdeltproject.org/data.html

