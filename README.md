<div align="center">

# 🔤 Letter frequency analysis with Hadoop MapReduce

**How often each letter of the English alphabet appears in 1.4 GB of text, computed by two chained MapReduce jobs on a Hadoop cluster.**

[**Report (PDF)**](docs/report.pdf) · [How it works](#how-it-works) · [Results](#results) · [Run it](#run-it)

![Java](https://img.shields.io/badge/Java-8-ED8B00?logo=openjdk&logoColor=white)
![Apache Hadoop](https://img.shields.io/badge/Apache_Hadoop-3.1.3-66CCFF?logo=apachehadoop&logoColor=black)
![MapReduce](https://img.shields.io/badge/MapReduce-2_chained_jobs-555)
![HDFS](https://img.shields.io/badge/HDFS-fully_distributed-555)
![Maven](https://img.shields.io/badge/Maven-C71A36?logo=apachemaven&logoColor=white)

![Letter frequency in The Lord of the Rings, by language](docs/images/lotr_letter_frequency.png)

</div>

Final project of the *Cloud Computing* course, University of Pisa (2023/24). The project computes how frequent each
letter of the English alphabet is in a set of text documents, using a Hadoop 3 cluster in fully distributed mode.
Special characters are ignored.

## How it works

Two chained MapReduce jobs ([`LetterFrequency.java`](letterfrequency/src/main/java/it/unipi/hadoop/LetterFrequency.java)):

| Job | Mapper | Combiner | Reducer | Output |
|---|---|---|---|---|
| **1. Total letter count** | in-mapper combining: a hash map filled in `map()` and emitted in `cleanup()` | sums the counts of each letter | sums each letter and adds the total to the counter `LetterCount.Total` | `lettercount/` (letter, count) |
| **2. Letter frequency** | reads the output of job 1 | none | divides each count by the total (passed through the job configuration) and gives a percentage | `letterfrequency/` (letter, %) |

Both jobs use `setup()` and `cleanup()`. The number of reducers is a command-line argument.

![Pipeline of the two jobs](docs/images/pipeline.png)

## Experiments

The input was about 1.4 GB: 383 generated text files from 1 KB to 100 MB, plus *The Lord of the Rings* in
English, Italian and Spanish. Each experiment ran with 1, 2, 4, 8 and 16 reducers.

## Results

Times from the report (tests 1 to 5 use 1, 2, 4, 8 and 16 reducers; job 1 always ran 383 map tasks):

| Reducers | Job 1, aggregated task time (s) | Job 2, aggregated task time (s) | Execution time (s) |
|---:|---:|---:|---:|
| 1 | 3320.9 | 5.3 | 369 |
| 2 | 3323.2 | 11.7 | 367 |
| 4 | 3357.6 | 42.1 | 370 |
| 8 | 4305.5 | 99.3 | 463 |
| 16 | 3663.1 | 244.7 | 422 |

- **More reducers do not always help.** In job 1 the aggregated map time drops from 3022 s (1 reducer) to 2277 s
  (16 reducers), but job 2 gets slower: its input is the output of job 1, only about 280 bytes split into one file
  per reducer, and Hadoop is not built for many tiny files.
- **MapReduce against plain Python:** Python is faster up to about 100 MB; above that, Hadoop scales much better.
- **Languages:** in *The Lord of the Rings*, *e* leads in English, *a* and *e* in Italian and Spanish; *h*, *t* and
  *w* are far more common in English, while *j*, *k* and *w* almost never appear in Italian.

| Job 1 (letter count): map and reduce time | Job 2 (frequency): map and reduce time |
|---|---|
| ![Letter count job](docs/images/report_fig1_letter_count_job.png) | ![Frequency job](docs/images/report_fig2_frequency_job.png) |

| MapReduce against Python | Whole 1.4 GB input (mostly generated text) |
|---|---|
| ![MapReduce against Python](docs/images/report_fig3_mapreduce_vs_python.png) | ![Letter frequency on the whole input](docs/images/dataset_letter_frequency.png) |

The first three charts are figures 1 to 3 of the [report](docs/report.pdf). The Lord of the Rings chart at the top is
drawn from Table 4 of the report, and the last one from the job output in [`Outputs/output1`](Outputs/output1).

## What's inside

| Folder | What it is |
|---|---|
| [`letterfrequency/`](letterfrequency) | Maven project (Java 8, Hadoop 3.1.3) |
| [`Outputs/`](Outputs) | job outputs for each number of reducers (`output1` … `output16`) |
| [`tests/`](tests) | console logs of the runs, with Hadoop counters and timings |
| [`docs/report.pdf`](docs/report.pdf) | project report: algorithm design, pseudocode, results and analysis |

## Built with

Java 8 and the Hadoop 3.1.3 MapReduce API (`Mapper`, `Reducer`, combiner, custom counters), HDFS and YARN on a
fully distributed cluster, Maven for the build.

## Run it

```bash
cd letterfrequency
mvn package
hadoop jar target/LetterFrequency-1.0-SNAPSHOT.jar it.unipi.hadoop.LetterFrequency <input dir> <output dir> <number of reducers>
```

Job 1 writes to `<output dir>/lettercount` and job 2 to `<output dir>/letterfrequency`.

## Credits

Malik Muhammad Uzair, Jad Mahmoud and Nedal Adham Ahmed Ezzeldeen Mohamed Elazaby, *Cloud Computing* course,
University of Pisa, 2023/24.
