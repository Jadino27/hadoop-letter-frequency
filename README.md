# Letter frequency analysis with Hadoop MapReduce

Final project of the *Cloud Computing* course, University of Pisa (2023/24), by Malik Muhammad Uzair,
Jad Mahmoud and Nedal Adham Ahmed Ezzeldeen Mohamed Elazaby.

The project computes how frequent each letter of the English alphabet is in a set of text documents, using a
Hadoop 3 cluster in fully distributed mode. Special characters are ignored.

## How it works

Two chained MapReduce jobs ([`LetterFrequency.java`](letterfrequency/src/main/java/it/unipi/hadoop/LetterFrequency.java)):

1. **Total letter count**: counts all the letters in the input; it uses a combiner and in-mapper combining.
2. **Letter frequency**: counts each letter and divides it by the total from job 1, giving a percentage.

Both jobs use `setup()` and `cleanup()`. The number of reducers is a command-line argument.

## Experiments

The input was about 1.4 GB: 383 generated text files from 1 KB to 100 MB, plus *The Lord of the Rings* in
English, Italian and Spanish. Each experiment ran with 1, 2, 4, 8 and 16 reducers.

| Folder | What it is |
|---|---|
| [`letterfrequency/`](letterfrequency) | Maven project (Java 8, Hadoop 3.1.3) |
| [`Outputs/`](Outputs) | job outputs for each number of reducers (`output1` … `output16`) |
| [`tests/`](tests) | console logs of the runs, with Hadoop counters and timings |
| [`docs/report.pdf`](docs/report.pdf) | project report: algorithm design, pseudocode, results and analysis |

## Running it

```bash
cd letterfrequency
mvn package
hadoop jar target/LetterFrequency-1.0-SNAPSHOT.jar it.unipi.hadoop.LetterFrequency <input dir> <output dir> <number of reducers>
```
