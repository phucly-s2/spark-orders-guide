# Spark orders guide

A small Apache Spark project for learning. It reads raw orders, keeps the latest version of each one, and
summarises them by marketplace and status. All the data is made up.

## Run it

You only need Docker.

```bash
docker build -t spark-orders-guide .
```

```bash
docker run --rm spark-orders-guide
```

It turns 199,855 raw rows into 100,000 orders and prints a summary.

Run the tests:

```bash
docker run --rm spark-orders-guide /opt/spark/bin/spark-submit test_spark_job.py
```

See what Spark did in its web page, then open <http://localhost:4040>:

```bash
docker run --rm -it -p 127.0.0.1:4040:4040 spark-orders-guide /opt/spark/bin/spark-submit spark_job.py --keep-ui
```

## How it works

```mermaid
flowchart TD
    A[Raw JSON files] --> B[Driver plans the work]
    B --> C1[Task: read part 1]
    B --> C2[Task: read part 2]
    B --> C3[Task: read part 3]
    C1 --> S1{{Shuffle: same order together}}
    C2 --> S1
    C3 --> S1
    S1 --> D[Keep the latest version of each order]
    D --> P[(Parquet files)]
    P --> S2{{Shuffle: same marketplace and status together}}
    S2 --> E[Count orders and add up revenue]
```

| File | What it does |
|---|---|
| `make_data.py` | Creates the made-up orders |
| `spark_job.py` | The Spark job |
| `test_spark_job.py` | 5 tests |
| `Dockerfile` | Installs Spark and copies the code |

## Key ideas

- **Driver:** plans the work and shares it out.
- **Executor:** does the work.
- **Partition:** one piece of the data. One task handles one partition.
- **Shuffle:** moves rows so that related ones are together. Often the slowest part.
- **Lazy evaluation:** `filter` and `groupBy` only describe the work. It starts at `count`, `show` or `write`.

## Choices in the code

- **The columns are declared**, so Spark does not guess types, and broken JSON stops the job.
- **Prices are decimals**, so cents are not lost to rounding.
- **The output is overwritten**, so running the job twice does not create duplicates.
- **Output is Parquet split by marketplace**, so a query on one marketplace can skip the others.

## Limits

Spark runs here in local mode: one machine, using all its CPU cores. The code shows how Spark works, but it is not
a test of a real cluster. For data this small, plain SQL would be simpler.

## Exercises

1. Add `--explain` after `spark_job.py` and find each `Exchange` in the plan. Each one is a shuffle. Why are there two?
2. In `latest_orders`, change `desc()` to `asc()`, rebuild, and run the tests. Which one fails?
3. Add the average order value to `summarise`, with a test.
4. In the `Dockerfile`, change `100000` to `1000000` and compare the times in the Spark UI.
