# HetStream

HetStream compares stream processing engines (Apache Spark and Apache Flink) on data that contains
several types, here eye images and their text labels from the RT-BENE driver drowsiness dataset.
Every engine runs the same job: score each eye image, parse each label, and raise a drowsiness alert
when more than half of the frames in a window show closed eyes.

## Requirements

[Docker Desktop](https://www.docker.com/products/docker-desktop/) with at least 4 CPUs and 6 GB of memory
(Settings → Resources).

## Start

```bash
git clone https://github.com/sadeemsaleh/hetstream.git hetstream && cd hetstream
docker compose -f .devcontainer/docker-compose.yml up -d --build
```

The first start takes 10 to 15 minutes. Then open **http://localhost:8080**.

## Use the tool

1. Download one subject from [RT-BENE](https://zenodo.org/records/3685316), for example
   `s003_noglasses_eyes.tar` and `s003_blink_labels.csv`.
2. Upload the TAR and the CSV file, choose the engines and the mode (batch or stream), and press
   **Start Processing**.
3. Read each engine's result summary, and compare all runs in the **Dashboard**.

## Reproduce the experiments

```bash
B="docker compose -f .devcontainer/docker-compose.yml exec bench"
$B ./download_rtbene.sh
$B ./run_all.sh data/rtbene
```

This takes about 1.5 to 2 hours and writes `results.zip` (raw runs, summaries, LaTeX tables, figures, and the
machine description). On a laptop with 8 GB of memory, use `$B bash -c "MEM=2g PAR=2 ./run_all.sh data/rtbene"`.

| Experiment | Question |
|---|---|
| E1 | How long do text, images, and both together take? |
| E2 | How does image size affect each engine? |
| E3 | How does each engine scale with parallelism? |
| E4 | Does Flink's pipelined data exchange help? |
| E5 | What latency does each data type get in a live Kafka stream? |

Stop with `docker compose -f .devcontainer/docker-compose.yml down`.

## Add a data type or an engine

- Data type: add a per-record function to `jobs/common.py` and call it in each job in `jobs/`.
- Engine: add a job file to `jobs/` with the same arguments and output, and list it in `run_bench.py`
  or `run_stream.py`.

## Data

RT-BENE (Cortacero, Fischer, and Demiris, ICCV Workshops 2019) is licensed under CC BY-NC-SA 4.0 and is
downloaded from Zenodo; it is not part of this repository.
