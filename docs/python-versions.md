# Python versions

All images run on Python 3.12, because NannyML 0.13.1 supports no newer one. The code itself also runs on 3.13 and 3.14.

## Why 3.12

Version 2.0 of this project ran on 3.14, the newest version that MageML accepts. The monitoring added a library with a limit:

| Library | Python | Needed by |
| --- | --- | --- |
| MageML 0.9.13 | 3.12 to 3.14 | all three services |
| NannyML 0.13.1 | up to 3.12 | the monitoring |
| Evidently 0.7.23 | 3.12 to 3.14, with pandas below 3.1 | the monitoring |
| ruptures 1.1.10 | ready to install up to 3.13. On 3.14 uv compiles it, which needs a C compiler | the monitoring |
| all others | 3.12 to 3.14 | |

Only the monitoring service needs NannyML, so the other images could have stayed on 3.14. One version for all of them means one set of tests, and the same behavior everywhere. It also suits teams that run MageML on 3.12.

The price is time: Python 3.12 gets security fixes until October 2028, and 3.14 until October 2030. When NannyML supports a newer Python, `PYTHON` in the Dockerfiles and `.python-version` in the folders are the places to change.

## The speed is the same

Each version scored the same 1,951,290 payments twice, on a fresh stack each time. Only the image of the scoring service changed. The runs used MageML 0.9.8.1.

| Python | Payments per second | Image | Security fixes until |
| --- | ---: | ---: | --- |
| 3.12.16 | 24,243 and 25,046 | 480 MB | October 2028 |
| 3.13.18 | 24,420 and 25,144 | 478 MB | October 2029 |
| 3.14.11 | 23,343 and 24,591 | 483 MB | October 2030 |
| 3.15.3 | 24,628 and 24,641 | 477 MB | October 2031 |

Two runs on one version differ by up to 5%, and so do two versions. The version makes no measurable difference here, because the engine is written in Rust and the blocks spend their time in `orjson`, NumPy and dictionaries. After each first run, `bench check` found every row in place.

The row for 3.15 comes from a service that was exported on 3.14 and ran on 3.15. An exported service contains the engine and the blocks, without MageML itself, which does not accept 3.15 yet.

## What the tests cover

The [workflow](../.github/workflows/ci.yaml) runs every test on 3.12 and on 3.14. On 3.14 the environments leave NannyML out, and the tests that need it are skipped. A job of its own builds all images but that of the monitoring on 3.14.

## A difference on Linux

Python starts worker processes on Linux in another way since 3.14. Before that it copies the running process. The training computes its features in worker processes, and with Python 3.12 it waited forever: at the moment of the copy the threads of Polars held locks, and nobody released them in the copy. [history.py](../ml_and_experimentation/src/fraud_ml/history.py) now asks for new processes, which works the same on every version and system.

## Use another version

Each project names its version in `.python-version`. This variable comes first, for all `uv` and `make` commands of the shell:

```bash
export UV_PYTHON=3.14
```

For an image, except that of the monitoring:

```bash
docker compose build --build-arg PYTHON=3.14.11 scoring
docker compose up --detach --wait
```

`make up` would build the image again, with 3.12.
