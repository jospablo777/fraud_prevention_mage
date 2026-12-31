# Python versions

The images run on Python 3.14. The code and its tests also run on 3.12 and 3.13, so that a team with MageML on an older Python can use the project as it is.

## Measured

Each version scored the same 1,951,290 payments twice, on a fresh stack each time. Only the image of the scoring service changed. The runs used MageML 0.9.8.1.

| Python | Payments per second | Image | Tests | Security fixes until |
| --- | ---: | ---: | --- | --- |
| 3.12.16 | 24,243 and 25,046 | 480 MB | all pass | October 2028 |
| 3.13.18 | 24,420 and 25,144 | 478 MB | all pass | October 2029 |
| 3.14.11 | 23,343 and 24,591 | 483 MB | all pass | October 2030 |
| 3.15.3 | 24,628 and 24,641 | 477 MB | not run | October 2031 |

Two runs on one version differ by up to 5%, and so do two versions. The version makes no measurable difference here, because the engine is written in Rust and the blocks spend their time in `orjson`, NumPy and dictionaries. After each first run, `bench check` found every row in place.

## Why 3.14

MageML 0.9.13 accepts Python 3.12 to 3.14. The newest of them gets security fixes for the longest time, and every package in the four lock files has a build for it.

## A difference on Linux

Python starts worker processes on Linux in another way since 3.14. Before that it copies the running process. The training computes its features in worker processes, and with Python 3.12 it waited forever: at the moment of the copy the threads of Polars held locks, and nobody released them in the copy. [history.py](../ml_and_experimentation/src/fraud_ml/history.py) now asks for new processes, which works the same on every version and system.

## Python 3.15

Python 3.15 came out on 9 October 2026. Two packages stand in the way: MageML 0.9.13 does not accept it, and CatBoost 1.2.10, which the training needs, has no build for it. All the others have one.

The exported service contains MageML's engine and the blocks, without MageML itself. The last row of the table comes from a service that was exported on 3.14 and ran on 3.15.

## Use another version

In the folder of a project:

```bash
uv sync --python 3.12
```

For an image:

```bash
docker compose build --build-arg PYTHON=3.12.16 scoring
```

The [workflow](../.github/workflows/ci.yaml) runs every test on 3.12 and on 3.14.
