"""What the pages may send. Anything else gets an answer that names the mistake."""

from __future__ import annotations

from typing import Annotated, Any, Literal, get_args

from pydantic import BaseModel, ConfigDict, Field, StringConstraints

from fraud_prevention_pipeline.features import FEATURES

type Feature = Literal[FEATURES]
type LevelName = Literal["low", "medium", "high"]
type Name = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=60)]
type Text = Annotated[str, StringConstraints(strip_whitespace=True, max_length=1000)]
type PaymentId = Annotated[str, StringConstraints(pattern=r"^[\w-]{1,64}$")]
type Value = float | str | None
type Seconds = Annotated[float, Field(ge=0, le=86_400)]

Shown = Literal["facts", "score", "reasons"]
SHOWN = get_args(Shown)


class Body(BaseModel):
    model_config = ConfigDict(extra="forbid")


class Question(Body):
    """A payment with its 17 details. `questions.checked` looks at their values."""

    values: dict[Feature, Value]


class WhatIf(Question):
    changes: Annotated[dict[Feature, Value], Field(min_length=1)]


class Changes(Question):
    target: LevelName
    most: Annotated[int, Field(ge=1, le=3)] = 2
    locked: list[Feature] = []
    only_realistic: bool = True


class Map(Question):
    across: Feature
    up: Feature


class Check(Body):
    kind: Literal["check"]
    feature: Feature
    done: bool


class Scenario(Body):
    kind: Literal["scenario"]
    name: Name
    changes: Annotated[dict[Feature, Value], Field(min_length=1)]


class Feedback(Body):
    """`wrong` names the details whose reason the analyst doubts."""

    kind: Literal["feedback"]
    answer: Literal["helpful", "unclear", "wrong"]
    features: list[Feature] = []
    note: Text = ""


class State(Body):
    """Where a case waits. `open` takes it back to the queue."""

    kind: Literal["state"]
    state: Literal["asked", "passed on", "watched", "open"]
    note: Text = ""


class Decision(Body):
    """`opened` are the parts of the page that the analyst had opened before."""

    kind: Literal["decision"]
    decision: Literal["fraud", "genuine"]
    note: Text = ""
    seconds: Seconds
    opened: Annotated[list[Name], Field(max_length=40)] = []


class Step(Body):
    payment_id: PaymentId
    analyst: Name
    content: Annotated[Check | Scenario | Feedback | State | Decision, Field(discriminator="kind")]


class RuleTest(Body):
    conditions: list[dict[str, Any]]


class Proposal(RuleTest):
    analyst: Name
    note: Text = ""


class Answer(Body):
    payment_id: PaymentId
    analyst: Name
    shown: Shown
    decision: Literal["fraud", "genuine"]
    seconds: Seconds
