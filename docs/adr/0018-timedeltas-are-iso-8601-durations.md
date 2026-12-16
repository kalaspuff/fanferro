# 0018: Timedeltas are written as ISO 8601 durations

Status: Accepted

## Context

The dataclass codec (and `fanferro.codecs.to_jsonable`, which the JSON codec uses too) wrote a
`timedelta` as float seconds (`90.5`). A double holds every microsecond only up to 2**33 seconds
(about 272 years): `timedelta(days=99_421, microseconds=1)` decoded a microsecond off, and
`timedelta.max` encoded but did not decode, because the float rounded past the largest timedelta
(#346). pydantic and msgspec write timedeltas as ISO 8601 durations, so a field of the same type
had another wire form depending on which library defined the message, and a pydantic consumer read
the dataclass codec's seconds only because pydantic also accepts numbers.

## Decision

* Timedeltas are written as ISO 8601 durations of days and seconds, exact to the microsecond, in
  the form msgspec writes: an optional `-`, `P`, the days (`<n>D`, when there are any), then
  `T<seconds>S` with the seconds of the last day and up to six decimals (`P1DT3600.5S`,
  `-PT0.000001S`, `P999999999DT86399.999999S`); zero is `PT0S`. pydantic and msgspec both read this
  form (pydantic's own form uses years, which msgspec does not read).
* The dataclass codec reads ISO 8601 durations (years and months count 365 and 30 days, as in
  pydantic; weeks; fractions of any unit, rounded half to even to the microsecond; upper or lower
  case), and keeps reading what fanferro wrote before: numbers of seconds, and numbers of seconds
  in a string. Booleans are refused.

## Consequences

* A wire format change: a consumer running an earlier fanferro reads the new durations into a
  `timedelta` field only if it uses pydantic or msgspec; the dataclass codec of earlier versions
  refuses them (`DecodeError`). Upgrade consumers before producers.
* Applications that read fanferro's JSON with other tools see strings instead of numbers.
* The dataclass codec, pydantic and msgspec agree on the wire, which the property tests check in
  each direction (tests/unit/test_properties_codecs.py).
