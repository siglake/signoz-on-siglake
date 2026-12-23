"""A pytest plugin: the tests think it is some time ago.

    MIRROR_AGO=48 pytest -p siglake.ago -p siglake.mirror integration/tests/querierlogs

SigNoz's tests make their records, and ask about them, by the time it is. With this plugin before the other they take it to be
MIRROR_AGO hours earlier, while the servers have the right time. So both SigNozes are asked about records of two days ago as a
person asks who looks into what happened then, and not of the last minutes. What a server does by its own clock (its alerts, a
question without a time) finds nothing on either.
"""

import datetime
import os
import time

AGO = float(os.environ.get("MIRROR_AGO", "0")) * 3600
Real, now, now_ns = datetime.datetime, time.time, time.time_ns


class Moment(type):
    """What reads times from elsewhere makes them of the real class."""

    def __instancecheck__(cls, value: object) -> bool:
        return isinstance(value, Real)

    def __subclasscheck__(cls, other: type) -> bool:
        return issubclass(other, Real)


class Earlier(Real, metaclass=Moment):
    @classmethod
    def now(cls, tz: datetime.tzinfo | None = None) -> Real:
        return cls.fromtimestamp(now() - AGO, tz)

    @classmethod
    def utcnow(cls) -> Real:
        return cls.now(datetime.UTC).replace(tzinfo=None)


if AGO:
    datetime.datetime = Earlier
    time.time = lambda: now() - AGO
    time.time_ns = lambda: now_ns() - int(AGO * 1e9)
