"""The timezone the Japanese power market's data is dated in.

Every source publishes dates and times in JST, while the pipeline's clock
(``common.utils.get_now_utc``) runs in UTC, so any "which day is it" question
converts through here.
"""

from __future__ import annotations

from zoneinfo import ZoneInfo

JST = ZoneInfo("Asia/Tokyo")
