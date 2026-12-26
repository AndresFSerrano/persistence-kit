GROW_SECONDS = 0.5
CAREFUL_STEP_SECONDS = 5.0
CAREFUL_SECONDS = 60.0
IDLE_SECONDS = 10.0
RECENT_WEIGHT = 0.2


class SlotControl:
    """How many jobs run at once: it doubles while work waits, halves when the destination suffers and then
    climbs one by one."""

    def __init__(self, min_slots: int, max_slots: int, slow_seconds: float) -> None:
        self._min = max(1, min_slots)
        self._max = max(self._min, max_slots)
        self._slow_seconds = slow_seconds
        self.slots = self._min
        self._changed_at = float("-inf")
        self._strained_at = float("-inf")
        self._recent: float | None = None

    @property
    def can_grow(self) -> bool:
        return self.slots < self._max

    def press(self, now: float) -> bool:
        careful = now - self._strained_at < CAREFUL_SECONDS
        if not self.can_grow or now - self._changed_at < (CAREFUL_STEP_SECONDS if careful else GROW_SECONDS):
            return False
        self.slots = min(self._max, self.slots + 1 if careful else self.slots * 2)
        self._changed_at = now
        return True

    def strain(self, now: float) -> None:
        if now - self._strained_at < CAREFUL_STEP_SECONDS:
            return
        self.slots = max(self._min, self.slots // 2)
        self._changed_at = self._strained_at = now

    def measure(self, seconds: float, now: float) -> None:
        before = seconds if self._recent is None else self._recent
        self._recent = before + (seconds - before) * RECENT_WEIGHT
        if self._recent > self._slow_seconds:
            self.strain(now)

    def rest(self, now: float) -> None:
        if now - self._changed_at >= IDLE_SECONDS and self.slots > self._min:
            self.slots = max(self._min, self.slots // 2)
            self._changed_at = now
