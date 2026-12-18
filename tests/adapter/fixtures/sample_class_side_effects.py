class Sensor:
    """A sensor whose functions declare whether calling them changes anything."""

    def __init__(self, value=21.5):
        self._value = value
        self._offset = 0

    def read(self) -> float:
        """
        The latest reading.

        :nosideeffects:
        :returns: the value
        """
        return self._value + self._offset

    def calibrate(self, offset: float):
        """
        Shifts every later reading.

        :param offset: the shift
        """
        self._offset = offset

    def status(self):
        return "ok"

    @staticmethod
    def units() -> str:
        """
        The unit of every reading.

        :nosideeffects: a constant
        """
        return "degC"
