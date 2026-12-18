# A module that holds more than the class it is named after


class Another:
    def which(self):
        return "another"


class Gauge:
    def __init__(self, value=0):
        self._value = value

    def read(self):
        return self._value
