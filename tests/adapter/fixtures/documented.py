# Classes whose docstrings are written in the styles Python knows


class Rest:
    """Documented with reStructuredText fields"""

    def __init__(self, name, size: int = 3):
        """
        Makes a thing

        :param name: what it is called
        :type name: str
        :param size: how big it is
        """
        self._name = name
        self._size = size

    def resize(self, size: int, force=False) -> int:
        """
        Changes the size

        :param size: the new size
        :param force: whether to shrink as well
        :type force: bool
        :returns: the size it had
        """
        return self._size

    def name(self):
        """What it is called"""
        return self._name

    def plain(self, value):
        """
        Takes a value nobody says anything about

        :param value: anything
        """
        return value

    def undocumented(self):
        return None

    def _hidden(self):
        """Not for others"""
        return None

    @staticmethod
    def version() -> str:
        """
        Which version this is

        :returns: the version
        """
        return "1.0"


class Google:
    """Documented as Google does"""

    def resize(self, size: int, force: bool = False) -> int:
        """Changes the size

        Args:
            size: the new size
            force: whether to shrink as well

        Returns:
            the size it had
        """
        return size


class Numpy:
    """Documented as NumPy does"""

    def resize(self, size: int, force: bool = False) -> int:
        """Changes the size

        Parameters
        ----------
        size : int
            the new size
        force : bool
            whether to shrink as well

        Returns
        -------
        int
            the size it had
        """
        return size


class Heir(Rest):
    """Inherits what Rest documents"""

    def own(self):
        """Its own function"""
        return None


class Silent:
    def __init__(self, value=0):
        self._value = value

    def read(self):
        return self._value
