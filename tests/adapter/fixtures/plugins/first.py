# A plugin: a module that registers what it offers when it is loaded

from vrpc import VrpcAdapter


class PluginOne:
    def which(self):
        return "one"


VrpcAdapter.register(PluginOne)
