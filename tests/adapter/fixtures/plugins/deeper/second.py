from vrpc import VrpcAdapter


class PluginTwo:
    def which(self):
        return "two"


VrpcAdapter.register(PluginTwo)
